"""Tests for srunx.mcp.tools.config."""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import patch

import pytest

from srunx.common.config import clear_settings_cache
from srunx.mcp.tools.config import get_config, list_clusters

USER_CONFIG = """\
default_cluster = "local"

[defaults.resources]
nodes = 2

[clusters.local]
transport = "local"

[clusters.dgx]
transport = "ssh"
hostname = "dgx.example.com"
username = "researcher"
description = "DGX server"

[clusters.dgx.defaults.resources]
gpus_per_node = 8
"""


@pytest.fixture
def user_config() -> Path:
    path = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    path.write_text(USER_CONFIG)
    clear_settings_cache()
    return path


@pytest.fixture
def project(tmp_path: Path) -> Path:
    root = tmp_path / "proj"
    (root / ".srunx").mkdir(parents=True)
    (root / ".srunx" / "config.toml").write_text(
        'name = "proj"\n\n'
        "[clusters.dgx]\n"
        'remote_dir = "/remote/proj"\n\n'
        "[clusters.dgx.defaults.resources]\n"
        "nodes = 4\n"
    )
    clear_settings_cache()
    return root


class TestGetConfig:
    def test_global_defaults(self, user_config: Path):
        result = get_config()
        assert result["success"] is True
        assert result["cluster"] is None
        assert result["resources"]["nodes"] == 2
        assert result["resources"]["gpus_per_node"] == 0
        assert result["log_dir"] == "logs"

    def test_cluster_defaults(self, user_config: Path):
        result = get_config(cluster="dgx")
        assert result["success"] is True
        assert result["resources"]["nodes"] == 2
        assert result["resources"]["gpus_per_node"] == 8

    def test_project_defaults(self, user_config: Path, project: Path):
        result = get_config(cluster="dgx", project=str(project))
        assert result["success"] is True
        assert result["project"] == str(project.resolve())
        assert result["resources"]["nodes"] == 4

    def test_unknown_cluster(self, user_config: Path):
        result = get_config(cluster="nope")
        assert result["success"] is False

    def test_catches_exception(self):
        with patch(
            "srunx.common.config.load_settings",
            side_effect=RuntimeError("config broken"),
        ):
            result = get_config()
            assert result["success"] is False
            assert "config broken" in result["error"]


class TestListClusters:
    def test_returns_clusters(self, user_config: Path):
        result = list_clusters()
        assert result["success"] is True
        assert result["count"] == 2
        by_name = {c["name"]: c for c in result["clusters"]}
        assert by_name["local"]["transport"] == "local"
        assert by_name["dgx"]["transport"] == "ssh"
        assert by_name["dgx"]["host"] == "dgx.example.com"
        assert by_name["dgx"]["description"] == "DGX server"
        assert "mounts" not in by_name["dgx"]

    def test_project_mounts(self, user_config: Path, project: Path):
        result = list_clusters(project=str(project))
        assert result["success"] is True
        dgx = next(c for c in result["clusters"] if c["name"] == "dgx")
        assert dgx["mounts"] == [
            {"name": "proj", "local": str(project.resolve()), "remote": "/remote/proj"}
        ]

    def test_default_only_local(self):
        result = list_clusters()
        assert result["success"] is True
        assert [c["name"] for c in result["clusters"]] == ["local"]

    def test_catches_exception(self):
        with patch(
            "srunx.common.config.load_settings",
            side_effect=RuntimeError("config error"),
        ):
            result = list_clusters()
            assert result["success"] is False
            assert "config error" in result["error"]


SECRET_VALUE = "sk-SENTINEL-env-value"
CONTAINER_SECRET = "container-SENTINEL-value"

SHOW_CONFIG = f"""\
default_cluster = "local"

[clusters.local]
transport = "local"

[clusters.dgx]
transport = "ssh"
hostname = "dgx.example.com"
username = "researcher"
key_filename = "~/.ssh/dgx_ed25519"
port = 2222
proxy_jump = "bastion"
description = "DGX server"
snapshot_root = "/scratch/snaps"
command_timeout = 120

[clusters.dgx.defaults]
log_dir = "/scratch/logs"
work_dir = "/scratch/work"

[clusters.dgx.defaults.resources]
gpus_per_node = 8

[clusters.dgx.defaults.environment]
conda = "ml"

[clusters.dgx.defaults.environment.env_vars]
API_KEY = "{SECRET_VALUE}"
PLAIN = "1"

[clusters.dgx.defaults.environment.container]
runtime = "apptainer"
image = "/images/x.sif"

[clusters.dgx.defaults.environment.container.env]
TOKEN = "{CONTAINER_SECRET}"

[clusters.dgx.defaults.sbatch]
exclude = "n[1-2]"
"""


@pytest.fixture
def show_config() -> Path:
    path = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    path.write_text(SHOW_CONFIG)
    clear_settings_cache()
    return path


class TestShowCluster:
    def test_exact_fields(self, show_config: Path):
        from srunx.mcp.tools.config import show_cluster

        result = show_cluster(cluster="dgx")
        assert result["success"] is True
        assert set(result) == {
            "success",
            "name",
            "transport",
            "host",
            "hostname",
            "username",
            "port",
            "proxy_jump",
            "key_file",
            "description",
            "snapshot_root",
            "connect_timeout",
            "command_timeout",
            "remote_dir",
            "mounts",
            "defaults",
        }
        assert result["name"] == "dgx"
        assert result["transport"] == "ssh"
        assert result["hostname"] == "dgx.example.com"
        assert result["username"] == "researcher"
        assert result["port"] == 2222
        assert result["proxy_jump"] == "bastion"
        assert result["key_file"] == "~/.ssh/dgx_ed25519"
        assert result["snapshot_root"] == "/scratch/snaps"
        # Effective values: the configured one, else the default (#282).
        assert result["connect_timeout"] == 15
        assert result["command_timeout"] == 120
        assert result["mounts"] == [] and result["remote_dir"] is None
        d = result["defaults"]
        assert set(d) == {"resources", "environment", "log_dir", "work_dir", "sbatch"}
        assert d["resources"]["gpus_per_node"] == 8
        assert d["log_dir"] == "/scratch/logs" and d["work_dir"] == "/scratch/work"
        assert d["sbatch"] == {"exclude": "n[1-2]"}
        env = d["environment"]
        assert env["conda"] == "ml" and env["venv"] is None
        assert env["container"]["image"] == "/images/x.sif"

    def test_env_var_names_without_values(self, show_config: Path):
        import json

        from srunx.mcp.tools.config import show_cluster

        result = show_cluster(cluster="dgx")
        env = result["defaults"]["environment"]
        assert env["env_var_names"] == ["API_KEY", "PLAIN"]
        assert "env_vars" not in env
        assert env["container"]["env_var_names"] == ["TOKEN"]
        assert "env" not in env["container"]
        blob = json.dumps(result)
        assert SECRET_VALUE not in blob and CONTAINER_SECRET not in blob

    def test_project_mounts_without_remote_probe(
        self, show_config: Path, project: Path
    ):
        from srunx.mcp.tools.config import show_cluster

        with patch("srunx.common.remote_env.fetch_remote_env") as fetch:
            result = show_cluster(cluster="dgx", project=str(project))
        fetch.assert_not_called()
        assert result["remote_dir"] == "/remote/proj"
        assert result["mounts"] == [
            {
                "name": "proj",
                "local": str(project.resolve()),
                "remote": "/remote/proj",
                "sync": True,
                "exclude": [],
            }
        ]

    def test_local_cluster(self, show_config: Path):
        from srunx.mcp.tools.config import show_cluster

        result = show_cluster(cluster="local")
        assert result["success"] is True
        assert result["transport"] == "local"
        assert result["hostname"] is None and result["key_file"] is None
        assert result["connect_timeout"] is None and result["command_timeout"] is None

    @pytest.mark.parametrize("bad", [None, "", "  "])
    def test_cluster_required(self, show_config: Path, bad):
        from srunx.mcp.tools.config import show_cluster

        result = show_cluster(cluster=bad)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_unknown_cluster(self, show_config: Path):
        from srunx.mcp.tools.config import show_cluster

        result = show_cluster(cluster="nope")
        assert result["error_code"] == "usage_error"

    def test_ignores_ambient_cluster_env(self, show_config: Path, monkeypatch):
        from srunx.mcp.tools.config import show_cluster

        monkeypatch.setenv("SRUNX_CLUSTER", "local")
        assert show_cluster(cluster="dgx")["name"] == "dgx"


class TestTestCluster:
    def test_ssh_uses_fetch_remote_env(self, show_config: Path):
        from srunx.common.remote_env import RemoteEnv
        from srunx.mcp.tools.config import test_cluster

        env = RemoteEnv(
            home="/home/u",
            data_home="/home/u/.local/share",
            config_home="/home/u/.config",
        )
        with patch(
            "srunx.common.remote_env.fetch_remote_env", return_value=env
        ) as fetch:
            result = test_cluster(cluster="dgx")
        fetch.assert_called_once_with("dgx")
        assert result["success"] is True
        assert result["reachable"] is True
        assert result["remote_home"] == "/home/u"
        assert result["detail"]

    def test_probe_failure_is_a_result_not_an_error(self, show_config: Path):
        from srunx.mcp.tools.config import test_cluster

        with patch("srunx.common.remote_env.fetch_remote_env", return_value=None):
            result = test_cluster(cluster="dgx")
        assert result["success"] is True
        assert result["reachable"] is False
        assert result["remote_home"] is None

    def test_connection_exception_is_unreachable(self, show_config: Path):
        from srunx.mcp.tools.config import test_cluster

        with patch(
            "srunx.common.remote_env.fetch_remote_env",
            side_effect=OSError("connection refused"),
        ):
            result = test_cluster(cluster="dgx")
        assert result["reachable"] is False
        assert "connection refused" in result["detail"]

    def test_local_checks_sbatch_on_path(self, show_config: Path):
        from srunx.mcp.tools.config import test_cluster

        with patch("shutil.which", return_value="/usr/bin/sbatch"):
            ok_ = test_cluster(cluster="local")
        assert ok_["reachable"] is True and "/usr/bin/sbatch" in ok_["detail"]
        with patch("shutil.which", return_value=None):
            bad = test_cluster(cluster="local")
        assert bad["reachable"] is False

    def test_writes_no_config_file(self, show_config: Path):
        from srunx.common.remote_env import RemoteEnv
        from srunx.mcp.tools.config import test_cluster

        before = show_config.read_text()
        env = RemoteEnv(home="/h", data_home="/h/d", config_home="/h/c")
        with patch("srunx.common.remote_env.fetch_remote_env", return_value=env):
            test_cluster(cluster="dgx")
        assert show_config.read_text() == before

    @pytest.mark.parametrize("bad", [None, ""])
    def test_cluster_required(self, bad):
        from srunx.mcp.tools.config import test_cluster

        with patch("srunx.common.remote_env.fetch_remote_env") as fetch:
            result = test_cluster(cluster=bad)
        assert result["error_code"] == "usage_error"
        fetch.assert_not_called()


class TestConfigPaths:
    def test_lists_files_in_precedence_order_and_state_dir(self, user_config: Path):
        from srunx.common import paths
        from srunx.mcp.tools.config import config_paths

        result = config_paths()
        assert result["success"] is True
        kinds = [f["kind"] for f in result["files"]]
        assert kinds == ["system", "user"]
        user = next(f for f in result["files"] if f["kind"] == "user")
        assert user["path"] == str(paths.user_config_path())
        assert user["exists"] is True
        assert result["state_dir"] == str(paths.state_dir())

    def test_project_file_included(self, user_config: Path, project: Path):
        from srunx.mcp.tools.config import config_paths

        result = config_paths(project=str(project))
        proj = next(f for f in result["files"] if f["kind"] == "project")
        assert proj["path"] == str(project.resolve() / ".srunx" / "config.toml")
        assert proj["exists"] is True

    def test_no_ambient_project(self, user_config: Path, project: Path, monkeypatch):
        from srunx.mcp.tools.config import config_paths

        monkeypatch.chdir(project)
        result = config_paths()
        assert "project" not in [f["kind"] for f in result["files"]]

    def test_bad_project_is_usage_error(self, tmp_path: Path):
        from srunx.mcp.tools.config import config_paths

        result = config_paths(project=str(tmp_path / "nope"))
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
