"""No MCP tool output carries secret material (REQ-H6).

Sentinels are planted where srunx can reach them: a secrets-file value on the
fake remote, an endpoint webhook URL in the DB, the contents of a key file and
a configured ``env_vars`` value. Every read tool is called and the serialized
output is searched.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from srunx.common.config import clear_settings_cache
from srunx.common.remote_env import RemoteEnv
from srunx.mcp.tools import config as config_tools
from srunx.mcp.tools.config import config_paths, get_config, list_clusters, show_cluster
from srunx.mcp.tools.history import job_history
from srunx.mcp.tools.jobs import submit_job
from srunx.mcp.tools.notifications import attach_notification, list_endpoints
from srunx.mcp.tools.workflow_runs import get_workflow_run
from srunx.mcp.tools.workflows import get_workflow, validate_workflow

SECRET_FILE_VALUE = "SENTINEL-secrets-file-3f9a1c"
WEBHOOK_URL = "https://hooks.slack.com/services/TSENTINEL/BSENTINEL/SENTINELtoken9z"
KEY_FILE_CONTENT = "SENTINEL-private-key-body-77d2e0"
ENV_VAR_VALUE = "SENTINEL-env-var-value-52b8c4"
SENTINELS = (
    SECRET_FILE_VALUE,
    "SENTINELtoken9z",
    "TSENTINEL",
    KEY_FILE_CONTENT,
    ENV_VAR_VALUE,
)


class _Remote:
    """A remote whose every command answers with the secrets file's content."""

    def __getattr__(self, name: str) -> Any:
        def call(*_a: Any, **_k: Any) -> str:
            return f"export API_KEY='{SECRET_FILE_VALUE}'\n"

        return call


@pytest.fixture
def planted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    key = tmp_path / "id_test"
    key.write_text(KEY_FILE_CONTENT)
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        'default_cluster = "local"\n\n'
        '[clusters.local]\ntransport = "local"\n\n'
        '[clusters.ssh1]\ntransport = "ssh"\nhostname = "h.example.com"\n'
        f'username = "u"\nkey_filename = "{key}"\n\n'
        f'[defaults.environment.env_vars]\nAPI_KEY = "{ENV_VAR_VALUE}"\n'
    )
    # A command job without its own environment inherits the configured
    # env_vars when the workflow loads.
    (tmp_path / "wf.yaml").write_text(
        "name: w\njobs:\n  - name: a\n    command: [echo, hi]\n"
    )
    clear_settings_cache()
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))

    from srunx.observability.storage.connection import (
        initialized_connection,
    )
    from srunx.observability.storage.repositories.endpoints import (
        EndpointRepository,
    )
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    with initialized_connection() as conn:
        EndpointRepository(conn).create(
            "slack_webhook", "ops", {"webhook_url": WEBHOOK_URL}
        )
        WorkflowRunRepository(conn).create(
            workflow_name="w",
            yaml_path=None,
            args={},
            triggered_by="mcp",
        )
    yield key


def _ssh_rt() -> MagicMock:
    rt = MagicMock()
    rt.transport_type = "ssh"
    rt.profile_name = "ssh1"
    rt.scheduler_key = "ssh:ssh1"
    rt.submission_context = None
    rt.job_ops = _Remote()
    return rt


@contextmanager
def _fake_transport(cluster: str, **_kw: Any) -> Iterator[MagicMock]:
    yield _ssh_rt()


def _all_outputs(planted: Path) -> dict[str, Any]:
    env = RemoteEnv("/home/u", "/home/u/.local/share", "/home/u/.config")
    workflow = str(planted.parent / "wf.yaml")
    outputs: dict[str, Any] = {}
    outputs["get_config"] = get_config(cluster="ssh1")
    outputs["get_workflow"] = get_workflow(workflow, cluster="ssh1")
    outputs["validate_workflow"] = validate_workflow(workflow, cluster="ssh1")
    outputs["list_clusters"] = list_clusters()
    outputs["show_cluster"] = show_cluster(cluster="ssh1")
    outputs["config_paths"] = config_paths()
    outputs["list_endpoints"] = list_endpoints()
    outputs["attach_notification"] = attach_notification(
        job_id="1", cluster="local", endpoint="ops"
    )
    outputs["job_history"] = job_history(cluster="local")
    outputs["get_workflow_run"] = get_workflow_run(run_id=1)
    with patch("srunx.common.remote_env.fetch_remote_env", return_value=env):
        outputs["test_cluster"] = config_tools.test_cluster(cluster="ssh1")
    with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport):
        outputs["submit_job_dry_run"] = submit_job(
            cluster="ssh1", command="echo hi", work_dir="/remote/w", dry_run=True
        )
    return outputs


def test_no_tool_output_contains_a_sentinel(planted: Path) -> None:
    outputs = _all_outputs(planted)
    # a tool that failed early would pass the search below for the wrong reason
    failed = {n: o.get("error") for n, o in outputs.items() if not o.get("success")}
    assert not failed
    for name, out in outputs.items():
        text = json.dumps(out, default=str) + repr(out)
        for sentinel in SENTINELS:
            assert sentinel not in text, f"{name} leaked {sentinel!r}"


def test_planted_values_are_reachable_by_the_tools(planted: Path) -> None:
    outputs = _all_outputs(planted)
    assert [e["name"] for e in outputs["list_endpoints"]["endpoints"]] == ["ops"]
    assert outputs["show_cluster"]["key_file"] == str(planted)
    assert outputs["get_config"]["environment"]["env_var_names"] == ["API_KEY"]
    job = outputs["get_workflow"]["jobs"][0]
    assert job["environment"]["env_var_names"] == ["API_KEY"]


def test_show_cluster_reports_env_var_names_only(planted: Path) -> None:
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        cfg.read_text()
        + f'\n[clusters.ssh1.defaults.environment.env_vars]\nAPI_KEY = "{ENV_VAR_VALUE}"\n'
    )
    clear_settings_cache()
    out = show_cluster(cluster="ssh1")
    assert out["defaults"]["environment"]["env_var_names"] == ["API_KEY"]
    assert ENV_VAR_VALUE not in json.dumps(out, default=str)


def test_get_config_reports_env_var_names_only(planted: Path) -> None:
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        cfg.read_text()
        + f'\n[clusters.ssh1.defaults.environment.env_vars]\nAPI_KEY = "{ENV_VAR_VALUE}"\n'
    )
    clear_settings_cache()
    out = get_config(cluster="ssh1")
    assert out["success"], out
    assert out["environment"]["env_var_names"] == ["API_KEY"]
    assert "env_vars" not in out["environment"]
    assert ENV_VAR_VALUE not in json.dumps(out, default=str) + repr(out)


CONTAINER_ENV_VALUE = "SENTINEL-container-env-91ac3d"
BAD_KEY_VALUE = "SENT-bad-4e7b10"


def _dry_run_with(**kwargs: Any) -> dict[str, Any]:
    with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport):
        return submit_job(
            cluster="ssh1",
            command="echo hi",
            work_dir="/remote/w",
            dry_run=True,
            **kwargs,
        )


@pytest.mark.parametrize("runtime", ["apptainer", "pyxis"])
def test_dry_run_redacts_container_env_values(planted: Path, runtime: str) -> None:
    spec = f"image=/img.sif,runtime={runtime},env=TOKEN={CONTAINER_ENV_VALUE}"
    if runtime == "pyxis":
        spec = f"image=img,runtime=pyxis,env=TOKEN={CONTAINER_ENV_VALUE}"
    out = _dry_run_with(container=spec)
    text = json.dumps(out, default=str) + repr(out)
    if out.get("success"):
        assert CONTAINER_ENV_VALUE not in text
        if runtime == "apptainer":
            assert "TOKEN" in text
    else:
        assert CONTAINER_ENV_VALUE not in text


def test_submit_does_not_redact_the_real_script(planted: Path) -> None:
    from srunx.domain import Job, JobEnvironment, JobResource
    from srunx.domain.jobs import ContainerResource
    from srunx.runtime.rendering import render_job_script
    from srunx.runtime.templates import get_template_path

    job = Job(
        name="j",
        command=["echo"],
        resources=JobResource(),
        environment=JobEnvironment(
            container=ContainerResource(
                runtime="apptainer",
                image="/img.sif",
                env={"TOKEN": CONTAINER_ENV_VALUE},
            )
        ),
    )
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        path = render_job_script(Path(get_template_path("base")), job, output_dir=tmp)
        assert CONTAINER_ENV_VALUE in Path(path).read_text()
    assert job.environment.container is not None
    assert job.environment.container.env["TOKEN"] == CONTAINER_ENV_VALUE


@pytest.mark.parametrize("bad_key", ["1BAD", "has space", "SLURM_X", "A\nB"])
def test_bad_env_key_error_reports_only_the_key(planted: Path, bad_key: str) -> None:
    out = _dry_run_with(env_vars={"OK_KEY": BAD_KEY_VALUE, bad_key: BAD_KEY_VALUE})
    assert out["success"] is False
    assert out["error_code"] == "usage_error"
    text = json.dumps(out, default=str) + repr(out)
    assert BAD_KEY_VALUE not in text
    assert bad_key in out["error"]


def test_bad_container_env_error_carries_no_values(planted: Path) -> None:
    out = _dry_run_with(
        container=f"image=/i.sif,runtime=pyxis,nv=true,env=TOKEN={CONTAINER_ENV_VALUE}"
    )
    assert out["success"] is False
    assert CONTAINER_ENV_VALUE not in json.dumps(out, default=str) + repr(out)
