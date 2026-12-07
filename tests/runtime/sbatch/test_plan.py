"""Tests for ``srunx.runtime.sbatch.plan``."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from srunx.common.config import ConfigError
from srunx.domain import Job, ShellJob
from srunx.runtime.sbatch.errors import SbatchUsageError
from srunx.runtime.sbatch.plan import (
    load_sbatch_config,
    parse_container_args,
    parse_env_vars,
    plan_sbatch,
    render_plan_script,
    typed_sbatch_args,
)
from srunx.runtime.sbatch.request import SbatchPlan, SbatchRequest
from srunx.ssh.core.config import MountConfig, ServerProfile
from tests.conftest import append_user_config
from tests.integration._local_shell import REAL_RUN

CONFIG = """
[defaults.resources]
partition = "gpu"
nodes = 2

[defaults.sbatch]
exclude = "n[1-4]"

[defaults.environment.env_vars]
CFG = "1"
BOTH = "cfg"
"""


def _plan(
    tmp_path: Path, request: SbatchRequest, cluster: str = "local", **kw: Any
) -> SbatchPlan:
    config = load_sbatch_config(cluster, kw.pop("unset", ()))
    return plan_sbatch(
        request,
        config=config,
        cluster_name=cluster,
        cluster_origin="--cluster",
        cwd=tmp_path,
    )


def _script(tmp_path: Path, body: str = "echo hi\n", name: str = "run.sh") -> Path:
    path = tmp_path / name
    path.write_text("#!/bin/bash\n" + body)
    return path


class TestPlanSbatch:
    def test_wrap_runs_the_command_under_bash(self, tmp_path: Path) -> None:
        plan = _plan(tmp_path, SbatchRequest(wrap="echo a && echo b"))
        assert plan.mode == "wrap"
        assert isinstance(plan.job, Job)
        assert plan.job.command == ["bash", "-c", "echo a && echo b"]
        assert plan.job.name == "job"
        assert plan.inject_job_name is True
        assert plan.extra_sbatch_args == ()
        assert plan.cluster_name == "local"
        assert plan.transport == "local"

    def test_env_vars_merge_config_then_request_then_code_dir(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        project = tmp_path / "proj"
        (project / ".srunx").mkdir(parents=True)
        (project / ".srunx" / "config.toml").write_text('name = "p"\n')
        from srunx.common.config import use_project

        with use_project(project):
            plan = _plan(
                tmp_path,
                SbatchRequest(
                    wrap="x", env_vars={"BOTH": "req", "SRUNX_CODE_DIR": "user"}
                ),
            )
        assert plan.job.environment.env_vars == {
            "CFG": "1",
            "BOTH": "req",
            "SRUNX_CODE_DIR": str(project.resolve()),
        }
        assert plan.code_dir == str(project.resolve())
        assert plan.project_root == project.resolve()

    def test_config_env_vars_are_left_alone_without_request_env_or_code_dir(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        plan = _plan(tmp_path, SbatchRequest(wrap="x"))
        # nothing provided and no project: the model fills from the config itself
        assert plan.job.environment.env_vars == {"CFG": "1", "BOTH": "cfg"}
        assert plan.code_dir is None

    def test_only_provided_values_are_forwarded(self, tmp_path: Path) -> None:
        script = _script(tmp_path)
        append_user_config('[defaults.resources]\npartition = "gpu"\n')
        plan = _plan(tmp_path, SbatchRequest(script=script))
        # configured value, script silent, nothing typed: forwarded from config
        assert plan.extra_sbatch_args == ("--partition=gpu",)
        plan = _plan(tmp_path, SbatchRequest(script=script, partition="cpu"))
        assert plan.extra_sbatch_args == ("--partition=cpu",)
        plan = _plan(tmp_path, SbatchRequest(script=script, gpus_per_node=0))
        assert "--gpus-per-node=0" in plan.extra_sbatch_args  # 0 is a provided value

    def test_script_directive_beats_config(self, tmp_path: Path) -> None:
        append_user_config('[defaults.resources]\npartition = "gpu"\n')
        script = _script(tmp_path, "#SBATCH --partition=cpu\necho\n")
        plan = _plan(tmp_path, SbatchRequest(script=script))
        assert plan.extra_sbatch_args == ()
        assert plan.directives == {"--partition": "cpu"}

    def test_token_order_inherited_table_typed_passthrough(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        script = _script(tmp_path)
        plan = _plan(
            tmp_path,
            SbatchRequest(
                script=script,
                partition="x",
                gres="gpu:1",
                log_dir="/l",
                sbatch_args=("--qos=q", "--output=/o.log"),
            ),
        )
        assert plan.extra_sbatch_args == (
            "--nodes=2",
            "--exclude=n[1-4]",
            "--partition=x",
            "--output=/l/%x_%j.log",
            "--error=/l/%x_%j.log",
            "--gres=gpu:1",
            "--qos=q",
            "--output=/o.log",
        )

    def test_wrap_tokens_gres_first_then_configured_then_passthrough(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        plan = _plan(
            tmp_path,
            SbatchRequest(wrap="x", gres="gpu:2", sbatch_args=("--qos=q",)),
        )
        assert plan.extra_sbatch_args == ("--gres=gpu:2", "--exclude=n[1-4]", "--qos=q")
        assert isinstance(plan.job, Job)
        assert plan.job.resources.gpus_per_node == 0  # gres decides GPUs

    def test_defaults_sbatch_suppressed_by_request_or_directive(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        script = _script(tmp_path)
        plan = _plan(
            tmp_path, SbatchRequest(script=script, sbatch_args=("--exclude=mine",))
        )
        assert plan.extra_sbatch_args[-1] == "--exclude=mine"
        assert "--exclude=n[1-4]" not in plan.extra_sbatch_args

        with_directive = _script(tmp_path, "#SBATCH --exclude=d\necho\n", "d.sh")
        plan = _plan(tmp_path, SbatchRequest(script=with_directive))
        assert not any("exclude" in t for t in plan.extra_sbatch_args)

    def test_defaults_sbatch_suppressed_by_custom_template_directive(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG)
        template = tmp_path / "t.jinja"
        template.write_text("#!/bin/bash\n#SBATCH --exclude=t\nsrun {{ command }}\n")
        plan = _plan(tmp_path, SbatchRequest(wrap="x", template=str(template)))
        assert plan.extra_sbatch_args == ()
        plan = _plan(tmp_path, SbatchRequest(wrap="x", template="base"))
        assert plan.extra_sbatch_args == ("--exclude=n[1-4]",)

    def test_unset_drops_inherited_defaults(self, tmp_path: Path) -> None:
        append_user_config(CONFIG)
        plan = _plan(
            tmp_path,
            SbatchRequest(wrap="x"),
            unset=["partition", "sbatch.exclude"],
        )
        assert plan.extra_sbatch_args == ()
        assert isinstance(plan.job, Job)
        assert plan.job.resources.partition is None

    def test_conflicting_configured_options_are_a_config_error(
        self, tmp_path: Path
    ) -> None:
        append_user_config(
            '[defaults.resources]\nmemory_per_node = "8GB"\n'
            '[defaults.sbatch]\nmem-per-cpu = "1G"\n'
        )
        with pytest.raises(ConfigError, match="conflicts with --mem=8GB"):
            _plan(tmp_path, SbatchRequest(script=_script(tmp_path)))

    def test_resolved_values_carry_their_sources(self, tmp_path: Path) -> None:
        append_user_config(CONFIG)
        plan = _plan(tmp_path, SbatchRequest(wrap="x", nodes=5))
        by_key = {r.key: r for r in plan.resolved}
        assert (by_key["nodes"].value, by_key["nodes"].source) == ("5", "command line")
        assert by_key["partition"].value == "gpu"
        assert by_key["partition"].source.endswith("config.toml")
        assert by_key["ntasks_per_node"].source == ""  # built-in default
        assert plan.merge.forwarded["--exclude"][0] == "n[1-4]"

    @pytest.mark.parametrize(
        ("request_kwargs", "message"),
        [
            ({"wrap": "x", "script": "S"}, "mutually exclusive"),
            ({}, "Missing job source"),
            ({"wrap": "x", "script_args": ("a",)}, "Script arguments require a script"),
            ({"wrap": "x", "sbatch_args": ("--clusters=o",)}, "--clusters/-M"),
            ({"wrap": "x", "sbatch_args": ("-Mo",)}, "--clusters/-M"),
            ({"wrap": "x", "sbatch_args": ("--parsable",)}, "not allowed"),
            ({"wrap": "x", "sbatch_args": ("--array",)}, "requires a value"),
            ({"wrap": "x", "sbatch_args": ("nodash",)}, "single sbatch option token"),
            ({"wrap": "x", "snapshot": True}, "--snapshot cannot be combined"),
        ],
    )
    def test_invalid_requests_raise_usage_errors(
        self, tmp_path: Path, request_kwargs: dict[str, Any], message: str
    ) -> None:
        kwargs = dict(request_kwargs)
        if kwargs.get("script") == "S":
            kwargs["script"] = _script(tmp_path)
        with pytest.raises(SbatchUsageError, match=message) as exc_info:
            _plan(tmp_path, SbatchRequest(**kwargs))
        assert exc_info.value.exit_code == 2

    def test_script_directive_clusters_is_rejected(self, tmp_path: Path) -> None:
        for body in ("#SBATCH --clusters=o\n", "#SBATCH -M o\n"):
            script = _script(tmp_path, body + "echo\n")
            with pytest.raises(SbatchUsageError, match="#SBATCH --clusters/-M"):
                _plan(tmp_path, SbatchRequest(script=script))

    def test_unreadable_script_plans_with_no_directives(self, tmp_path: Path) -> None:
        plan = _plan(tmp_path, SbatchRequest(script=tmp_path / "missing.sh"))
        assert plan.directives == {}
        assert plan.job.name == "missing.sh"
        assert render_plan_script(plan) is None

    def test_name_resolution(self, tmp_path: Path) -> None:
        plain = _script(tmp_path, name="plain.sh")
        named = _script(tmp_path, "#SBATCH --job-name=fromscript\necho\n", "n.sh")
        plan = _plan(tmp_path, SbatchRequest(script=plain))
        assert (plan.job.name, plan.inject_job_name) == ("plain.sh", True)
        plan = _plan(tmp_path, SbatchRequest(script=named))
        assert (plan.job.name, plan.inject_job_name) == ("fromscript", False)
        plan = _plan(tmp_path, SbatchRequest(script=named, name="typed"))
        assert (plan.job.name, plan.inject_job_name) == ("typed", True)
        plan = _plan(tmp_path, SbatchRequest(wrap="x", name="w"))
        assert (plan.job.name, plan.inject_job_name) == ("w", True)

    def test_script_job_carries_script_args(self, tmp_path: Path) -> None:
        plan = _plan(
            tmp_path,
            SbatchRequest(script=_script(tmp_path), script_args=("a", "--b")),
        )
        assert isinstance(plan.job, ShellJob)
        assert plan.job.script_args == ["a", "--b"]
        assert plan.script_path == tmp_path / "run.sh"

    @pytest.mark.parametrize(
        ("sbatch_args", "directive", "expected"),
        [
            (("--array=1-3",), "", True),
            (("-a1-3",), "", True),
            ((), "#SBATCH --array=1-3\n", True),
            ((), "#SBATCH -a 1-3\n", True),
            (("--qos=q",), "", False),
            ((), "", False),
        ],
    )
    def test_is_array(
        self,
        tmp_path: Path,
        sbatch_args: tuple[str, ...],
        directive: str,
        expected: bool,
    ) -> None:
        script = _script(tmp_path, directive + "echo\n")
        plan = _plan(tmp_path, SbatchRequest(script=script, sbatch_args=sbatch_args))
        assert plan.is_array is expected
        wrap_plan = _plan(tmp_path, SbatchRequest(wrap="x", sbatch_args=sbatch_args))
        assert wrap_plan.is_array is bool(sbatch_args and sbatch_args[0] != "--qos=q")

    def test_is_array_from_configured_sbatch_default(self, tmp_path: Path) -> None:
        append_user_config('[defaults.sbatch]\narray = "1-4"\n')
        wrap = _plan(tmp_path, SbatchRequest(wrap="x"))
        assert "--array=1-4" in wrap.extra_sbatch_args
        assert wrap.is_array is True
        script = _plan(tmp_path, SbatchRequest(script=_script(tmp_path)))
        assert script.is_array is True

    def test_is_array_from_custom_template_directive(self, tmp_path: Path) -> None:
        template = tmp_path / "t.jinja"
        template.write_text("#!/bin/bash\n#SBATCH --array=1-3\nsrun {{ command }}\n")
        plan = _plan(tmp_path, SbatchRequest(wrap="x", template=str(template)))
        assert plan.is_array is True
        plain = tmp_path / "p.jinja"
        plain.write_text("#!/bin/bash\nsrun {{ command }}\n")
        assert (
            _plan(tmp_path, SbatchRequest(wrap="x", template=str(plain))).is_array
            is False
        )

    def test_container_rules(self, tmp_path: Path) -> None:
        append_user_config(
            '[defaults.environment.container]\nimage = "cfg.sqsh"\n'
            'runtime = "apptainer"\n'
        )

        def container(**kw: Any) -> Any:
            return _plan(
                tmp_path, SbatchRequest(wrap="x", **kw)
            ).job.environment.container

        c = container(container="img.sqsh")
        assert (c.image, c.runtime) == ("img.sqsh", "apptainer")
        c = container(container="img.sqsh", container_runtime="pyxis")
        assert (c.image, c.runtime) == ("img.sqsh", "pyxis")
        c = container(container="image=a.sif,runtime=singularity")
        assert (c.image, c.runtime) == ("a.sif", "singularity")
        assert container(no_container=True) is None
        c = container(container_runtime="singularity")
        assert (c.image, c.runtime) == ("cfg.sqsh", "singularity")
        c = container()
        assert (c.image, c.runtime) == ("cfg.sqsh", "apptainer")

    def test_runtime_alone_is_a_noop_without_a_configured_container(
        self, tmp_path: Path
    ) -> None:
        plan = _plan(tmp_path, SbatchRequest(wrap="x", container_runtime="apptainer"))
        assert plan.job.environment.container is None

    def test_conda_and_venv(self, tmp_path: Path) -> None:
        plan = _plan(tmp_path, SbatchRequest(wrap="x", conda="c"))
        assert (plan.job.environment.conda, plan.job.environment.venv) == ("c", None)
        plan = _plan(tmp_path, SbatchRequest(wrap="x", venv="/v"))
        assert (plan.job.environment.conda, plan.job.environment.venv) == (None, "/v")

    def test_log_and_work_dir_go_to_the_wrap_job(self, tmp_path: Path) -> None:
        plan = _plan(tmp_path, SbatchRequest(wrap="x", log_dir="/l", work_dir="/w"))
        assert isinstance(plan.job, Job)
        assert (plan.job.log_dir, plan.job.work_dir) == ("/l", "/w")

    def test_typed_sbatch_args(self) -> None:
        assert typed_sbatch_args(SbatchRequest(wrap="x")) == []
        assert typed_sbatch_args(
            SbatchRequest(
                wrap="x",
                work_dir="/w",
                time_limit="5:00",
                nodes=2,
                memory_per_node="",
                gres="gpu:1",
            )
        ) == ["--nodes=2", "--time=5:00", "--chdir=/w", "--gres=gpu:1"]

    def test_to_dict_is_json_and_hides_environment_values(self, tmp_path: Path) -> None:
        plan = _plan(
            tmp_path,
            SbatchRequest(wrap="x", env_vars={"TOKEN": "sentinel-secret"}),
        )
        data = plan.to_dict()
        text = json.dumps(data)
        assert "sentinel-secret" not in text
        assert data["job"]["environment"]["env_var_names"] == ["TOKEN"]
        assert data["mode"] == "wrap"
        assert data["sbatch_args"] == []


class TestPlanSbatchSsh:
    @pytest.fixture
    def ssh_profile(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        add_clusters: Callable[..., None],
    ) -> ServerProfile:
        from srunx.ssh.core.config import ConfigManager

        add_clusters("gold")
        (tmp_path / "proj").mkdir()
        key = tmp_path / "id_rsa"
        key.write_text("dummy")
        profile = ServerProfile(
            hostname="h",
            username="u",
            key_filename=str(key),
            mounts=(
                MountConfig(name="ml", local=str(tmp_path / "proj"), remote="/r/proj"),
            ),
        )
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)
        return profile

    def test_in_place_candidate_code_dir_and_translated_defaults(
        self, tmp_path: Path, ssh_profile: ServerProfile
    ) -> None:
        append_user_config(f'[defaults]\nlog_dir = "{tmp_path}/proj/logs"\n')
        script = _script(tmp_path / "proj", name="train.sbatch")
        plan = _plan(tmp_path, SbatchRequest(script=script), cluster="gold")
        assert plan.transport == "ssh"
        assert plan.code_dir == "/r/proj"
        assert plan.job.environment.env_vars == {"SRUNX_CODE_DIR": "/r/proj"}
        assert plan.extra_sbatch_args == (
            "--output=/r/proj/logs/%x_%j.log",
            "--error=/r/proj/logs/%x_%j.log",
        )
        assert plan.in_place_mount is not None
        assert plan.in_place_mount.name == "ml"
        assert plan.in_place_mount.remote == "/r/proj"
        assert plan.in_place_mount.sync_enabled is True
        assert plan.to_dict()["in_place_mount"]["name"] == "ml"

    def test_no_in_place_mount_for_outside_scripts_templates_and_wrap(
        self, tmp_path: Path, ssh_profile: ServerProfile
    ) -> None:
        outside = _script(tmp_path, name="outside.sh")
        assert (
            _plan(tmp_path, SbatchRequest(script=outside), "gold").in_place_mount
            is None
        )
        inside = _script(tmp_path / "proj", name="in.sh")
        assert (
            _plan(
                tmp_path, SbatchRequest(script=inside, template="base"), "gold"
            ).in_place_mount
            is None
        )
        assert _plan(tmp_path, SbatchRequest(wrap="x"), "gold").in_place_mount is None

    def test_route_and_sync_required_are_decided_in_the_plan(
        self, tmp_path: Path, ssh_profile: ServerProfile
    ) -> None:
        inside = _script(tmp_path / "proj", name="in.sh")
        outside = _script(tmp_path, name="outside.sh")

        plan = _plan(tmp_path, SbatchRequest(script=inside), "gold")
        assert (plan.route, plan.sync_required) == ("in_place", True)
        assert plan.submission is not None
        assert plan.submission.remote_script_path == "/r/proj/in.sh"

        no_sync = _plan(tmp_path, SbatchRequest(script=inside, sync=False), "gold")
        assert (no_sync.route, no_sync.sync_required) == ("in_place", False)

        assert _plan(tmp_path, SbatchRequest(script=outside), "gold").route == (
            "temp_upload"
        )
        assert _plan(tmp_path, SbatchRequest(wrap="x"), "gold").sync_required is False
        templated = _plan(
            tmp_path, SbatchRequest(script=inside, template="base"), "gold"
        )
        assert (templated.route, templated.sync_required) == ("temp_upload", False)

        local = _plan(tmp_path, SbatchRequest(wrap="x"), "local")
        assert (local.route, local.sync_required, local.submission) == (
            "local",
            False,
            None,
        )

    def test_mount_with_sync_disabled_never_requires_a_sync(
        self,
        tmp_path: Path,
        ssh_profile: ServerProfile,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.ssh.core.config import ConfigManager

        quiet = ServerProfile(
            hostname="h",
            username="u",
            key_filename=ssh_profile.key_filename,
            mounts=(
                MountConfig(
                    name="ml",
                    local=str(tmp_path / "proj"),
                    remote="/r/proj",
                    sync=False,
                ),
            ),
        )
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: quiet)
        inside = _script(tmp_path / "proj", name="in.sh")
        plan = _plan(tmp_path, SbatchRequest(script=inside, sync=True), "gold")
        assert (plan.route, plan.sync_required) == ("in_place", False)

    def test_snapshot_requires_an_ssh_cluster(self, tmp_path: Path) -> None:
        script = _script(tmp_path)
        with pytest.raises(SbatchUsageError, match="requires an SSH cluster"):
            _plan(tmp_path, SbatchRequest(script=script, snapshot=True), "local")


class TestDryRunSideEffects:
    """Planning and rendering never sync, approve, snapshot, lock or submit."""

    @pytest.fixture
    def spies(self, monkeypatch: pytest.MonkeyPatch) -> dict[str, MagicMock]:
        spies = {
            "rsync": MagicMock(name="sync_mount_by_name"),
            "ensure_approved": MagicMock(name="ensure_approved"),
            "approve": MagicMock(name="approve"),
            "lock": MagicMock(name="acquire_sync_lock"),
            "snapshot_service": MagicMock(name="SnapshotService"),
            "slurm": MagicMock(name="Slurm"),
            "mount_sync_session": MagicMock(name="mount_sync_session"),
        }
        monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", spies["rsync"])
        monkeypatch.setattr(
            "srunx.sync.mount_helpers.sync_mount_by_name", spies["rsync"]
        )
        monkeypatch.setattr(
            "srunx.sync.approval.ensure_approved", spies["ensure_approved"]
        )
        monkeypatch.setattr("srunx.sync.approval.approve", spies["approve"])
        monkeypatch.setattr("srunx.sync.lock.acquire_sync_lock", spies["lock"])
        monkeypatch.setattr("srunx.sync.service.acquire_sync_lock", spies["lock"])
        monkeypatch.setattr(
            "srunx.sync.service.mount_sync_session", spies["mount_sync_session"]
        )
        monkeypatch.setattr(
            "srunx.snapshot.service.SnapshotService.leased_snapshot",
            spies["snapshot_service"],
        )
        monkeypatch.setattr(
            "srunx.snapshot.service.SnapshotService.__init__", spies["snapshot_service"]
        )
        monkeypatch.setattr("srunx.slurm.local.Slurm", spies["slurm"])
        return spies

    @staticmethod
    def _assert_untouched(spies: dict[str, MagicMock]) -> None:
        called = {name: spy.call_args_list for name, spy in spies.items() if spy.called}
        assert called == {}

    @pytest.fixture
    def commands(self, monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
        """Run real git, record every subprocess; none may be sbatch / rsync / ssh."""
        seen: list[list[str]] = []

        def _run(cmd: Any, *a: Any, **k: Any) -> Any:
            seen.append([str(c) for c in cmd])
            return REAL_RUN(cmd, *a, **k)

        monkeypatch.setattr(subprocess, "run", _run)
        return seen

    def test_wrap(self, tmp_path: Path, spies: dict[str, MagicMock]) -> None:
        plan = _plan(tmp_path, SbatchRequest(wrap="echo hi", sbatch_args=("--qos=q",)))
        script = render_plan_script(plan)
        assert script is not None
        assert "#SBATCH --job-name=job" in script
        assert "bash -c 'echo hi'" in script
        self._assert_untouched(spies)

    def test_in_place_script_over_ssh(
        self,
        tmp_path: Path,
        spies: dict[str, MagicMock],
        add_clusters: Callable[..., None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.ssh.core.config import ConfigManager

        add_clusters("gold")
        (tmp_path / "proj").mkdir()
        profile = ServerProfile(
            hostname="h",
            username="u",
            key_filename=str(tmp_path / "k"),
            mounts=(
                MountConfig(name="ml", local=str(tmp_path / "proj"), remote="/r/proj"),
            ),
        )
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)
        script = _script(tmp_path / "proj", "#SBATCH --job-name=j\necho\n", "t.sbatch")
        plan = _plan(tmp_path, SbatchRequest(script=script, sync=True), "gold")
        assert render_plan_script(plan) == "#SBATCH --job-name=j"
        assert plan.in_place_mount is not None
        self._assert_untouched(spies)

    def test_snapshot(
        self,
        tmp_path: Path,
        spies: dict[str, MagicMock],
        commands: list[list[str]],
        add_clusters: Callable[..., None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.ssh.core.config import ConfigManager

        add_clusters("gold")
        monkeypatch.setattr(
            ConfigManager,
            "get_profile",
            lambda self, name: MagicMock(snapshot_root=None),
        )
        repo = tmp_path / "repo"
        repo.mkdir()
        env = {
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@e.com",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@e.com",
        }
        import os

        for args in (["init", "-q", "-b", "main"], ["add", "-A"]):
            if args[0] == "add":
                (repo / "job.sbatch").write_text("#!/bin/bash\n#SBATCH -J snap\necho\n")
            REAL_RUN(["git", *args], cwd=repo, check=True, capture_output=True)
        REAL_RUN(
            ["git", "commit", "-q", "-m", "c"],
            cwd=repo,
            check=True,
            capture_output=True,
            env={**os.environ, **env},
        )
        commands.clear()
        plan = plan_sbatch(
            SbatchRequest(script=repo / "job.sbatch", snapshot=True),
            config=load_sbatch_config("gold"),
            cluster_name="gold",
            cwd=repo,
        )
        assert plan.mode == "snapshot"
        assert plan.snapshot_plan is not None
        assert plan.job.name == "snap"
        assert render_plan_script(plan) == "#SBATCH -J snap"
        self._assert_untouched(spies)
        # only read-only local git queries ran
        assert commands
        assert {c[0] for c in commands} == {"git"}
        assert not any(c[1] in {"push", "commit", "add"} for c in commands)


class TestParseEnvVars:
    """``parse_env_vars`` (moved from the CLI helpers)."""

    def test_parse_env_vars(self):
        """Test parsing environment variables."""
        # Test empty input
        assert parse_env_vars(None) == {}
        assert parse_env_vars([]) == {}

        # Test single variable
        result = parse_env_vars(["KEY=value"])
        assert result == {"KEY": "value"}

        # Test multiple variables
        result = parse_env_vars(["KEY1=value1", "KEY2=value2"])
        assert result == {"KEY1": "value1", "KEY2": "value2"}

        # Test variable with equals in value
        result = parse_env_vars(["PATH=/bin:/usr/bin"])
        assert result == {"PATH": "/bin:/usr/bin"}

        # Test invalid format
        with pytest.raises(ValueError, match="Invalid environment variable format"):
            parse_env_vars(["INVALID_FORMAT"])


class TestParseContainerArgs:
    """Test parse_container_args() function (T6.3)."""

    def test_parse_simple_image(self):
        """Test parsing a simple image path."""

        result = parse_container_args("pytorch/pytorch:latest")
        assert result is not None
        assert result.image == "pytorch/pytorch:latest"
        assert result.runtime == "pyxis"  # default

    def test_parse_none_returns_none(self):
        """Test parsing None returns None."""

        result = parse_container_args(None)
        assert result is None

    def test_parse_empty_string_returns_none(self):
        """Test parsing empty string returns None."""

        result = parse_container_args("")
        assert result is None

    def test_parse_runtime_apptainer(self):
        """Test parsing with runtime=apptainer."""

        result = parse_container_args("image=test.sif,runtime=apptainer,nv=true")
        assert result is not None
        assert result.image == "test.sif"
        assert result.runtime == "apptainer"
        assert result.nv is True

    def test_parse_bind_alias(self):
        """Test parsing with bind= alias for mounts."""

        result = parse_container_args(
            "image=test.sif,bind=/data:/data;/scratch:/scratch,runtime=apptainer"
        )
        assert result is not None
        assert result.mounts == ["/data:/data", "/scratch:/scratch"]

    def test_parse_mounts_key(self):
        """Test parsing with mounts= key."""

        result = parse_container_args(
            "image=test.sif,mounts=/data:/data;/scratch:/scratch"
        )
        assert result is not None
        assert result.mounts == ["/data:/data", "/scratch:/scratch"]

    def test_parse_apptainer_options(self):
        """Test parsing all Apptainer-specific options."""

        result = parse_container_args(
            "image=test.sif,runtime=apptainer,nv=true,rocm=true,"
            "cleanenv=true,fakeroot=true,writable_tmpfs=true,"
            "overlay=/overlay.img"
        )
        assert result is not None
        assert result.runtime == "apptainer"
        assert result.nv is True
        assert result.rocm is True
        assert result.cleanenv is True
        assert result.fakeroot is True
        assert result.writable_tmpfs is True
        assert result.overlay == "/overlay.img"

    def test_parse_env_in_container_args(self):
        """Test parsing env key=value pairs in container args."""

        result = parse_container_args(
            "image=test.sif,runtime=apptainer,env=KEY1=VAL1;KEY2=VAL2"
        )
        assert result is not None
        assert result.env == {"KEY1": "VAL1", "KEY2": "VAL2"}

    def test_parse_workdir(self):
        """Test parsing workdir."""

        result = parse_container_args("image=test.sif,workdir=/workspace")
        assert result is not None
        assert result.workdir == "/workspace"

    def test_parse_bare_runtime_only(self):
        """Test parsing a bare runtime=apptainer without image."""

        result = parse_container_args("runtime=apptainer")
        assert result is not None
        assert result.runtime == "apptainer"
        assert result.image is None


class TestGitignoredInPlaceScript:
    """#266: a git-ignored script under a synced mount is never uploaded, so
    running it in place would run a stale remote copy."""

    @pytest.fixture
    def repo_profile(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        add_clusters: Callable[..., None],
        make_repo: Callable[..., Path],
    ) -> Callable[..., ServerProfile]:
        from srunx.ssh.core.config import ConfigManager

        add_clusters("gold")
        repo = make_repo(
            tmp_path / "proj", ["ok.sh", "local_run.sh"], "local_run.sh\n*.sh.bak\n"
        )

        def _make(**mount_kw: Any) -> ServerProfile:
            profile = ServerProfile(
                hostname="h",
                username="u",
                key_filename="",
                mounts=(
                    MountConfig(name="ml", local=str(repo), remote="/r", **mount_kw),
                ),
            )
            monkeypatch.setattr(ConfigManager, "get_profile", lambda s, n: profile)
            return profile

        return _make

    def test_ignored_script_is_a_usage_error(self, tmp_path, repo_profile):
        repo_profile()
        script = tmp_path / "proj" / "local_run.sh"
        with pytest.raises(SbatchUsageError) as info:
            _plan(tmp_path, SbatchRequest(script=script), "gold")
        message = str(info.value)
        assert "local_run.sh" in message
        assert "git-ignored" in message
        assert "gitignore = false" in message
        assert info.value.exit_code == 2

    def test_not_ignored_script_runs_in_place(self, tmp_path, repo_profile):
        repo_profile()
        plan = _plan(
            tmp_path, SbatchRequest(script=tmp_path / "proj" / "ok.sh"), "gold"
        )
        assert plan.route == "in_place"

    @pytest.mark.parametrize("mount_kw", [{"gitignore": False}, {"sync": False}])
    def test_opted_out_or_shared_storage_mount_is_allowed(
        self, tmp_path, repo_profile, mount_kw
    ):
        repo_profile(**mount_kw)
        plan = _plan(
            tmp_path,
            SbatchRequest(script=tmp_path / "proj" / "local_run.sh"),
            "gold",
        )
        assert plan.route == "in_place"

    def test_no_sync_uses_the_remote_copy_as_is(self, tmp_path, repo_profile):
        """``--no-sync``: nothing is pushed, so nothing is skipped either."""
        repo_profile()
        plan = _plan(
            tmp_path,
            SbatchRequest(script=tmp_path / "proj" / "local_run.sh", sync=False),
            "gold",
        )
        assert plan.route == "in_place"
