"""Tests for srunx.mcp.tools.jobs.

Every cluster-acting tool routes through ``srunx.mcp.transport.mcp_transport``
(see :mod:`srunx.mcp.transport`). Rather than reproducing the
``resolve_transport`` ladder, these tests patch ``mcp_transport`` at the tool
module's lookup site with a contextmanager that yields a controllable ``rt``
(a stand-in :class:`~srunx.transport.ResolvedTransport`). Local vs SSH is just
``rt.transport_type``; both share the single ``rt.job_ops`` path.
"""

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from srunx.domain import ShellJob
from srunx.mcp.tools.jobs import (
    cancel_job,
    get_job_logs,
    get_job_status,
    list_jobs,
    submit_job,
)
from srunx.runtime.rendering import SubmissionRenderContext


def _fake_transport(rt):
    """Build a patch target for ``mcp_transport`` yielding *rt*."""

    @contextmanager
    def _cm(cluster, **kwargs):
        yield rt

    return _cm


def _make_rt(transport_type="local"):
    """A minimal ResolvedTransport double.

    ``job_ops`` is a MagicMock exposing submit / queue / status / cancel /
    get_job_output_detailed; ``submission_context`` defaults to None (local).
    """
    rt = MagicMock()
    rt.transport_type = transport_type
    rt.submission_context = None
    return rt


class FakeSlurm:
    """Stand-in for ``srunx.slurm.local.Slurm`` capturing what ``submit_sbatch`` hands over."""

    instances: list["FakeSlurm"] = []

    def __init__(self, callbacks=None):
        self.calls: list[tuple] = []
        FakeSlurm.instances.append(self)

    def submit(self, job, **kw):
        self.calls.append((job, kw))
        job.job_id = "5"
        from srunx.observability.storage.cli_helpers import record_submission_from_job

        record_submission_from_job(job)
        return job


@pytest.fixture
def fake_slurm(monkeypatch):
    FakeSlurm.instances = []
    monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
    return FakeSlurm


def _scoped_transport(rt):
    """Like ``_fake_transport`` but honours ``project`` the way ``mcp_transport`` does."""
    from srunx.common.config import project_scope

    @contextmanager
    def _cm(cluster, *, project=None, **kwargs):
        with project_scope(project):
            yield rt

    return _cm


def _local_rt():
    rt = _make_rt("local")
    rt.scheduler_key = "local"
    rt.profile_name = None
    return rt


def _submitted(fake_slurm):
    (inst,) = fake_slurm.instances
    ((job, kw),) = inst.calls
    return job, kw


def _call(rt, **kwargs):
    kwargs.setdefault("cluster", "local")
    with patch("srunx.mcp.tools.jobs.mcp_transport", _scoped_transport(rt)):
        return submit_job(**kwargs)


def _project(tmp_path, body=""):
    root = tmp_path / "proj"
    (root / ".srunx").mkdir(parents=True)
    (root / ".srunx" / "config.toml").write_text('name = "p"\n' + body)
    return root


class TestSubmitJobParity:
    """``submit_job`` hands the scheduler what ``srunx sbatch`` would."""

    def test_name_defaults_to_none(self):
        import inspect

        assert inspect.signature(submit_job).parameters["name"].default is None

    def test_wrap_runs_under_bash(self, fake_slurm):
        result = _call(_local_rt(), command="a && b")
        job, _ = _submitted(fake_slurm)
        assert result["success"] is True
        assert job.command == ["bash", "-c", "a && b"]
        assert result["job_id"] == "5"
        assert result["name"] == "job"
        assert result["status"] == "PENDING"

    def test_name_is_used(self, fake_slurm):
        result = _call(_local_rt(), command="x", name="train")
        job, _ = _submitted(fake_slurm)
        assert job.name == "train"
        assert result["name"] == "train"

    def test_env_vars_merge_over_config_and_code_dir(self, fake_slurm, tmp_path):
        from tests.conftest import append_user_config

        append_user_config('[defaults.environment.env_vars]\nA = "1"\nB = "cfg"\n')
        root = _project(tmp_path)
        _call(
            _local_rt(),
            command="x",
            env_vars={"B": "2", "C": "3"},
            project=str(root),
        )
        job, _ = _submitted(fake_slurm)
        assert job.environment.env_vars == {
            "A": "1",
            "B": "2",
            "C": "3",
            "SRUNX_CODE_DIR": str(root.resolve()),
        }

    def test_env_values_never_returned(self, fake_slurm):
        result = _call(_local_rt(), command="x", env_vars={"TOKEN": "sekret-value"})
        assert result["success"] is True
        assert "sekret-value" not in repr(result)

    def test_invalid_env_var_name_is_usage_error(self, fake_slurm):
        result = _call(_local_rt(), command="x", env_vars={"A=B": "1"})
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_defaults_sbatch_forwarded(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.sbatch]\nexclude = "n1"\n')
        _call(_local_rt(), command="x")
        _, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--exclude=n1"]

    def test_caller_sbatch_args_suppress_configured_option(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.sbatch]\nexclude = "n1"\n')
        _call(_local_rt(), command="x", sbatch_args=["--exclude=n2"])
        _, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--exclude=n2"]

    def test_configured_resources_apply_and_unset_drops_them(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.resources]\npartition = "gpu"\n')
        _call(_local_rt(), command="x")
        job, _ = _submitted(fake_slurm)
        assert job.resources.partition == "gpu"

        fake_slurm.instances = []
        _call(_local_rt(), command="x", unset=["partition"])
        job, _ = _submitted(fake_slurm)
        assert job.resources.partition is None

    def test_gres_is_forwarded_first(self, fake_slurm):
        _call(_local_rt(), command="x", gres="gpu:2", sbatch_args=["--qos=q"])
        job, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--gres=gpu:2", "--qos=q"]
        assert job.resources.gpus_per_node == 0

    def test_resource_arguments(self, fake_slurm):
        _call(
            _local_rt(),
            command="x",
            nodes=2,
            gpus_per_node=1,
            ntasks_per_node=4,
            cpus_per_task=3,
            memory_per_node="8GB",
            time_limit="1:00:00",
            partition="p",
            nodelist="n1",
            conda="env",
            log_dir="/logs",
        )
        job, _ = _submitted(fake_slurm)
        r = job.resources
        assert (r.nodes, r.gpus_per_node, r.ntasks_per_node, r.cpus_per_task) == (
            2,
            1,
            4,
            3,
        )
        assert (r.memory_per_node, r.time_limit, r.partition, r.nodelist) == (
            "8GB",
            "1:00:00",
            "p",
            "n1",
        )
        assert job.environment.conda == "env"
        assert job.log_dir == "/logs"

    def test_container_options(self, fake_slurm):
        _call(
            _local_rt(),
            command="x",
            container="/img.sif",
            container_runtime="apptainer",
        )
        job, _ = _submitted(fake_slurm)
        assert job.environment.container.image == "/img.sif"
        assert job.environment.container.runtime == "apptainer"

    def test_no_container_suppresses_configured_container(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.environment.container]\nimage = "/cfg.sif"\n')
        _call(_local_rt(), command="x")
        job, _ = _submitted(fake_slurm)
        assert job.environment.container.image == "/cfg.sif"

        fake_slurm.instances = []
        _call(_local_rt(), command="x", no_container=True)
        job, _ = _submitted(fake_slurm)
        assert job.environment.container is None

    def test_template_is_handed_to_the_client(self, fake_slurm):
        _call(_local_rt(), command="x", template="base")
        _, kw = _submitted(fake_slurm)
        assert kw["template_path"] == "base"

    @pytest.mark.parametrize(
        "tokens", [["--parsable"], ["--wrap=x"], ["-M", "x"], ["--clusters=x"]]
    )
    def test_rejected_sbatch_args_submit_nothing(self, fake_slurm, tokens):
        result = _call(_local_rt(), command="x", sbatch_args=tokens)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_cluster_is_never_implicit(self, monkeypatch):
        monkeypatch.setenv("SRUNX_CLUSTER", "local")
        result = submit_job(command="x")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_ssh_uses_configured_work_dir(self, add_clusters, monkeypatch):
        from tests.conftest import append_user_config

        add_clusters("gold")
        append_user_config('[defaults]\nwork_dir = "/cfg/work"\n')
        rt = _ssh_rt()
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is True, result
        job = rt.job_ops.submit.call_args.args[0]
        assert job.work_dir == "/cfg/work"

    def test_ssh_explicit_work_dir_wins(self, add_clusters):
        from tests.conftest import append_user_config

        add_clusters("gold")
        append_user_config('[defaults]\nwork_dir = "/cfg/work"\n')
        rt = _ssh_rt()
        _call(rt, command="x", cluster="gold", work_dir="/mine")
        assert rt.job_ops.submit.call_args.args[0].work_dir == "/mine"

    def test_ssh_without_any_work_dir_is_an_error(self, add_clusters):
        add_clusters("gold")
        rt = _ssh_rt()
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert "work_dir is required" in result["error"]
        rt.job_ops.submit.assert_not_called()

    def test_ssh_mount_default_work_dir_satisfies_the_requirement(self, add_clusters):
        add_clusters("gold")
        rt = _ssh_rt()
        rt.submission_context = SubmissionRenderContext(default_work_dir="/mount/root")
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is True, result

    def test_submission_failure_is_reported(self, monkeypatch):
        class Boom(FakeSlurm):
            def submit(self, job, **kw):
                raise RuntimeError("slurm not available")

        monkeypatch.setattr("srunx.slurm.local.Slurm", Boom)
        result = _call(_local_rt(), command="echo hi")
        assert result["success"] is False
        assert "slurm not available" in result["error"]
        assert result["error_code"] == "internal_error"

    @pytest.mark.parametrize(
        ("stderr", "returncode", "may_exist"),
        [
            (
                "sbatch: error: Batch job submission failed: Socket timed out on "
                "send/recv operation",
                1,
                True,
            ),
            ("", -9, True),
            (
                "sbatch: error: Batch job submission failed: Invalid partition "
                "name specified",
                1,
                False,
            ),
        ],
        ids=["timed-out", "signal", "rejected"],
    )
    def test_local_sbatch_answer_sets_outcome_unknown(
        self, monkeypatch, stderr, returncode, may_exist
    ):
        """#292: the real local client judges sbatch's answer."""
        res = MagicMock()
        res.stdout, res.stderr, res.returncode = "", stderr, returncode
        monkeypatch.setattr(
            "srunx.slurm.clients.local.subprocess.run", MagicMock(return_value=res)
        )

        result = _call(_local_rt(), command="echo hi")

        assert result["success"] is False
        assert result["error_code"] == "submit_failed"
        assert result.get("outcome_unknown", False) is may_exist


def _ssh_rt():

    rt = _make_rt("ssh")
    rt.scheduler_key = "ssh:gold"
    rt.profile_name = "gold"
    rt.submission_context = SubmissionRenderContext()

    def _submit(job, **kw):
        job.job_id = "77"
        return job

    rt.job_ops.submit.side_effect = _submit
    return rt


@pytest.fixture(autouse=True)
def _ssh_profile(monkeypatch, tmp_path):
    from srunx.ssh.core.config import ConfigManager, ServerProfile

    key = tmp_path / "id_rsa"
    key.write_text("dummy")
    profile = ServerProfile(hostname="h", username="u", key_filename=str(key))
    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)


def _script(directory, body="echo hi\n", name="train.sbatch"):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text("#!/bin/bash\n" + body)
    return path


class TestSubmitJobScript:
    def test_local_script_with_args(self, fake_slurm, tmp_path):
        script = _script(tmp_path)
        result = _call(
            _local_rt(), script_path=str(script), script_args=["--lr", "0.1"]
        )
        job, kw = _submitted(fake_slurm)
        assert result["success"] is True, result
        assert isinstance(job, ShellJob)
        assert job.script_path == str(script)
        assert job.script_args == ["--lr", "0.1"]
        assert result["name"] == "train.sbatch"

    def test_typed_arguments_become_sbatch_tokens(self, fake_slurm, tmp_path):
        script = _script(tmp_path)
        _call(
            _local_rt(),
            script_path=str(script),
            partition="gpu",
            sbatch_args=["--array=1-3"],
        )
        _, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--partition=gpu", "--array=1-3"]

    def test_command_and_script_are_exclusive(self, fake_slurm, tmp_path):
        result = _call(_local_rt(), command="x", script_path=str(_script(tmp_path)))
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_script_args_need_a_script(self, fake_slurm):
        result = _call(_local_rt(), command="x", script_args=["a"])
        assert result["error_code"] == "usage_error"

    def test_a_source_is_required(self, fake_slurm):
        result = _call(_local_rt())
        assert result["error_code"] == "usage_error"

    def test_relative_script_without_project_is_rejected(self, fake_slurm):
        result = _call(_local_rt(), script_path="job.sh")
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_relative_script_resolves_against_project(self, fake_slurm, tmp_path):
        root = _project(tmp_path)
        _script(root, name="job.sh")
        result = _call(_local_rt(), script_path="job.sh", project=str(root))
        job, _ = _submitted(fake_slurm)
        assert result["success"] is True, result
        assert job.script_path == str(root.resolve() / "job.sh")


class _Ssh:
    """An SSH cluster with one mount, rsync faked, in-place sbatch faked."""

    def __init__(self, tmp_path, monkeypatch, add_clusters):
        from srunx.ssh.core.config import ConfigManager, MountConfig, ServerProfile
        from tests.conftest import append_user_config

        add_clusters("gold")
        append_user_config("[sync]\nowner_check = false")
        self.mount = tmp_path / "mnt"
        self.mount.mkdir()
        key = tmp_path / "id_rsa"
        key.write_text("dummy")
        profile = ServerProfile(
            hostname="h",
            username="u",
            key_filename=str(key),
            mounts=(MountConfig(name="ml", local=str(self.mount), remote="/r/proj"),),
        )
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)
        self.rsync: list[str] = []
        monkeypatch.setattr(
            "srunx.sync.service.sync_mount_by_name",
            lambda prof, name, **kw: self.rsync.append(name),
        )
        self.rt = _make_rt("ssh")
        self.rt.scheduler_key = "ssh:gold"
        self.rt.profile_name = "gold"
        self.rt.submission_context = SubmissionRenderContext()

        def _remote(path, *, callbacks_job, **kw):
            callbacks_job.job_id = "88"
            return callbacks_job

        self.rt.job_ops.submit_remote_sbatch.side_effect = _remote
        self.script = _script(self.mount)

    def call(self, **kw):
        return _call(self.rt, cluster="gold", script_path=str(self.script), **kw)


@pytest.fixture
def ssh(tmp_path, monkeypatch, add_clusters):
    return _Ssh(tmp_path, monkeypatch, add_clusters)


class TestSubmitJobSync:
    def test_unapproved_target_needs_approval_and_transfers_nothing(
        self, ssh, monkeypatch
    ):
        confirm = MagicMock(return_value=True)
        monkeypatch.setattr("typer.confirm", confirm)
        monkeypatch.setattr("sys.stdin.isatty", lambda: True)
        result = ssh.call()
        assert result["success"] is False
        assert result["error_code"] == "needs_approval"
        assert result["target"] == {
            "cluster": "gold",
            "local": str(ssh.mount),
            "remote": "/r/proj",
        }
        assert ssh.rsync == []
        confirm.assert_not_called()
        ssh.rt.job_ops.submit_remote_sbatch.assert_not_called()

    def test_approve_new_target_proceeds_and_records_it(self, ssh, monkeypatch):
        from srunx.sync import approval

        confirm = MagicMock(return_value=True)
        monkeypatch.setattr("typer.confirm", confirm)
        monkeypatch.setattr("sys.stdin.isatty", lambda: True)
        result = ssh.call(approve_new_target=True)
        assert result["success"] is True, result
        assert result["route"] == "in_place"
        assert result["synced_mount"] == "ml"
        assert result["job_id"] == "88"
        assert ssh.rsync == ["ml"]
        assert approval.is_approved("gold", "/r/proj")
        confirm.assert_not_called()

    def test_already_approved_target_syncs_without_the_flag(self, ssh):
        from srunx.sync import approval

        approval.approve("gold", "/r/proj")
        result = ssh.call()
        assert result["success"] is True, result
        assert ssh.rsync == ["ml"]

    def test_no_sync_needs_no_approval(self, ssh):
        result = ssh.call(sync=False)
        assert result["success"] is True, result
        assert result["synced_mount"] is None
        assert ssh.rsync == []
        ssh.rt.job_ops.submit_remote_sbatch.assert_called_once()

    def test_force_sync_is_accepted_once_approved(self, ssh):
        result = ssh.call(force_sync=True, approve_new_target=True)
        assert result["success"] is True, result
        assert ssh.rsync == ["ml"]

    def test_in_place_sbatch_failure_is_submit_failed(self, ssh):
        from srunx.sync import approval

        approval.approve("gold", "/r/proj")
        ssh.rt.job_ops.submit_remote_sbatch.side_effect = RuntimeError("no such part")
        result = ssh.call()
        assert result["success"] is False
        assert result["error_code"] == "submit_failed"
        assert "no such part" in result["error"]

    def test_unknown_outcome_is_flagged_on_both_routes(self, ssh, tmp_path):
        """``outcome_unknown`` survives the service wrapping the error."""
        from srunx.common.exceptions import SbatchIndeterminateError
        from srunx.sync import approval

        approval.approve("gold", "/r/proj")
        lost = SbatchIndeterminateError("sbatch outcome unknown: timed out")
        ssh.rt.job_ops.submit.side_effect = lost
        ssh.rt.job_ops.submit_remote_sbatch.side_effect = lost
        outside = _script(tmp_path / "elsewhere", name="o.sh")

        for result in (
            _call(ssh.rt, cluster="gold", script_path=str(outside)),  # temp upload
            ssh.call(),  # in place
        ):
            assert result["success"] is False
            assert result["error_code"] == "submit_failed"
            assert result["outcome_unknown"] is True
            assert "a job may exist" in result["error"]

    def test_temp_upload_rejection_is_submit_failed_only(self, ssh, tmp_path):
        from srunx.common.exceptions import SubmissionError

        ssh.rt.job_ops.submit.side_effect = SubmissionError("sbatch rejected it")
        outside = _script(tmp_path / "elsewhere", name="o.sh")

        result = _call(ssh.rt, cluster="gold", script_path=str(outside))

        assert result["error_code"] == "submit_failed"
        assert "outcome_unknown" not in result
        assert "sbatch rejected it" in result["error"]

    def test_script_outside_a_mount_needs_no_approval(self, ssh, tmp_path):
        outside = _script(tmp_path / "elsewhere", name="o.sh")
        ssh.rt.job_ops.submit.side_effect = lambda job, **kw: (
            setattr(job, "job_id", "9") or job
        )
        result = _call(ssh.rt, cluster="gold", script_path=str(outside))
        assert result["success"] is True, result
        assert result["route"] == "temp_upload"
        assert result["synced_mount"] is None
        assert ssh.rsync == []


class TestSubmitJobGitignoredScript:
    def test_gitignored_in_place_script_is_a_usage_error(
        self, ssh, git_config, monkeypatch
    ):
        """#266: the mount sync skips it, so the cluster would run a stale copy."""
        import subprocess

        subprocess.run(["git", "init", "-q", str(ssh.mount)], check=True)
        (ssh.mount / ".gitignore").write_text(ssh.script.name + "\n")

        result = ssh.call(approve_new_target=True)

        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert "git-ignored" in result["error"]
        assert ssh.rsync == []
        ssh.rt.job_ops.submit_remote_sbatch.assert_not_called()


class TestSubmitJobSnapshot:
    def test_snapshot_requires_project(self, ssh):
        result = ssh.call(snapshot=True)
        assert result["error_code"] == "usage_error"
        assert "project" in result["error"]
        ssh.rt.job_ops.submit_remote_sbatch.assert_not_called()

    def test_snapshot_rev_requires_project(self, ssh):
        result = ssh.call(snapshot_rev="HEAD~1")
        assert result["error_code"] == "usage_error"

    def test_snapshot_requires_ssh(self, fake_slurm, tmp_path):
        root = _project(tmp_path)
        script = _script(root)
        result = _call(
            _local_rt(), script_path=str(script), snapshot=True, project=str(root)
        )
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_snapshot_submission(self, ssh, tmp_path, monkeypatch):
        from contextlib import contextmanager as cm

        from srunx.snapshot import SnapshotPlan

        root = _project(tmp_path)
        script = _script(root, name="snap.sbatch")
        sha = "a" * 40
        seen = {}

        def fake_plan(*, script, rev, cwd):
            seen["cwd"] = cwd
            seen["rev"] = rev
            return SnapshotPlan(
                repo_top=root,
                repo_id="repo-123456789abc",
                sha=sha,
                script_rel="snap.sbatch",
                script_text=script.read_text(),
                cwd_rel=None,
                warnings=(),
            )

        monkeypatch.setattr("srunx.runtime.sbatch.plan.build_snapshot_plan", fake_plan)

        class FakeService:
            def __init__(self, **kw): ...

            @cm
            def leased_snapshot(self, p):
                handle = MagicMock()
                handle.prepared.status = "created"
                handle.prepared.path = "/snap"
                handle.prepared.script_path = "/snap/snap.sbatch"
                handle.prepared.submit_cwd = "/snap"
                handle.prepared.env_vars.return_value = {"SRUNX_CODE_DIR": "/snap"}
                handle.metadata.return_value = {"snapshot": {"sha": sha}}
                yield handle

        monkeypatch.setattr(
            "srunx.runtime.sbatch.snapshot.SnapshotService", FakeService
        )
        result = _call(
            ssh.rt,
            cluster="gold",
            script_path=str(script),
            snapshot_rev="HEAD",
            project=str(root),
        )
        assert result["success"] is True, result
        assert result["route"] == "snapshot"
        assert seen["cwd"] == root.resolve()
        assert seen["rev"] == "HEAD"
        assert ssh.rsync == []  # snapshots never sync

    def test_snapshot_with_sync_conflicts(self, ssh, tmp_path):
        root = _project(tmp_path)
        result = ssh.call(snapshot=True, sync=True, project=str(root))
        assert result["error_code"] == "usage_error"


def _approval_file_state():
    from srunx.common import paths

    path = paths.state_dir() / "approved-sync-targets.json"
    return path.read_bytes() if path.exists() else None


@pytest.fixture
def no_side_effects(monkeypatch):
    """Everything a real submission touches fails the test if reached."""
    boom = MagicMock(side_effect=AssertionError("side effect during dry run"))
    monkeypatch.setattr("srunx.mcp.tools.jobs.submit_sbatch", boom)
    monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", boom)
    monkeypatch.setattr("srunx.sync.service.acquire_sync_lock", boom)
    monkeypatch.setattr("srunx.sync.approval.ensure_approved", boom)
    monkeypatch.setattr("srunx.sync.approval.approve", boom)
    monkeypatch.setattr("srunx.runtime.sbatch.snapshot.SnapshotService", boom)
    return boom


class TestSubmitJobDryRun:
    def test_wrap_dry_run_reports_the_plan(self, fake_slurm, no_side_effects):
        result = _call(
            _local_rt(),
            command="echo $HOME",
            partition="gpu",
            gres="gpu:1",
            sbatch_args=["--qos=q"],
            env_vars={"TOKEN": "sekret-value"},
            dry_run=True,
        )
        assert result["success"] is True, result
        assert result["dry_run"] is True
        assert result["sbatch_args"] == ["--gres=gpu:1", "--qos=q"]
        assert any(
            r["key"] == "partition" and r["value"] == "gpu" for r in result["resolved"]
        )
        assert "bash" in result["script"]
        assert result["would_sync"] is False
        assert result["warnings"] == []
        assert "job_id" not in result
        assert fake_slurm.instances == []
        assert "sekret-value" not in repr(result)
        assert result["resolved_env_var_names"] == ["TOKEN"]

    def test_script_dry_run_lists_directives(
        self, fake_slurm, tmp_path, no_side_effects
    ):
        script = _script(tmp_path, "#SBATCH --partition=cpu\necho\n")
        result = _call(_local_rt(), script_path=str(script), dry_run=True)
        assert result["directives"] == {"--partition": "cpu"}
        assert result["script"] == "#SBATCH --partition=cpu"
        assert fake_slurm.instances == []

    def test_usage_errors_still_apply(self, no_side_effects):
        result = _call(
            _local_rt(), command="x", sbatch_args=["--parsable"], dry_run=True
        )
        assert result["error_code"] == "usage_error"

    def test_ssh_in_place_dry_run_transfers_and_records_nothing(
        self, ssh, no_side_effects
    ):
        before = _approval_file_state()
        result = ssh.call(dry_run=True)
        assert result["success"] is True, result
        assert result["would_sync"] is True
        assert result["sync_target"] == {
            "cluster": "gold",
            "local": str(ssh.mount),
            "remote": "/r/proj",
            "approved": False,
        }
        assert _approval_file_state() == before
        ssh.rt.job_ops.submit_remote_sbatch.assert_not_called()

    def test_no_sync_dry_run_does_not_sync(self, ssh, no_side_effects):
        result = ssh.call(dry_run=True, sync=False)
        assert result["would_sync"] is False

    def test_snapshot_dry_run_creates_nothing(
        self, ssh, tmp_path, monkeypatch, no_side_effects
    ):
        from srunx.snapshot import SnapshotPlan

        root = _project(tmp_path)
        script = _script(root, name="snap.sbatch")
        monkeypatch.setattr(
            "srunx.runtime.sbatch.plan.build_snapshot_plan",
            lambda *, script, rev, cwd: SnapshotPlan(
                repo_top=root,
                repo_id="repo-123456789abc",
                sha="b" * 40,
                script_rel="snap.sbatch",
                script_text=script.read_text(),
                cwd_rel=None,
                warnings=(),
            ),
        )
        before = _approval_file_state()
        result = _call(
            ssh.rt,
            cluster="gold",
            script_path=str(script),
            snapshot=True,
            project=str(root),
            dry_run=True,
        )
        assert result["success"] is True, result
        assert result["snapshot"]["commit"] == "b" * 40
        assert result["would_sync"] is False
        assert _approval_file_state() == before


def _seed_endpoint(name="primary", disabled=False):
    from srunx.observability.storage.connection import initialized_connection
    from srunx.observability.storage.repositories.endpoints import EndpointRepository

    with initialized_connection() as conn:
        repo = EndpointRepository(conn)
        endpoint_id = repo.create(
            kind="slack_webhook",
            name=name,
            config={"webhook_url": "https://hooks.slack.com/services/A/B/C"},
        )
        if disabled:
            repo.disable(endpoint_id)


def _watch_count():
    from srunx.observability.storage.connection import initialized_connection

    with initialized_connection() as conn:
        return conn.execute("SELECT COUNT(*) FROM subscriptions").fetchone()[0]


class TestSubmitJobNotification:
    def test_endpoint_attaches_a_watch(self, fake_slurm):
        _seed_endpoint()
        result = _call(_local_rt(), command="x", endpoint="primary", preset="terminal")
        assert result["success"] is True, result
        assert result["notification"]["attached"] is True
        assert _watch_count() == 1

    def test_no_endpoint_attaches_nothing(self, fake_slurm):
        _seed_endpoint()
        result = _call(_local_rt(), command="x")
        assert "notification" not in result
        assert _watch_count() == 0

    def test_default_endpoint_config_is_not_consulted(self, fake_slurm):
        from tests.conftest import append_user_config

        _seed_endpoint()
        append_user_config('[notifications]\ndefault_endpoint_name = "primary"\n')
        result = _call(_local_rt(), command="x")
        assert "notification" not in result
        assert _watch_count() == 0

    @pytest.mark.parametrize(
        "kwargs,setup,code",
        [
            ({"endpoint": "missing"}, None, "endpoint_not_found"),
            (
                {"endpoint": "primary"},
                lambda: _seed_endpoint(disabled=True),
                "endpoint_disabled",
            ),
            (
                {"endpoint": "primary", "preset": "bogus"},
                _seed_endpoint,
                "invalid_preset",
            ),
            (
                {"endpoint": "primary", "preset": "digest"},
                _seed_endpoint,
                "unsupported_preset",
            ),
        ],
    )
    def test_bad_endpoint_or_preset_fails_before_anything_is_submitted(
        self, fake_slurm, kwargs, setup, code
    ):
        if setup:
            setup()
        result = _call(_local_rt(), command="x", **kwargs)
        assert result["success"] is False, result
        assert result["error_code"] == code
        assert not any(inst.calls for inst in fake_slurm.instances)
        assert _watch_count() == 0

    def test_default_preset_comes_from_the_configuration(self, fake_slurm):
        from tests.conftest import append_user_config

        _seed_endpoint()
        append_user_config('[notifications]\ndefault_preset = "all"\n')
        result = _call(_local_rt(), command="x", endpoint="primary")
        assert result["success"] is True, result
        assert result["notification"]["preset"] == "all"

    def test_dry_run_attaches_nothing(self, fake_slurm):
        _seed_endpoint()
        result = _call(_local_rt(), command="x", endpoint="primary", dry_run=True)
        assert result["success"] is True, result
        assert _watch_count() == 0
        assert "notification" not in result


class TestListJobs:
    """Test list_jobs tool."""

    def test_list_local(self):
        rt = _make_rt("local")
        job1 = MagicMock()
        job1.name = "job1"
        job1.job_id = "1"
        job1._status.value = "RUNNING"
        job1.command = "echo"
        job1.partition = None
        job1.user = None
        job1.elapsed_time = None
        job1.nodes = None
        job1.nodelist = None
        job1.cpus = None
        job1.gpus = None
        del job1.script_path
        rt.job_ops.queue.return_value = [job1]

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs()
        assert result["success"] is True
        assert result["count"] == 1
        assert result["jobs"][0]["name"] == "job1"

    def test_list_ssh(self):
        rt = _make_rt("ssh")
        job1 = MagicMock()
        job1.name = "train"
        job1.job_id = "12345"
        job1._status.value = "RUNNING"
        job1.command = "echo"
        job1.partition = "gpu"
        job1.user = "user1"
        job1.elapsed_time = "0:05:00"
        job1.nodes = 1
        job1.nodelist = "node001"
        job1.cpus = None
        job1.gpus = 1
        del job1.script_path
        rt.job_ops.queue.return_value = [job1]

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs(cluster="prod")
        assert result["success"] is True
        assert result["count"] == 1
        assert result["jobs"][0]["job_id"] == "12345"
        assert result["jobs"][0]["status"] == "RUNNING"

    def test_list_catches_exception(self):
        rt = _make_rt("local")
        rt.job_ops.queue.side_effect = RuntimeError("no slurm")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs()
        assert result["success"] is False


class TestGetJobStatus:
    """Test get_job_status tool."""

    def test_invalid_job_id(self):
        result = get_job_status(job_id="abc")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_local_calls_status(self):
        """Local get_job_status calls job_ops.status with int job_id."""
        rt = _make_rt("local")
        rt.job_ops.status.side_effect = ValueError("test")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345")
        rt.job_ops.status.assert_called_once_with("12345")
        assert result["success"] is False

    def test_ssh_success(self):
        rt = _make_rt("ssh")
        job = MagicMock()
        job.name = "j"
        job.job_id = "12345"
        job._status.value = "COMPLETED"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        rt.job_ops.status.return_value = job

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345", cluster="prod")
        assert result["success"] is True
        assert result["status"] == "COMPLETED"
        rt.job_ops.status.assert_called_once_with("12345")

    def test_injection_attempt(self):
        result = get_job_status(job_id="123; rm -rf /")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]


class TestCancelJob:
    """Test cancel_job tool."""

    def test_invalid_job_id(self):
        result = cancel_job(job_id="not_a_number")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_local_cancel(self):
        rt = _make_rt("local")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345")
        assert result["success"] is True
        assert result["message"] == "Job cancelled"
        rt.job_ops.cancel.assert_called_once_with("12345")

    def test_ssh_cancel(self):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345", cluster="prod")
        assert result["success"] is True
        assert result["message"] == "Job cancelled"
        rt.job_ops.cancel.assert_called_once_with("12345")

    def test_cancel_fails(self):
        rt = _make_rt("ssh")
        rt.job_ops.cancel.side_effect = RuntimeError("permission denied")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345", cluster="prod")
        assert result["success"] is False
        assert "permission denied" in result["error"]

    def test_connection_failure_is_unavailable(self):
        """Nothing confirmed the cancel: never a success, and a retry is safe."""
        from srunx.common.exceptions import TransportConnectionError

        rt = _make_rt("ssh")
        rt.job_ops.cancel.side_effect = TransportConnectionError("connect timed out")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert "connect timed out" in result["detail"]

    @pytest.mark.parametrize("bad", ["0", "007", "4294967294", "5_[3-1]", "5_[1-5%2]"])
    def test_ids_scancel_cannot_take_are_usage_errors(self, bad):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id=bad, cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        rt.job_ops.cancel.assert_not_called()

    def test_local_cancel_unknown_job_is_not_found(self):
        from srunx.common.exceptions import JobNotFoundError

        rt = _make_rt("local")
        rt.job_ops.cancel.side_effect = JobNotFoundError("Job 99999 not found")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="99999", cluster="local")
        assert result["error_code"] == "not_found"


def _scancel_answer(reason: str | None) -> str:
    """``scancel -v`` stderr for job 5, with a kill error when *reason* is set."""
    stderr = "scancel: Terminating job 5\n"
    if reason is not None:
        stderr += f"scancel: error: Kill job error on job id 5: {reason}\n"
    return stderr


def _ssh_ops(stdout: str, stderr: str):
    """A real SSH client whose remote SLURM shell gives one fixed answer."""
    import threading
    from types import SimpleNamespace

    from srunx.slurm.clients.ssh import SlurmSSHClient

    adapter = object.__new__(SlurmSSHClient)
    adapter._io_lock = threading.RLock()
    adapter._profile_name = "prod"
    adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
    adapter._client = SimpleNamespace(  # type: ignore[assignment]
        slurm=SimpleNamespace(
            slurm_path=None,
            execute_slurm_command=lambda *_a, **_k: (stdout, stderr, 0),
        )
    )
    return adapter


_VERDICTS = [
    ("Invalid job id specified", 0, "not_found"),
    ("Job/step already completing or completed", 0, "already_terminal"),
    ("Access/permission denied", 210, "submit_failed"),
]


class TestCancelJobScancelVerdicts:
    """#283: ``cancel_job`` reports what ``scancel -v`` said about the id.

    Plain ``scancel`` exits 0 for an unknown or finished id, so these ran
    through the real clients would all have been "Job cancelled".
    """

    @pytest.mark.parametrize(("reason", "returncode", "code"), _VERDICTS)
    def test_local(self, reason, returncode, code):
        import subprocess

        from srunx.slurm.clients.local import LocalClient

        rt = _make_rt("local")
        rt.job_ops = LocalClient()
        answer = subprocess.CompletedProcess(
            ["scancel"], returncode, "", _scancel_answer(reason)
        )
        with (
            patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)),
            patch("srunx.slurm.clients.local.subprocess.run", return_value=answer),
        ):
            result = cancel_job(job_id="5", cluster="local")
        assert result["success"] is False
        assert result["error_code"] == code

    @pytest.mark.parametrize(("reason", "exit_code", "code"), _VERDICTS)
    def test_ssh(self, reason, exit_code, code):
        rt = _make_rt("ssh")
        rt.job_ops = _ssh_ops(
            f"srunx-scancel-exit={exit_code}\n", _scancel_answer(reason)
        )
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == code

    def test_unfinished_scancel_is_unavailable(self):
        # The remote shell died before printing the completion marker.
        rt = _make_rt("ssh")
        rt.job_ops = _ssh_ops("", _scancel_answer(None))
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"

    def test_read_only_scancel_variable_is_unavailable(self):
        """#300: the remote shell stopped before scancel; nothing confirmed."""
        rt = _make_rt("ssh")
        rt.job_ops = _ssh_ops("", "srunx-unset-failed=SCANCEL_STATE\n")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert "scancel did not run: SCANCEL_STATE is read-only" in result["error"]

    def test_several_slurm_clusters_is_a_refusal(self):
        """The remote shell stopped before scancel: SLURM_CLUSTERS lists several."""
        rt = _make_rt("ssh")
        rt.job_ops = _ssh_ops("srunx-scancel-refused=SLURM_CLUSTERS\n", "")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "submit_failed"
        assert "SLURM_CLUSTERS" in result["error"]

    def test_confirmed_cancel_succeeds(self):
        rt = _make_rt("ssh")
        rt.job_ops = _ssh_ops("srunx-scancel-exit=0\n", _scancel_answer(None))
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="5", cluster="prod")
        assert result["success"] is True
        assert result["job_id"] == "5"


def _real_runner_with(fake):
    """Runner answering ``fake(argv)`` when it returns a result, else really running argv."""
    import subprocess

    def run(argv):
        answered = fake(argv)
        if answered is not None:
            return answered
        p = subprocess.Popen(
            list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        out, err = p.communicate()
        return out, err, p.returncode

    return run


def _patch_logs(rt, runner):
    from contextlib import ExitStack

    stack = ExitStack()
    stack.enter_context(
        patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt))
    )
    stack.enter_context(
        patch("srunx.mcp.tools.jobs.slurm_runner_for", lambda _rt, **_kw: runner)
    )
    return stack


def _scontrol(out_path, err_path, workdir="/w", extra=""):
    text = (
        f"JobId=55 JobName=train{extra}\n   UserId=alice(1000) GroupId=g(1)\n"
        f"   WorkDir={workdir}\n   StdErr={err_path}\n   StdOut={out_path}\n"
    )

    def fake(argv):
        if argv[0] == "scontrol":
            return text, "", 0
        return None

    return fake


class TestGetJobLogsBounded:
    def test_invalid_job_id(self):
        result = get_job_logs(job_id="bad_id")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_lookup_runner_drops_inherited_query_variables(self, tmp_path):
        """A login profile's ``SQUEUE_*`` / ``SACCT_*`` could hide the job's
        record from the scheduler lookups (#296); ``find`` is left alone."""
        from srunx.common.slurm_env import QUERY_ENV_PREFIXES

        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("hi\n")
        err.write_text("")
        runner = _real_runner_with(_scontrol(out, err))
        requested: list[dict] = []

        def runner_for(_rt, **kw):
            requested.append(kw)
            return runner

        with (
            patch(
                "srunx.mcp.tools.jobs.mcp_transport", _fake_transport(_make_rt("ssh"))
            ),
            patch("srunx.mcp.tools.jobs.slurm_runner_for", runner_for),
        ):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is True
        assert requested == [
            {"unset_env_prefixes": QUERY_ENV_PREFIXES},
            {"long_running": True},
        ]

    def test_both_streams_with_paths_and_source(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("hello\nworld\n")
        err.write_text("boom\n")
        rt = _make_rt("ssh")
        with _patch_logs(rt, _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is True
        assert r["job_id"] == "55"
        assert r["source"] == "scontrol"
        assert r["stdout"]["path"] == str(out)
        assert r["stdout"]["content"] == "hello\nworld\n"
        assert r["stdout"]["empty"] is False
        assert r["stderr"]["content"] == "boom\n"

    def test_single_stream(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("a\n")
        err.write_text("b\n")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod", stream="stderr")
        assert "stdout" not in r
        assert r["stderr"]["content"] == "b\n"

    def test_tail_lines_default_and_override(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("".join(f"l{i}\n" for i in range(300)))
        err.write_text("")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod", stream="stdout")
            r2 = get_job_logs(
                job_id="55", cluster="prod", stream="stdout", tail_lines=2
            )
        assert r["stdout"]["content"].count("\n") == 200
        assert r["stdout"]["truncated"] is True
        assert r2["stdout"]["content"] == "l298\nl299\n"

    def test_max_bytes_and_offset_continue(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("0123456789")
        err.write_text("")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(
                job_id="55",
                cluster="prod",
                stream="stdout",
                tail_lines=None,
                max_bytes=4,
            )
            assert (r["stdout"]["content"], r["stdout"]["next_offset"]) == ("0123", 4)
            assert r["stdout"]["truncated"] is True
            r = get_job_logs(
                job_id="55",
                cluster="prod",
                stream="stdout",
                offset=r["stdout"]["next_offset"],
                max_bytes=100,
            )
        assert (r["stdout"]["content"], r["stdout"]["truncated"]) == ("456789", False)

    def test_offset_past_a_rewritten_log_reads_from_the_start(self, tmp_path):
        """A requeued job rewrote its log: say so instead of returning nothing."""
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("again\n")
        err.write_text("")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod", stream="stdout", offset=500)
            assert r["stdout"]["content"] == "again\n"
            assert (r["stdout"]["next_offset"], r["stdout"]["restarted"]) == (6, True)
            r = get_job_logs(job_id="55", cluster="prod", stream="stdout", offset=6)
        assert "restarted" not in r["stdout"]

    def test_stderr_offset_independent(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("abcdef")
        err.write_text("uvwxyz")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod", offset=1, stderr_offset=3)
        assert r["stdout"]["content"] == "bcdef"
        assert r["stderr"]["content"] == "xyz"

    def test_follow_reads_a_stream_still_at_zero_forward(self, tmp_path):
        """While stdout is followed (offset above 0), stderr at offset 0 is read
        from its start, not as a new tail read: a tail would skip the stderr
        lines beyond ``tail_lines`` written since the last call. As in the
        shared reader, ``tail_lines`` applies only when both offsets are 0."""
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("abcdef")
        lines = "".join(f"e{i}\n" for i in range(300))
        err.write_text(lines)
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod", offset=3)
            first = get_job_logs(job_id="55", cluster="prod")
            only_err = get_job_logs(job_id="55", cluster="prod", stream="stderr")
            # The offset of a stream not asked for plays no part.
            only_err_out_at_3 = get_job_logs(
                job_id="55", cluster="prod", stream="stderr", offset=3
            )
        assert r["stdout"]["content"] == "def"
        assert r["stderr"]["content"] == lines
        assert r["stderr"]["next_offset"] == len(lines)
        # Both offsets 0 (a first call, or one stream asked for): a tail read.
        tail = "".join(f"e{i}\n" for i in range(100, 300))
        assert first["stderr"]["content"] == tail
        assert only_err["stderr"]["content"] == tail
        assert only_err_out_at_3["stderr"]["content"] == tail

    def test_empty_file_flagged(self, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("")
        err.write_text("x")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, err))):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is True
        assert r["stdout"]["empty"] is True
        assert r["stderr"]["empty"] is False

    def test_same_file_for_both_streams_read_once(self, tmp_path):
        out = tmp_path / "o.out"
        out.write_text("merged\n")
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(out, out))):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["stdout"]["content"] == "merged\n"
        assert r["stderr"]["content"] == ""
        assert r["stderr"]["same_as_stdout"] is True

    @pytest.mark.parametrize(
        "kwargs, param",
        [
            ({"stream": "both2"}, "stream"),
            ({"tail_lines": 0}, "tail_lines"),
            ({"max_bytes": 0}, "max_bytes"),
            ({"max_bytes": 10**9}, "max_bytes"),
            ({"offset": -1}, "offset"),
            ({"stderr_offset": -1}, "stderr_offset"),
        ],
    )
    def test_bad_arguments_are_usage_errors(self, kwargs, param):
        r = get_job_logs(job_id="55", cluster="prod", **kwargs)
        assert r["success"] is False
        assert r["error_code"] == "usage_error"
        assert r["param"] == param


class TestGetJobLogsNotFound:
    def test_not_found_lists_tried(self):
        with _patch_logs(_make_rt("ssh"), lambda argv: ("", "", 1)):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is False
        assert r["error_code"] == "log_not_found"
        joined = " ".join(r["tried"])
        for source in ("scontrol", "squeue", "sacct", "workdir", "pattern"):
            assert source in joined

    def test_unreadable_reports_path(self, tmp_path):
        missing = tmp_path / "gone.out"
        with _patch_logs(
            _make_rt("ssh"), _real_runner_with(_scontrol(missing, tmp_path / "e"))
        ):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is False
        assert r["error_code"] == "log_unreadable"
        assert r["path"] == str(missing)

    def test_requested_stream_without_path_is_not_found(self):
        def fake(argv):
            if argv[0] == "scontrol":
                return "JobId=55 JobName=t\n   StdOut=/w/o.out\n", "", 0
            return None

        with _patch_logs(_make_rt("ssh"), _real_runner_with(fake)):
            r = get_job_logs(job_id="55", cluster="prod", stream="stderr")
        assert r["error_code"] == "log_not_found"

    def test_ssh_pattern_stage_searches_home_and_slurm_log_dir(
        self, tmp_path, monkeypatch
    ):
        """Before #272 an SSH cluster had no fallback directories at all."""
        home = tmp_path / "home"
        (home / "proj" / "logs").mkdir(parents=True)
        log = home / "proj" / "logs" / "slurm-55.out"
        log.write_text("found in home\n")
        monkeypatch.setenv("SLURM_LOG_DIR", str(tmp_path / "slurm-logs"))
        finds: list[list[str]] = []

        from srunx.slurm.logs import _FIND_SCRIPT, _HOME_SCRIPT

        def fake(argv):
            if argv[0] in {"scontrol", "squeue", "sacct"}:
                return "", "", 1
            if argv[:3] == ["sh", "-c", _HOME_SCRIPT]:
                return f"srunx-home-{argv[4]}={home}\n", "", 0
            if argv[:3] == ["sh", "-c", _FIND_SCRIPT]:
                finds.append(list(argv[5:8]))
            return None

        with _patch_logs(_make_rt("ssh"), _real_runner_with(fake)):
            r = get_job_logs(job_id="55", cluster="prod", stream="stdout")
        assert r["success"] is True, r
        assert r["source"] == "pattern"
        assert r["stdout"]["path"] == str(log)
        assert finds == [
            [str(tmp_path / "slurm-logs"), "-maxdepth", "1"],
            [str(home), "-maxdepth", "3"],
        ]

    def test_ssh_not_found_names_the_searched_dirs(self, monkeypatch):
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)

        from srunx.slurm.logs import _HOME_SCRIPT

        def fake(argv):
            if argv[:3] == ["sh", "-c", _HOME_SCRIPT]:
                return f"srunx-home-{argv[4]}=/home/alice\n", "", 0
            return "", "", 1

        with _patch_logs(_make_rt("ssh"), fake):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["error_code"] == "log_not_found"
        assert r["tried"][-1] == "pattern: no match in /home/alice"

    def test_ssh_searches_get_the_long_command_timeout(self, monkeypatch):
        """``find ... -exec ls -t {} +`` prints nothing until it ends, so a home
        search longer than the command timeout must not end the connection
        (``unavailable``); CLI and Web give it ``long_command_timeout`` too."""
        import shlex

        from srunx.slurm.logs import _FIND_SCRIPT, _HOME_SCRIPT

        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        rt = _make_rt("ssh")
        rt.job_ops.long_command_timeout = 600.0
        calls: list[tuple[str, float | None]] = []

        def run_slurm_command(cmd, *, timeout=None, unset_env_prefixes=()):
            argv = shlex.split(cmd)
            if argv[:3] == ["sh", "-c", _HOME_SCRIPT]:
                calls.append(("home", timeout))
                return f"srunx-home-{argv[4]}=/home/alice\n", "", 0
            if argv[:3] == ["sh", "-c", _FIND_SCRIPT]:
                calls.append(("find", timeout))
            else:
                calls.append((argv[0], timeout))
            return "", "", 1

        rt.job_ops.run_slurm_command = run_slurm_command
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["error_code"] == "log_not_found", r
        assert ("find", 600.0) in calls
        assert all((t == 600.0) == (k == "find") for k, t in calls), calls

    def test_unreachable_cluster_is_unavailable_not_not_found(self):
        from srunx.common.exceptions import SSHConnectError

        calls: list[list[str]] = []

        def down(argv):
            calls.append(list(argv))
            raise SSHConnectError("SSH connection failed: refused")

        with _patch_logs(_make_rt("ssh"), down):
            r = get_job_logs(job_id="55", cluster="prod")
        assert r["success"] is False
        assert r["error_code"] == "unavailable", r
        assert len(calls) == 1

    def test_error_mapping_for_log_errors(self):
        from srunx.mcp.helpers import error_from_exception
        from srunx.slurm.logs import LogNotFoundError, LogUnreadableError

        nf = error_from_exception(LogNotFoundError("5", ["a", "b"]))
        assert nf["error_code"] == "log_not_found"
        assert nf["tried"] == ["a", "b"]
        un = error_from_exception(LogUnreadableError("/p", "denied"))
        assert un["error_code"] == "log_unreadable"
        assert un["path"] == "/p"


class TestGetJobLogsLocal:
    def test_local_cluster_resolves_through_local_runner(self, tmp_path, monkeypatch):
        """Real local runner, no mocked transport: pattern search under SLURM_LOG_DIR."""
        log = tmp_path / "train_77.log"
        log.write_text("local line\n")
        monkeypatch.setenv("SLURM_LOG_DIR", str(tmp_path))
        r = get_job_logs(job_id="77", cluster="local")
        assert r["success"] is True, r
        assert r["source"] == "pattern"
        assert r["stdout"]["path"] == str(log)
        assert r["stdout"]["content"] == "local line\n"

    def test_local_symlink_not_followed(self, tmp_path):
        secret = tmp_path / "secret"
        secret.write_text("secret")
        link = tmp_path / "job.out"
        link.symlink_to(secret)
        rt = _make_rt("local")
        with _patch_logs(rt, _real_runner_with(_scontrol(link, link))):
            r = get_job_logs(job_id="78", stream="stdout", cluster="local")
        assert r["success"] is False
        assert r["error_code"] == "log_unreadable"
        assert "symlink" in r["error"]

    def test_ssh_symlink_is_followed(self, tmp_path):
        secret = tmp_path / "secret"
        secret.write_text("data")
        link = tmp_path / "job.out"
        link.symlink_to(secret)
        with _patch_logs(_make_rt("ssh"), _real_runner_with(_scontrol(link, link))):
            r = get_job_logs(job_id="78", stream="stdout", cluster="prod")
        assert r["stdout"]["content"] == "data"

    def test_ssh_searched_path_replaced_by_a_symlink_is_unreadable(self, tmp_path):
        """A file the search found is checked again when it is read (#272)."""
        from srunx.slurm.logs import LogLocation

        secret = tmp_path / "secret"
        secret.write_text("data")
        link = tmp_path / "x_78.log"
        link.symlink_to(secret)
        found = LogLocation(str(link), None, "pattern", None)
        with (
            _patch_logs(_make_rt("ssh"), _real_runner_with(lambda argv: None)),
            patch("srunx.mcp.tools.jobs.resolve_log_paths", lambda *a, **k: found),
        ):
            r = get_job_logs(job_id="78", stream="stdout", cluster="prod")
        assert r["success"] is False
        assert r["error_code"] == "log_unreadable"
        assert "owned by you" in r["error"]

    def test_only_stdout_found_reports_missing_stderr_path(self, tmp_path, monkeypatch):
        (tmp_path / "train_79.log").write_text("x\n")
        monkeypatch.setenv("SLURM_LOG_DIR", str(tmp_path))
        r = get_job_logs(job_id="79", cluster="local")
        assert r["success"] is True
        assert r["stderr"]["path"] is None


class TestGetJobLogsArray:
    def test_array_task_with_a_and_a_pattern(self, tmp_path):
        log = tmp_path / "slurm-123_4.out"
        log.write_text("task four\n")

        def fake(argv):
            if argv[0] == "scontrol":
                assert argv[-1] == "123_4"
                return (
                    "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=arr\n"
                    f"   WorkDir={tmp_path}\n"
                    f"   StdErr={tmp_path}/slurm-%A_%a.out\n"
                    f"   StdOut={tmp_path}/slurm-%A_%a.out\n",
                    "",
                    0,
                )
            return None

        with _patch_logs(_make_rt("ssh"), _real_runner_with(fake)):
            r = get_job_logs(job_id="123_4", cluster="prod", stream="stdout")
        assert r["success"] is True
        assert r["job_id"] == "123_4"
        assert r["stdout"]["path"] == str(log)
        assert r["stdout"]["content"] == "task four\n"


class TestArrayJobIds:
    """Array task IDs (e.g. '12345_7') are passed through verbatim as strings
    (REQ-F4): the ops receive ``"12345_7"``, never a mangled ``123457``."""

    @staticmethod
    def _job() -> MagicMock:
        job = MagicMock()
        job.name = "j"
        job.job_id = "12345_7"
        job._status.value = "RUNNING"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        return job

    def test_status_passes_array_id_as_string(self):
        rt = _make_rt("ssh")
        rt.job_ops.status.return_value = self._job()
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345_7", cluster="prod")
        assert result["success"] is True
        rt.job_ops.status.assert_called_once_with("12345_7")

    def test_cancel_passes_array_id_as_string(self):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345_7", cluster="prod")
        assert result["success"] is True
        assert result["job_id"] == "12345_7"
        rt.job_ops.cancel.assert_called_once_with("12345_7")

    @pytest.mark.parametrize("bad", ["123+0", "12a", "1__2"])
    def test_malformed_and_hetjob_ids_rejected_without_calling_ops(self, bad):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            assert get_job_status(job_id=bad, cluster="prod")["success"] is False
            assert cancel_job(job_id=bad, cluster="prod")["success"] is False
        rt.job_ops.status.assert_not_called()
        rt.job_ops.cancel.assert_not_called()

    def test_status_accepts_plain_numeric_id(self):
        rt = _make_rt("local")
        job = MagicMock()
        job.name = "j"
        job.job_id = "100"
        job._status.value = "RUNNING"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        rt.job_ops.status.return_value = job
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="100")
        assert result["success"] is True
        rt.job_ops.status.assert_called_once_with("100")


class TestExplicitCluster:
    """MCP tools never fall back to ``default_cluster`` / $SRUNX_CLUSTER."""

    def test_list_jobs_without_cluster_fails(self, monkeypatch):
        monkeypatch.setenv("SRUNX_CLUSTER", "local")
        result = list_jobs()
        assert result["success"] is False
        assert "cluster" in result["error"].lower()

    def test_submit_without_cluster_fails(self):
        result = submit_job(command="echo hi")
        assert result["success"] is False

    def test_unknown_cluster_fails(self):
        result = cancel_job(job_id="1", cluster="nope")
        assert result["success"] is False


class TestSubmitDefaultsFromConfig:
    def test_omitted_resources_come_from_project_defaults(self, tmp_path):
        from srunx.common.config import clear_settings_cache

        root = tmp_path / "proj"
        (root / ".srunx").mkdir(parents=True)
        (root / ".srunx" / "config.toml").write_text(
            'name = "proj"\n\n'
            "[defaults.resources]\n"
            "nodes = 3\n\n"
            "[clusters.local.defaults.resources]\n"
            'partition = "gpu"\n'
        )
        clear_settings_cache()
        captured = {}

        def fake_submit(job, **kwargs):
            captured["job"] = job
            job.job_id = 1
            return job

        with patch(
            "srunx.slurm.local.Slurm.submit", side_effect=fake_submit, autospec=False
        ):
            result = submit_job(
                command="echo hi",
                cluster="local",
                project=str(root),
                gpus_per_node=2,
            )
        assert result["success"] is True, result
        job = captured["job"]
        assert job.resources.nodes == 3
        assert job.resources.partition == "gpu"
        assert job.resources.gpus_per_node == 2


class TestGetJobStatusFields:
    """get_job_status carries exit code, reason and times (REQ-E1, AC-E1)."""

    @staticmethod
    def _job(name="train"):
        job = MagicMock()
        job.name = name
        job.job_id = "77"
        job._status.value = "FAILED"
        del job.script_path
        del job.command
        for attr in ("partition", "user", "nodes", "cpus", "gpus"):
            setattr(job, attr, None)
        job.partition = "gpu"
        job.user = "alice"
        job.nodelist = "n1"
        job.elapsed_time = None
        return job

    def test_fields_from_snapshot(self):
        from datetime import datetime

        from srunx.slurm.protocols import JobSnapshot

        rt = _make_rt("ssh")
        rt.job_ops.status.return_value = self._job()
        rt.job_ops.queue_by_ids.return_value = {
            "77": JobSnapshot(
                status="FAILED",
                name="train",
                exit_code="3:0",
                reason="NonZeroExitCode",
                started_at=datetime(2026, 1, 2, 3, 0, 0),
                completed_at=datetime(2026, 1, 2, 4, 0, 0),
                duration_secs=3600,
            )
        }
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="77", cluster="prod")
        assert result["success"] is True
        assert result["name"] == "train"
        assert result["exit_code"] == "3:0"
        assert result["reason"] == "NonZeroExitCode"
        assert result["started_at"] == "2026-01-02T03:00:00"
        assert result["completed_at"] == "2026-01-02T04:00:00"
        assert result["elapsed"] == "01:00:00"
        assert result["partition"] == "gpu"

    def test_unknown_fields_are_null_not_missing(self):
        rt = _make_rt("ssh")
        rt.job_ops.status.return_value = self._job()
        rt.job_ops.queue_by_ids.side_effect = RuntimeError("down")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="77", cluster="prod")
        assert result["success"] is True
        for key in ("exit_code", "reason", "started_at", "completed_at", "elapsed"):
            assert key in result and result[key] is None

    def test_not_found_is_structured(self):
        from srunx.common.exceptions import JobNotFoundError

        rt = _make_rt("ssh")
        rt.job_ops.status.side_effect = JobNotFoundError("gone")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="77", cluster="prod")
        assert result["error_code"] == "not_found"


class TestListJobsFilters:
    """list_jobs filters shared with ``srunx squeue`` (REQ-G2)."""

    @staticmethod
    def _job(job_id, name, partition="gpu"):
        j = MagicMock()
        j.name = name
        j.job_id = job_id
        j._status.value = "RUNNING"
        j.partition = partition
        j.nodelist = None
        j.requested_nodelist = None
        for attr in ("user", "elapsed_time", "nodes", "cpus", "gpus"):
            setattr(j, attr, None)
        del j.script_path
        del j.command
        return j

    def _run(self, rt, **kw):
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            return list_jobs(cluster="c", **kw)

    def test_user_and_me_forwarded(self):
        rt = _make_rt("ssh")
        rt.job_ops.queue.return_value = []
        self._run(rt, user="alice")
        rt.job_ops.queue.assert_called_with(user="alice", me=False)
        self._run(rt, me=True)
        rt.job_ops.queue.assert_called_with(user=None, me=True)

    def test_user_with_me_is_usage_error(self):
        rt = _make_rt("ssh")
        result = self._run(rt, user="alice", me=True)
        assert result["error_code"] == "usage_error"
        rt.job_ops.queue.assert_not_called()

    def test_job_ids_filter_keeps_array_ids(self):
        rt = _make_rt("ssh")
        rt.job_ops.queue.return_value = [
            self._job("1", "a"),
            self._job("123_4", "b"),
        ]
        result = self._run(rt, job_ids=["123_4"])
        assert [j["job_id"] for j in result["jobs"]] == ["123_4"]
        assert result["count"] == 1

    def test_bad_job_id_is_usage_error(self):
        rt = _make_rt("ssh")
        result = self._run(rt, job_ids=["12a"])
        assert result["error_code"] == "usage_error"

    def test_include_exclude(self):
        rt = _make_rt("ssh")
        rt.job_ops.queue.return_value = [
            self._job("1", "train"),
            self._job("2", "eval"),
            self._job("3", "train-debug"),
        ]
        result = self._run(rt, include=["train"], exclude=["debug"])
        assert [j["job_id"] for j in result["jobs"]] == ["1"]

    def test_invalid_regex_is_usage_error(self):
        rt = _make_rt("ssh")
        rt.job_ops.queue.return_value = []
        result = self._run(rt, include=["("])
        assert result["success"] is False
        assert result["error_code"] == "usage_error"


class TestWaitForJob:
    """wait_for_job: bounded, async, array ids pass through (REQ-G5)."""

    @staticmethod
    def _open(statuses, closed=None):
        from srunx.slurm.protocols import JobSnapshot

        it = iter(statuses)
        last = {"v": statuses[-1]}

        def query_by_ids(ids, **_kw):
            try:
                last["v"] = next(it)
            except StopIteration:
                pass
            return {ids[0]: JobSnapshot(status=last["v"])}

        rt = _make_rt("ssh")
        rt.job_ops.queue_by_ids.side_effect = query_by_ids

        def open_(cluster):
            return rt, (lambda: closed.append(cluster) if closed is not None else None)

        return rt, open_

    @staticmethod
    def _call(**kw):
        import anyio

        from srunx.mcp.tools.jobs import wait_for_job

        async def main():
            return await wait_for_job(**kw)

        return anyio.run(main)

    def test_returns_at_terminal_state_and_closes_transport(self):
        closed: list = []
        rt, open_ = self._open(["COMPLETED"], closed)
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(job_id="123_4", cluster="prod", timeout_seconds=5)
        assert result["success"] is True
        assert (result["job_id"], result["status"]) == ("123_4", "COMPLETED")
        assert result["terminal"] is True and result["timed_out"] is False
        rt.job_ops.queue_by_ids.assert_called_with(["123_4"], strict=True)
        assert closed == ["prod"]

    def test_timeout_returns_last_state(self):
        rt, open_ = self._open(["RUNNING"])
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(job_id="9", cluster="prod", timeout_seconds=0)
        assert result["success"] is True
        assert result["timed_out"] is True and result["terminal"] is False
        assert result["status"] == "RUNNING"

    def test_polls_until_terminal(self):
        rt, open_ = self._open(["PENDING", "COMPLETED"])
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(
                job_id="9", cluster="prod", timeout_seconds=30, interval_seconds=1
            )
        assert result["status"] == "COMPLETED"
        assert rt.job_ops.queue_by_ids.call_count == 2

    def test_unqueryable_scheduler_is_unavailable_not_a_timeout(self):
        from srunx.common.exceptions import SchedulerUnavailableError

        closed: list = []
        rt, open_ = self._open(["RUNNING"], closed)
        rt.job_ops.queue_by_ids.side_effect = SchedulerUnavailableError(
            "squeue is not available", detail="no squeue"
        )
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(job_id="9", cluster="prod", timeout_seconds=30)
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert result["detail"] == "no squeue"
        assert closed == ["prod"]

    def test_later_scheduler_failures_are_tolerated(self):
        from srunx.common.exceptions import SchedulerUnavailableError
        from srunx.slurm.protocols import JobSnapshot

        rt, open_ = self._open(["RUNNING"])
        answers = iter(
            [JobSnapshot(status="RUNNING"), None, JobSnapshot(status="COMPLETED")]
        )

        def query(ids, **_kw):
            nxt = next(answers)
            if nxt is None:
                raise SchedulerUnavailableError("blip", detail="blip")
            return {ids[0]: nxt}

        rt.job_ops.queue_by_ids.side_effect = query
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(
                job_id="9", cluster="prod", timeout_seconds=30, interval_seconds=1
            )
        assert result["success"] is True and result["status"] == "COMPLETED"

    @pytest.mark.parametrize(
        "kw",
        [
            {"timeout_seconds": 1801},
            {"timeout_seconds": -1},
            {"interval_seconds": 0},
            {"job_id": "12a"},
        ],
    )
    def test_bad_arguments_are_usage_errors_and_open_nothing(self, kw):
        opened: list = []

        def open_(cluster):
            opened.append(cluster)
            raise AssertionError("must not open")

        args = {"job_id": "9", "cluster": "prod", "timeout_seconds": 1}
        args.update(kw)
        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(**args)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert opened == []

    def test_missing_cluster_is_usage_error(self):
        result = self._call(job_id="9", cluster=None, timeout_seconds=1)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_transport_failure_is_reported(self):
        from srunx.common.exceptions import TransportError

        def open_(cluster):
            raise TransportError("ssh down")

        with patch("srunx.mcp.tools.jobs.open_mcp_transport", open_):
            result = self._call(job_id="9", cluster="prod", timeout_seconds=1)
        assert result["error_code"] == "submit_failed"


class TestSubmitJobHeldMount:
    """A background run holding the script's mount → ``mount_busy`` at once."""

    @staticmethod
    def _claim(owner):
        from srunx.runtime.workflow.background import REGISTRY

        return REGISTRY.claim_mount("gold", "ml", owner=owner)

    def test_busy_mount_fails_fast_without_touching_the_lock(self, ssh, monkeypatch):
        from srunx.runtime.workflow.background import MountOwner

        flock = MagicMock(side_effect=AssertionError("flock must not be tried"))
        monkeypatch.setattr("srunx.sync.service.acquire_sync_lock", flock)
        release = self._claim(MountOwner(tool="run_workflow", kind="sweep", run_id=12))
        try:
            result = ssh.call(sync=False)
        finally:
            release()
        assert result["success"] is False
        assert result["error_code"] == "mount_busy"
        assert result["held_by"] == {
            "tool": "run_workflow",
            "kind": "sweep",
            "run_id": 12,
        }
        flock.assert_not_called()
        ssh.rt.job_ops.submit_remote_sbatch.assert_not_called()
        assert ssh.rsync == []

    def test_other_mounts_and_temp_uploads_are_not_affected(self, ssh, tmp_path):
        from srunx.runtime.workflow.background import REGISTRY, MountOwner

        release = REGISTRY.claim_mount(
            "gold", "other", owner=MountOwner(tool="run_workflow")
        )
        try:
            in_place = ssh.call(sync=False)
        finally:
            release()
        assert in_place["success"] is True, in_place

        release = self._claim(MountOwner(tool="run_workflow"))
        try:
            outside = _script(tmp_path / "elsewhere", name="o.sh")
            ssh.rt.job_ops.submit.side_effect = lambda job, **kw: (
                setattr(job, "job_id", "9") or job
            )
            result = _call(ssh.rt, cluster="gold", script_path=str(outside))
        finally:
            release()
        assert result["success"] is True, result
        assert result["route"] == "temp_upload"

    def test_dry_run_is_not_blocked(self, ssh):
        from srunx.runtime.workflow.background import MountOwner

        release = self._claim(MountOwner(tool="run_workflow"))
        try:
            result = ssh.call(sync=False, dry_run=True)
        finally:
            release()
        assert result["success"] is True, result
        assert result["dry_run"] is True
