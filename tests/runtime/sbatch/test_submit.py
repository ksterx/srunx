"""Tests for ``srunx.runtime.sbatch.submit``."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from srunx.common.exceptions import TransportError
from srunx.domain import JobStatus, ShellJob
from srunx.runtime.rendering import SubmissionRenderContext
from srunx.runtime.sbatch.errors import SbatchSubmissionError
from srunx.runtime.sbatch.plan import load_sbatch_config, plan_sbatch
from srunx.runtime.sbatch.request import SbatchEvent, SbatchPlan, SbatchRequest
from srunx.runtime.sbatch.submit import submit_sbatch
from srunx.snapshot import SnapshotError
from srunx.ssh.core.config import ConfigManager, MountConfig, ServerProfile
from srunx.sync.approval import SyncNotApprovedError
from srunx.sync.lock import SyncLockTimeoutError, acquire_sync_lock
from srunx.sync.service import SyncAbortedError
from tests.conftest import append_user_config

CLUSTER = "gold"


@pytest.fixture(autouse=True)
def _env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    add_clusters: Callable[..., None],
) -> None:
    add_clusters(CLUSTER)
    append_user_config("[sync]\nowner_check = false")
    monkeypatch.setattr("srunx.sync.approval.is_approved", lambda *_a: True)
    mount = tmp_path / "proj"
    mount.mkdir()
    key = tmp_path / "id_rsa"
    key.write_text("dummy")
    profile = ServerProfile(
        hostname="h",
        username="u",
        key_filename=str(key),
        mounts=(MountConfig(name="ml", local=str(mount), remote="/r/proj"),),
    )
    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)


def _script(
    directory: Path, body: str = "echo hi\n", name: str = "train.sbatch"
) -> Path:
    path = directory / name
    path.write_text("#!/bin/bash\n" + body)
    return path


def _plan(tmp_path: Path, cluster: str = CLUSTER, **request: Any) -> SbatchPlan:
    return plan_sbatch(
        SbatchRequest(**request),
        config=load_sbatch_config(cluster),
        cluster_name=cluster,
        cwd=tmp_path,
    )


def _db_row(job: Any, scheduler_key: str, metadata: Any = None) -> None:
    """Record the ``jobs`` row the way the real clients do on submission."""
    from srunx.observability.storage.cli_helpers import record_submission_from_job

    if scheduler_key == "local":
        record_submission_from_job(job, metadata=metadata)
    else:
        record_submission_from_job(
            job,
            transport_type="ssh",
            profile_name=scheduler_key.removeprefix("ssh:"),
            scheduler_key=scheduler_key,
            metadata=metadata,
        )


def _is_array(job_id: str, scheduler_key: str) -> bool:
    from srunx.observability.storage.cli_helpers import recorded_array_ids

    return job_id in recorded_array_ids([job_id], scheduler_key=scheduler_key)


def _rt(transport: str = "ssh") -> MagicMock:
    rt = MagicMock(name="rt")
    rt.transport_type = transport
    rt.scheduler_key = f"ssh:{CLUSTER}" if transport == "ssh" else "local"
    rt.profile_name = CLUSTER if transport == "ssh" else None
    rt.submission_context = SubmissionRenderContext(
        mount_name=None, mounts=(), default_work_dir=None
    )

    def _submit(job: Any, **_kw: Any) -> Any:
        job.job_id = "99"
        _db_row(job, rt.scheduler_key)
        return job

    def _remote(remote_path: str, *, callbacks_job: Any, **_kw: Any) -> Any:
        callbacks_job.job_id = "42_7"  # array task ids are strings
        callbacks_job.status = JobStatus.PENDING
        _db_row(callbacks_job, rt.scheduler_key, _kw.get("metadata"))
        return callbacks_job

    rt.job_ops.submit.side_effect = _submit
    rt.job_ops.submit_remote_sbatch.side_effect = _remote
    return rt


def _snapshot_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bound: list[str]
) -> SbatchPlan:
    """A snapshot plan (built by hand, no git repo) and a fake snapshot
    service that records the job id each lease is bound to in *bound*."""
    from dataclasses import replace

    from srunx.snapshot import SnapshotPlan

    script = _script(tmp_path, "#SBATCH --array=1-3\necho\n", "snap.sbatch")
    sha = "a" * 40
    snapshot_plan = SnapshotPlan(
        repo_top=tmp_path,
        repo_id="repo-123456789abc",
        sha=sha,
        script_rel="snap.sbatch",
        script_text=script.read_text(),
        cwd_rel=None,
        warnings=(),
    )
    plan = replace(
        _plan(tmp_path, script=script),
        snapshot_plan=snapshot_plan,
        mode="snapshot",
        route="snapshot",
        submission=None,
        sync_required=False,
    )

    class FakeService:
        def __init__(self, **_kw: Any) -> None: ...

        @contextmanager
        def leased_snapshot(self, p: Any) -> Iterator[Any]:
            handle = MagicMock()
            handle.prepared.status = "created"
            handle.prepared.path = "/snap"
            handle.prepared.script_path = "/snap/snap.sbatch"
            handle.prepared.submit_cwd = "/snap"
            handle.prepared.env_vars.return_value = {"SRUNX_CODE_DIR": "/snap"}
            handle.metadata.return_value = {"snapshot": {"sha": sha}}
            handle.bind.side_effect = bound.append
            yield handle

    monkeypatch.setattr("srunx.runtime.sbatch.snapshot.SnapshotService", FakeService)
    return plan


@pytest.fixture
def rsync(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    calls: list[tuple[Any, ...]] = []

    def _record(
        prof: Any,
        name: str,
        *,
        delete: bool = False,
        verbose: bool = False,
        record_manifest: bool = True,
    ) -> None:
        calls.append((name, delete, verbose))

    monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", _record)
    return calls


class TestSubmitRoutes:
    def test_local(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: dict[str, Any] = {}

        class FakeSlurm:
            def __init__(self, callbacks: Any = None) -> None:
                seen["callbacks"] = callbacks

            def submit(self, job: Any, **kw: Any) -> Any:
                seen["kw"] = kw
                job.job_id = "5"
                return job

        monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
        plan = _plan(
            tmp_path,
            "local",
            wrap="echo hi",
            template="base",
            sbatch_args=("--qos=q",),
        )
        cb: Any = MagicMock(name="callback")
        result = submit_sbatch(
            plan,
            _rt("local"),
            callbacks=[cb],
            verbose=True,
        )
        assert result.route == "local"
        assert (result.job_id, result.name) == ("5", "job")
        assert result.synced_mount is None
        assert seen["callbacks"] == [cb]
        assert seen["kw"] == {
            "template_path": "base",
            "verbose": True,
            "extra_sbatch_args": ["--qos=q"],
        }

    def test_local_without_tokens_passes_none(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: dict[str, Any] = {}

        class FakeSlurm:
            def __init__(self, callbacks: Any = None) -> None: ...

            def submit(self, job: Any, **kw: Any) -> Any:
                seen.update(kw)
                job.job_id = "5"
                return job

        monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
        submit_sbatch(_plan(tmp_path, "local", wrap="x"), _rt("local"))
        assert seen["extra_sbatch_args"] is None
        assert seen["template_path"] is None

    def test_local_with_unknown_outcome_exits_1_and_says_why(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#292: the local route reports a job that may exist like the SSH
        routes, keeping the original error as the cause for MCP."""
        from srunx.common.exceptions import SbatchIndeterminateError

        cause = SbatchIndeterminateError("sbatch was killed by signal 9")

        class FakeSlurm:
            def __init__(self, callbacks: Any = None) -> None: ...

            def submit(self, job: Any, **kw: Any) -> Any:
                raise cause

        monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, "local", wrap="x"), _rt("local"))
        assert exc_info.value.exit_code == 1
        assert exc_info.value.__cause__ is cause
        assert "a job may exist; check `srunx squeue` before submitting again" in str(
            exc_info.value
        )

    def test_temp_upload_for_wrap(self, tmp_path: Path) -> None:
        rt = _rt()
        plan = _plan(tmp_path, wrap="x", name="w", sbatch_args=("--qos=q",))
        result = submit_sbatch(plan, rt)
        assert result.route == "temp_upload"
        assert (result.job_id, result.name) == ("99", "w")
        rt.job_ops.submit_remote_sbatch.assert_not_called()
        (call,) = rt.job_ops.submit.call_args_list
        assert call.kwargs["inject_job_name"] is True
        assert call.kwargs["extra_sbatch_args"] == ["--qos=q"]
        assert call.kwargs["submission_context"] is rt.submission_context

    def test_temp_upload_for_script_outside_a_mount(self, tmp_path: Path) -> None:
        rt = _rt()
        script = _script(tmp_path, "#SBATCH --job-name=mine\necho\n", "outside.sh")
        result = submit_sbatch(_plan(tmp_path, script=script), rt)
        assert result.route == "temp_upload"
        (call,) = rt.job_ops.submit.call_args_list
        assert call.kwargs["inject_job_name"] is False  # the directive names it
        assert call.kwargs["extra_sbatch_args"] is None

    def test_template_forces_temp_upload_under_a_mount(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj")
        result = submit_sbatch(_plan(tmp_path, script=script, template="base"), rt)
        assert result.route == "temp_upload"
        assert rsync == []

    def test_in_place_syncs_then_submits_remotely(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj", "#SBATCH --job-name=train\necho\n")
        plan = _plan(tmp_path, script=script, sbatch_args=("--qos=q",))
        events: list[SbatchEvent] = []
        result = submit_sbatch(plan, rt, verbose=True, on_event=events.append)

        assert rsync == [("ml", False, True)]
        assert result.route == "in_place"
        assert result.job_id == "42_7"
        assert result.synced_mount == "ml"
        assert events == [SbatchEvent("sync", "Synced mount ml", "ml")]
        rt.job_ops.submit.assert_not_called()
        (call,) = rt.job_ops.submit_remote_sbatch.call_args_list
        assert call.args[0] == "/r/proj/train.sbatch"
        assert call.kwargs["submit_cwd"] == "/r/proj"
        assert call.kwargs["job_name"] is None
        assert call.kwargs["extra_sbatch_args"] == ["--qos=q"]
        assert "metadata" not in call.kwargs
        assert isinstance(result.job, ShellJob)
        assert result.job.script_path == "/r/proj/train.sbatch"

    def test_in_place_without_sync(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj")
        events: list[SbatchEvent] = []
        result = submit_sbatch(
            _plan(tmp_path, script=script, sync=False), rt, on_event=events.append
        )
        assert rsync == []
        assert events == []
        assert result.route == "in_place"
        assert result.synced_mount is None
        assert len(rt.job_ops.submit_remote_sbatch.call_args_list) == 1
        assert result.warnings and "Running without syncing 'ml'" in result.warnings[0]

    def test_typed_name_is_injected_in_place(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj", "#SBATCH --job-name=train\necho\n")
        submit_sbatch(_plan(tmp_path, script=script, name="typed"), rt)
        assert rt.job_ops.submit_remote_sbatch.call_args.kwargs["job_name"] == "typed"

    def test_lock_is_held_across_sync_and_sbatch(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        held: dict[str, bool] = {}

        def _probe(remote_path: str, *, callbacks_job: Any, **_kw: Any) -> Any:
            try:
                with acquire_sync_lock(CLUSTER, "ml", timeout=0.2):
                    held["during"] = False
            except SyncLockTimeoutError:
                held["during"] = True
            callbacks_job.job_id = "1"
            return callbacks_job

        rt.job_ops.submit_remote_sbatch.side_effect = _probe
        submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        assert held == {"during": True}
        with acquire_sync_lock(CLUSTER, "ml", timeout=0.2):
            pass  # released afterwards

    def test_lock_is_released_when_sbatch_fails(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        rt.job_ops.submit_remote_sbatch.side_effect = RuntimeError("boom")
        with pytest.raises(SbatchSubmissionError):
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        with acquire_sync_lock(CLUSTER, "ml", timeout=0.2):
            pass

    def test_array_is_recorded_in_place(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj", "#SBATCH --array=1-3\necho\n")
        result = submit_sbatch(_plan(tmp_path, script=script), rt)
        assert result.route == "in_place"
        assert _is_array("42_7", f"ssh:{CLUSTER}")

    def test_non_array_is_not_recorded_as_array(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        script = _script(tmp_path / "proj")
        submit_sbatch(_plan(tmp_path, script=script), rt)
        assert not _is_array("42_7", f"ssh:{CLUSTER}")

    def test_array_is_recorded_local(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class FakeSlurm:
            def __init__(self, callbacks: Any = None) -> None: ...

            def submit(self, job: Any, **kw: Any) -> Any:
                job.job_id = "5"
                _db_row(job, "local")
                return job

        monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
        plan = _plan(tmp_path, "local", wrap="x", sbatch_args=("--array=1-3",))
        assert plan.is_array
        submit_sbatch(plan, _rt("local"))
        assert _is_array("5", "local")

    def test_array_is_recorded_temp_upload(self, tmp_path: Path) -> None:
        rt = _rt()
        plan = _plan(tmp_path, wrap="x", sbatch_args=("-a1-3",))
        result = submit_sbatch(plan, rt)
        assert result.route == "temp_upload"
        assert _is_array("99", f"ssh:{CLUSTER}")

    def test_array_from_template_directive_is_recorded(self, tmp_path: Path) -> None:
        rt = _rt()
        script = _script(tmp_path, "#SBATCH --array=1-3\necho\n", "outside.sh")
        result = submit_sbatch(_plan(tmp_path, script=script), rt)
        assert result.route == "temp_upload"
        assert _is_array("99", f"ssh:{CLUSTER}")

    def test_snapshot_route(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rt = _rt()
        bound: list[str] = []
        plan = _snapshot_plan(tmp_path, monkeypatch, bound)
        sha = "a" * 40
        events: list[SbatchEvent] = []
        result = submit_sbatch(plan, rt, on_event=events.append)

        assert result.route == "snapshot"
        assert result.job_id == "42_7"
        assert bound == ["42_7"]
        assert [e.kind for e in events] == ["snapshot"]
        rt.job_ops.submit.assert_not_called()
        kwargs = rt.job_ops.submit_remote_sbatch.call_args.kwargs
        assert kwargs["metadata"] == {"snapshot": {"sha": sha}}
        assert _is_array("42_7", f"ssh:{CLUSTER}")
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository

        with initialized_connection() as conn:
            row = JobRepository(conn).get("42_7", scheduler_key=f"ssh:{CLUSTER}")
        assert row is not None
        assert row.metadata == {"snapshot": {"sha": sha}, "array": True}
        assert kwargs["submit_cwd"] == "/snap"


class TestSubmitErrors:
    def test_rsync_failure_is_exit_2_and_never_submits(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _boom(*_a: Any, **_k: Any) -> None:
            raise RuntimeError("rsync exited 23")

        monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", _boom)
        rt = _rt()
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        assert exc_info.value.exit_code == 2
        assert str(exc_info.value) == "rsync failed: rsync exited 23"
        rt.job_ops.submit_remote_sbatch.assert_not_called()

    def test_sbatch_failure_is_exit_2_with_its_own_message(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        rt.job_ops.submit_remote_sbatch.side_effect = RuntimeError("it exploded")
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        assert exc_info.value.exit_code == 2
        assert str(exc_info.value) == "sbatch failed: it exploded"

    def test_temp_upload_with_unknown_outcome_exits_1_and_says_why(
        self, tmp_path: Path
    ) -> None:
        """sbatch was sent and a job may exist: no traceback, a usable hint,
        and the original error kept as the cause (MCP reads it from there)."""
        from srunx.common.exceptions import SbatchIndeterminateError

        cause = SbatchIndeterminateError("sbatch outcome unknown: timed out")
        rt = _rt()
        rt.job_ops.submit.side_effect = cause
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, wrap="x"), rt)
        assert exc_info.value.exit_code == 1
        assert exc_info.value.__cause__ is cause
        assert "timed out" in str(exc_info.value)
        assert "a job may exist; check `srunx squeue` before submitting again" in str(
            exc_info.value
        )

    def test_temp_upload_rejection_exits_1(self, tmp_path: Path) -> None:
        from srunx.common.exceptions import SubmissionError

        cause = SubmissionError("sbatch rejected submission for job 'w'")
        rt = _rt()
        rt.job_ops.submit.side_effect = cause
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, wrap="x"), rt)
        assert exc_info.value.exit_code == 1
        assert exc_info.value.__cause__ is cause
        assert str(exc_info.value) == (
            "sbatch failed: sbatch rejected submission for job 'w'"
        )

    def test_in_place_with_unknown_outcome_says_a_job_may_exist(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        from srunx.common.exceptions import SbatchIndeterminateError

        cause = SbatchIndeterminateError("sbatch exited 137")
        rt = _rt()
        rt.job_ops.submit_remote_sbatch.side_effect = cause
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        assert exc_info.value.__cause__ is cause
        assert "a job may exist" in str(exc_info.value)
        # exit 1 like the other routes, not the in-place route's usual 2
        # (a parameter error): nothing about the request was wrong.
        assert exc_info.value.exit_code == 1

    def test_snapshot_with_unknown_outcome_says_a_job_may_exist(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.common.exceptions import SbatchIndeterminateError

        cause = SbatchIndeterminateError("sbatch was killed by signal 9")
        rt = _rt()
        rt.job_ops.submit_remote_sbatch.side_effect = cause
        bound: list[str] = []
        plan = _snapshot_plan(tmp_path, monkeypatch, bound)
        with pytest.raises(SbatchSubmissionError) as exc_info:
            submit_sbatch(plan, rt)
        assert exc_info.value.__cause__ is cause
        assert exc_info.value.exit_code == 1
        assert "a job may exist; check `srunx squeue` before submitting again" in str(
            exc_info.value
        )
        assert bound == []

    def test_sync_aborted_keeps_its_message_and_exits_2(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _abort(*_a: Any, **_k: Any) -> None:
            raise SyncAbortedError("owner mismatch")

        monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", _abort)
        with pytest.raises(SbatchSubmissionError, match="^owner mismatch$") as exc_info:
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), _rt())
        assert exc_info.value.exit_code == 2

    def test_lock_timeout_exits_2(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        import srunx.common.config as cfg
        from srunx.common import paths

        path = paths.user_config_path()
        path.write_text(
            path.read_text().replace(
                "owner_check = false", "owner_check = false\nlock_timeout_seconds = 1"
            )
        )
        cfg.clear_settings_cache()
        plan = _plan(tmp_path, script=_script(tmp_path / "proj"))
        with acquire_sync_lock(CLUSTER, "ml", timeout=1):
            with pytest.raises(
                SbatchSubmissionError, match="Could not acquire sync lock"
            ) as e:
                submit_sbatch(plan, _rt())
        assert e.value.exit_code == 2
        assert rsync == []

    def test_unapproved_target_propagates_unchanged(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        error = SyncNotApprovedError(
            "First sync to gold:/r/proj needs approval.",
            cluster="gold",
            local="/l",
            remote="/r/proj",
        )

        @contextmanager
        def _session(**_kw: Any) -> Iterator[Any]:
            raise error
            yield

        monkeypatch.setattr("srunx.runtime.sbatch.submit.mount_sync_session", _session)
        rt = _rt()
        with pytest.raises(SyncNotApprovedError) as exc_info:
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)
        assert exc_info.value is error
        rt.job_ops.submit_remote_sbatch.assert_not_called()

    def test_transport_without_in_place_support(
        self, tmp_path: Path, rsync: list[tuple[Any, ...]]
    ) -> None:
        rt = _rt()
        rt.job_ops = MagicMock(spec=["submit"])
        with pytest.raises(TransportError, match="in-place"):
            submit_sbatch(_plan(tmp_path, script=_script(tmp_path / "proj")), rt)

    def test_snapshot_failure_exits_1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from dataclasses import replace

        from srunx.snapshot import SnapshotPlan

        script = _script(tmp_path, name="s.sbatch")
        plan = replace(
            _plan(tmp_path, script=script),
            snapshot_plan=SnapshotPlan(
                repo_top=tmp_path,
                repo_id="r-1",
                sha="b" * 40,
                script_rel="s.sbatch",
                script_text="",
                cwd_rel=None,
                warnings=(),
            ),
            route="snapshot",
            submission=None,
            sync_required=False,
        )

        class FailingService:
            def __init__(self, **_kw: Any) -> None: ...

            @contextmanager
            def leased_snapshot(self, p: Any) -> Iterator[Any]:
                raise SnapshotError("remote exploded")
                yield

        monkeypatch.setattr(
            "srunx.runtime.sbatch.snapshot.SnapshotService", FailingService
        )
        with pytest.raises(SbatchSubmissionError, match="remote exploded") as exc_info:
            submit_sbatch(plan, _rt())
        assert exc_info.value.exit_code == 1
