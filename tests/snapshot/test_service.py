"""Tests for srunx.snapshot.service using a recording fake store."""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest
from loguru import logger

from srunx.common.exceptions import SbatchIndeterminateError, SbatchRejectedError
from srunx.snapshot.errors import SnapshotRemoteError, SnapshotValidationError
from srunx.snapshot.job_states import SlurmExecute
from srunx.snapshot.lease import Lease
from srunx.snapshot.local_git import SnapshotPlan
from srunx.snapshot.remote import (
    CommitResult,
    LocatedSnapshot,
    ProbeResult,
    SnapshotTarget,
)
from srunx.snapshot.service import PreparedSnapshot, SnapshotService
from srunx.ssh.core.config import MountConfig, ServerProfile

SHA = "a" * 40
REPO_DIR = "/r/snap/proj-0123456789ab"
TREE = f"{REPO_DIR}/trees/{SHA}"


class FakeStore:
    def __init__(self, *, has_commit: bool = False) -> None:
        self.calls: list[str] = []
        self.has_commit = has_commit
        self.commit_lease: Lease | None = None
        self.bind_result: bool | Exception = True
        self.delete_error: Exception | None = None
        self.bound_lease: Lease | None = None
        self.push_error: Exception | None = None
        self.commit_error: Exception | None = None
        self.locate_error: Exception | None = None
        self.located_target: SnapshotTarget | None = None
        self.written: list[Lease] = []

    def probe(self, *, repo_id: str, sha: str) -> ProbeResult:
        self.calls.append("probe")
        return ProbeResult(
            root="/r/snap",
            repo_dir=REPO_DIR,
            git="/usr/bin/git",
            git_version="2.40.0",
            has_commit=self.has_commit,
        )

    def push(self, *, repo_top: Path, probe: ProbeResult, sha: str) -> None:
        self.calls.append("push")
        if self.push_error:
            raise self.push_error

    def commit(
        self, *, probe: ProbeResult, sha: str, lease: Lease | None
    ) -> CommitResult:
        self.calls.append("commit")
        if self.commit_error:
            raise self.commit_error
        self.commit_lease = lease
        lease_path = f"{REPO_DIR}/leases/{lease.lease_id}.json" if lease else None
        return CommitResult(path=TREE, status="created", lease_path=lease_path)

    def bind(self, *, repo_dir: str, lease: Lease) -> bool:
        self.calls.append("bind")
        self.bound_lease = lease
        if isinstance(self.bind_result, Exception):
            raise self.bind_result
        return self.bind_result

    def delete_lease(self, *, repo_dir: str, lease_id: str) -> None:
        self.calls.append("delete_lease")
        if self.delete_error:
            raise self.delete_error

    def locate(self, target: SnapshotTarget) -> LocatedSnapshot:
        self.calls.append("locate")
        self.located_target = target
        if self.locate_error:
            raise self.locate_error
        return LocatedSnapshot(
            root="/r/snap", repo_dir=REPO_DIR, git="/usr/bin/git", path=TREE
        )

    def write_leases(
        self, *, located: LocatedSnapshot, sha: str, leases: Sequence[Lease]
    ) -> tuple[str, ...]:
        self.calls.append("write_leases")
        self.written = list(leases)
        return tuple(f"{REPO_DIR}/leases/{x.lease_id}.json" for x in leases)


def make_plan(
    *, script_rel: str | None = "jobs/train.sbatch", cwd_rel: str | None = None
) -> SnapshotPlan:
    return SnapshotPlan(
        repo_top=Path("/local/top"),
        repo_id="proj-0123456789ab",
        sha=SHA,
        script_rel=script_rel,
        script_text="#!/bin/bash\n",
        cwd_rel=cwd_rel,
        warnings=(),
    )


def make_service(
    store: FakeStore,
    *,
    slurm_execute: SlurmExecute | None = None,
    snapshot_root: str | None = None,
    mounts: list[MountConfig] | None = None,
) -> SnapshotService:
    profile = ServerProfile(
        hostname="h",
        username="u",
        key_filename="/k",
        snapshot_root=snapshot_root,
        mounts=mounts or [],
    )
    return SnapshotService(
        profile_name="prof",
        profile=profile,
        store=store,
        slurm_execute=slurm_execute,
    )


@pytest.fixture
def logs() -> Iterator[list[tuple[str, str]]]:
    records: list[tuple[str, str]] = []
    hid = logger.add(
        lambda m: records.append((m.record["level"].name, m.record["message"])),
        level="DEBUG",
    )
    yield records
    logger.remove(hid)


def messages(logs: list[tuple[str, str]], level: str) -> list[str]:
    return [m for lv, m in logs if lv == level]


class TestCreate:
    def test_create_passes_no_lease_and_pushes_when_missing(self) -> None:
        store = FakeStore()
        prepared = make_service(store).create(make_plan())
        assert store.calls == ["probe", "push", "commit"]
        assert store.commit_lease is None
        assert prepared.path == TREE and prepared.status == "created"
        assert prepared.root == "/r/snap" and prepared.repo_dir == REPO_DIR

    def test_push_skipped_when_remote_has_commit(self) -> None:
        store = FakeStore(has_commit=True)
        make_service(store).create(make_plan())
        assert store.calls == ["probe", "commit"]

    def test_literal_conflict_raises_before_any_store_call(self) -> None:
        store = FakeStore()
        svc = make_service(
            store,
            snapshot_root="/data/work/snap",
            mounts=[MountConfig(name="m", local="/l", remote="/data/work")],
        )
        with pytest.raises(SnapshotValidationError, match="inside the mount"):
            svc.create(make_plan())
        with pytest.raises(SnapshotValidationError):
            with svc.leased_snapshot(make_plan()):
                pass  # pragma: no cover
        assert store.calls == []


class TestPrepared:
    def test_paths_and_env(self) -> None:
        prep = PreparedSnapshot(
            plan=make_plan(cwd_rel="jobs"),
            root="/r",
            repo_dir=REPO_DIR,
            path=TREE,
            status="reused",
        )
        assert prep.script_path == f"{TREE}/jobs/train.sbatch"
        assert prep.submit_cwd == f"{TREE}/jobs"
        assert prep.env_vars() == {"SRUNX_CODE_DIR": TREE, "SRUNX_SNAPSHOT_SHA": SHA}

    def test_top_cwd_and_no_script(self) -> None:
        prep = PreparedSnapshot(
            plan=make_plan(script_rel=None, cwd_rel=None),
            root="/r",
            repo_dir=REPO_DIR,
            path=TREE,
            status="reused",
        )
        assert prep.script_path is None
        assert prep.submit_cwd == TREE


class TestLeasedSnapshot:
    def test_order_probe_push_commit_with_provisional_lease_then_bind(self) -> None:
        store = FakeStore()
        with make_service(store).leased_snapshot(make_plan()) as handle:
            assert store.calls == ["probe", "push", "commit"]
            assert store.commit_lease is not None
            assert store.commit_lease.state == "provisional"
            assert store.commit_lease.snapshot_path == TREE
            assert handle.lease_path == (
                f"{REPO_DIR}/leases/{store.commit_lease.lease_id}.json"
            )
            handle.bind("4242")
        assert store.calls == ["probe", "push", "commit", "bind"]
        assert store.bound_lease is not None
        assert store.bound_lease.state == "bound" and store.bound_lease.job_id == 4242
        assert store.bound_lease.lease_id == store.commit_lease.lease_id
        assert "delete_lease" not in store.calls

    def test_metadata(self) -> None:
        store = FakeStore()
        with make_service(store).leased_snapshot(make_plan()) as handle:
            meta = handle.metadata()
            handle.bind("1")
        assert meta == {
            "snapshot": {
                "repo_id": "proj-0123456789ab",
                "sha": SHA,
                "path": TREE,
                "lease_id": handle.lease.lease_id,
            }
        }

    def test_rejected_deletes_lease_and_reraises(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        with pytest.raises(SbatchRejectedError):
            with make_service(store).leased_snapshot(make_plan()):
                raise SbatchRejectedError("bad partition")
        assert store.calls[-1] == "delete_lease"
        assert not messages(logs, "WARNING")

    def test_rejected_with_failed_delete_warns_and_still_raises_rejection(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        store.delete_error = SnapshotRemoteError("lock timeout")
        with pytest.raises(SbatchRejectedError):
            with make_service(store).leased_snapshot(make_plan()):
                raise SbatchRejectedError("bad partition")
        warned = messages(logs, "WARNING")
        assert len(warned) == 1 and "/leases/" in warned[0]

    @pytest.mark.parametrize(
        "exc",
        [
            SbatchIndeterminateError("connection lost"),
            RuntimeError("boom"),
            KeyboardInterrupt(),
        ],
        ids=["indeterminate", "generic", "keyboard-interrupt"],
    )
    def test_other_exceptions_keep_lease_and_warn_with_path(
        self, exc: BaseException, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        with pytest.raises(type(exc)):
            with make_service(store).leased_snapshot(make_plan()) as handle:
                raise exc
        assert "delete_lease" not in store.calls
        warned = messages(logs, "WARNING")
        assert len(warned) == 1 and handle.lease_path in warned[0]

    def test_exit_without_bind_keeps_lease_and_warns(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        with make_service(store).leased_snapshot(make_plan()) as handle:
            pass
        assert store.calls == ["probe", "push", "commit"]
        warned = messages(logs, "WARNING")
        assert len(warned) == 1 and handle.lease_path in warned[0]

    def test_bind_failure_keeps_provisional_and_does_not_raise(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        store.bind_result = SnapshotRemoteError("lock timeout")
        with make_service(store).leased_snapshot(make_plan()) as handle:
            handle.bind("9")  # must not raise
        assert handle.lease.state == "provisional"
        assert not handle.is_bound
        assert "delete_lease" not in store.calls
        warned = messages(logs, "WARNING")
        assert any(handle.lease_path in m and "9" in m for m in warned)

    def test_bind_reporting_missing_marker_logs_error(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        store.bind_result = False
        with make_service(store).leased_snapshot(make_plan()) as handle:
            handle.bind("11")
        assert handle.lease.state == "bound" and handle.lease.job_id == 11
        errors = messages(logs, "ERROR")
        assert len(errors) == 1 and TREE in errors[0] and "11" in errors[0]
        assert not messages(logs, "WARNING")

    def test_body_exception_after_successful_bind_does_not_warn_or_delete(
        self, logs: list[tuple[str, str]]
    ) -> None:
        store = FakeStore()
        with pytest.raises(RuntimeError):
            with make_service(store).leased_snapshot(make_plan()) as handle:
                handle.bind("5")
                raise RuntimeError("later failure")
        assert "delete_lease" not in store.calls
        assert not messages(logs, "WARNING")

    def test_remote_failure_before_yield_propagates_without_lease_calls(self) -> None:
        class Failing(FakeStore):
            def commit(
                self, *, probe: ProbeResult, sha: str, lease: Lease | None
            ) -> CommitResult:
                raise SnapshotRemoteError("worktree add failed")

        store = Failing()
        with pytest.raises(SnapshotRemoteError):
            with make_service(store).leased_snapshot(make_plan()):
                pass  # pragma: no cover
        assert "delete_lease" not in store.calls and "bind" not in store.calls


def _sacct_runner(
    rows: str, rc: int = 0, calls: list[str] | None = None
) -> SlurmExecute:
    def run(cmd: str) -> tuple[str, str, int]:
        if calls is not None:
            calls.append(cmd)
        marker = re.search(r"__SRUNX_([0-9a-f]+)_CLUSTERQ__", cmd)
        assert marker
        n = marker.group(1)
        # the controller (squeue) answers; accounting would answer the same
        return (
            f"__SRUNX_{n}_CLUSTERQ__\n{rows}\nRC {rc}\n"
            f"__SRUNX_{n}_CLUSTERA__\n{rows}\nRC {rc}\n",
            "",
            0,
        )

    return run


class TestLeaseBindAcceptsStringId:
    """``bind`` takes the string job id; the lease file keeps an integer."""

    def _bind(self, job_id: str) -> FakeStore:
        store = FakeStore()
        with make_service(store).leased_snapshot(make_plan()) as handle:
            handle.bind(job_id)
        return store

    def test_plain_id_is_stored_as_integer(self) -> None:
        store = self._bind("4242")
        assert store.bound_lease is not None
        assert store.bound_lease.job_id == 4242

    def test_array_task_id_binds_the_integer_base_id(self) -> None:
        store = self._bind("123_4")
        assert store.bound_lease is not None
        assert store.bound_lease.job_id == 123
        assert isinstance(store.bound_lease.job_id, int)
        assert '"job_id":123' in store.bound_lease.to_json().replace(" ", "")


class TestBindCluster:
    def _bind(self, store: FakeStore, execute: SlurmExecute | None) -> None:
        with make_service(store, slurm_execute=execute).leased_snapshot(
            make_plan()
        ) as handle:
            handle.bind("9")

    def test_cluster_is_stored_when_found(self) -> None:
        store = FakeStore()
        calls: list[str] = []
        self._bind(store, _sacct_runner("clusterA\n", calls=calls))
        assert store.bound_lease is not None
        assert store.bound_lease.cluster == "clusterA"
        assert len(calls) == 1

    def test_cluster_none_when_lookup_returns_nothing(self) -> None:
        store = FakeStore()
        self._bind(store, _sacct_runner(""))
        assert store.bound_lease is not None
        assert store.bound_lease.state == "bound"
        assert store.bound_lease.cluster is None

    def test_cluster_none_when_lookup_raises_and_bind_still_happens(self) -> None:
        def boom(cmd: str) -> tuple[str, str, int]:
            raise RuntimeError("ssh down")

        store = FakeStore()
        self._bind(store, boom)
        assert store.bound_lease is not None
        assert store.bound_lease.job_id == 9 and store.bound_lease.cluster is None

    def test_cluster_none_without_a_runner(self) -> None:
        store = FakeStore()
        self._bind(store, None)
        assert store.bound_lease is not None
        assert store.bound_lease.cluster is None

    def test_cluster_none_on_timeout_exit(self) -> None:
        store = FakeStore()
        self._bind(store, _sacct_runner("clusterA\n", rc=124))
        assert store.bound_lease is not None
        assert store.bound_lease.cluster is None


def test_push_failure_is_tolerated_when_commit_step_finds_the_commit() -> None:
    store = FakeStore()
    store.push_error = SnapshotRemoteError("git push failed: reference already exists")
    prepared = make_service(store).create(make_plan())
    assert store.calls == ["probe", "push", "commit"]
    assert prepared.path == TREE


def test_push_failure_is_raised_when_the_commit_is_still_missing() -> None:
    store = FakeStore()
    store.push_error = SnapshotRemoteError("git push failed (exit 1): no route")
    store.commit_error = SnapshotRemoteError("the commit is missing (exit 26)")
    with pytest.raises(SnapshotRemoteError, match="git push failed .*no route"):
        make_service(store).create(make_plan())
    assert store.calls == ["probe", "push", "commit"]


def test_commit_failure_without_push_failure_is_unchanged() -> None:
    store = FakeStore(has_commit=True)
    store.commit_error = SnapshotRemoteError("lock timeout")
    with pytest.raises(SnapshotRemoteError, match="lock timeout"):
        make_service(store).create(make_plan())


# ------------------------------------------------------- lease_jobs (#253)

from srunx.snapshot.errors import (  # noqa: E402
    SnapshotNotFoundError,
    SnapshotSchedulerUnavailableError,
)
from srunx.snapshot.service import (  # noqa: E402
    lease_job_ids,
    resolve_lease_target,
)

TARGET = SnapshotTarget(repo_id="proj-0123456789ab", sha=SHA)


def _lease_runner(
    answers: dict[int, str | tuple[str, int, str, int]],
    *,
    calls: list[int] | None = None,
    me: str = "alice",
) -> SlurmExecute:
    """Answers the lease lookup per job id.

    A str value is the squeue row (``"<base> <cluster> <state> <user>"``); a
    tuple is ``(squeue body, squeue rc, sacct body, sacct rc)``. Unknown ids
    get "squeue error, empty accounting" (not found).
    """

    def run(cmd: str) -> tuple[str, str, int]:
        n = re.search(r"__SRUNX_([0-9a-f]+)_LQUEUE__", cmd)
        jid = re.search(r"squeue -h -j (\d+) ", cmd)
        assert n and jid
        job = int(jid.group(1))
        if calls is not None:
            calls.append(job)
        ans = answers.get(job, ("", 1, "", 0))
        if isinstance(ans, str):
            ans = (ans, 0, "", 0)
        q, q_rc, a, a_rc = ans
        tag = n.group(1)
        return (
            f"__SRUNX_{tag}_LUSER__\n{me}\nRC 0\n"
            f"__SRUNX_{tag}_LQUEUE__\n{q}\nRC {q_rc}\n"
            f"__SRUNX_{tag}_LACCT__\n{a}\nRC {a_rc}\n",
            "",
            0,
        )

    return run


class TestLeaseJobIds:
    def test_plain_task_and_duplicates(self) -> None:
        assert lease_job_ids(["5", "123_4", "123", " 7 ", "123_9"]) == [5, 123, 7]

    @pytest.mark.parametrize(
        "bad", ["", "abc", "0", "00_1", "123_[1-5]", "123+0", "-1", "1.5", "12 3"]
    )
    def test_rejects(self, bad: str) -> None:
        with pytest.raises(SnapshotValidationError, match="invalid job id"):
            lease_job_ids([bad])

    def test_requires_one(self) -> None:
        with pytest.raises(SnapshotValidationError, match="at least one"):
            lease_job_ids([])


class TestResolveLeaseTarget:
    def test_absolute_path_is_a_snapshot_path(self) -> None:
        t = resolve_lease_target(
            f"/r/snap/proj-0123456789ab/trees/{SHA}", start=Path("/x")
        )
        assert t == SnapshotTarget(repo_id="proj-0123456789ab", sha=SHA, root="/r/snap")

    def test_anything_else_is_a_revision(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: dict[str, object] = {}

        def fake(*, start: Path, rev: str | None) -> tuple[str, str]:
            seen.update(start=start, rev=rev)
            return "proj-0123456789ab", SHA

        monkeypatch.setattr("srunx.snapshot.service.resolve_snapshot_id", fake)
        t = resolve_lease_target("v1.2", start=Path("/repo"))
        assert t == TARGET and seen == {"start": Path("/repo"), "rev": "v1.2"}


class TestLeaseJobs:
    def test_writes_bound_external_leases_with_the_looked_up_cluster(self) -> None:
        store = FakeStore()
        service = make_service(
            store,
            slurm_execute=_lease_runner(
                {
                    123: "123 clusterA RUNNING alice",
                    7: "7 clusterA PENDING alice",
                }
            ),
        )
        result = service.lease_jobs(TARGET, ["123_4", "7", "123"])
        assert store.calls == ["locate", "write_leases"]
        assert store.located_target == TARGET
        assert [x.job_id for x in store.written] == [123, 7]
        for x in store.written:
            assert x.state == "bound" and x.cluster == "clusterA"
            assert x.source == "lease" and x.profile == "prof"
            assert x.snapshot_path == TREE and x.sha == SHA
            assert x.repo_id == "proj-0123456789ab"
        assert result.path == TREE and result.leases == tuple(store.written)
        assert result.lease_paths == tuple(
            f"{REPO_DIR}/leases/{x.lease_id}.json" for x in store.written
        )

    def test_one_unknown_job_writes_no_lease_at_all(self) -> None:
        store = FakeStore()
        service = make_service(
            store, slurm_execute=_lease_runner({1: "1 c RUNNING alice"})
        )
        with pytest.raises(SnapshotNotFoundError, match="job\\(s\\) 2, 3 not found"):
            service.lease_jobs(TARGET, ["1", "2", "3"])
        assert "write_leases" not in store.calls

    def test_scheduler_that_cannot_answer_is_unavailable_not_not_found(
        self,
    ) -> None:
        def boom(cmd: str) -> tuple[str, str, int]:
            raise RuntimeError("ssh down")

        for runner in (boom, _lease_runner({1: ("", 1, "", 1)})):
            store = FakeStore()
            with pytest.raises(SnapshotSchedulerUnavailableError) as ei:
                make_service(store, slurm_execute=runner).lease_jobs(TARGET, ["1"])
            assert not isinstance(ei.value, SnapshotNotFoundError)
            assert "no lease was written" in str(ei.value)
            assert ei.value.detail
            assert "write_leases" not in store.calls

    def test_not_found_wins_and_mentions_the_unanswered_ids(self) -> None:
        store = FakeStore()
        runner = _lease_runner({2: ("", 124, "", 124)})
        with pytest.raises(SnapshotNotFoundError) as ei:
            make_service(store, slurm_execute=runner).lease_jobs(TARGET, ["1", "2"])
        assert "job(s) 1 not found" in str(ei.value)
        assert "2" in str(ei.value) and "could not be checked" in str(ei.value)
        assert "write_leases" not in store.calls

    def test_raw_array_task_id_is_leased_as_its_array(self) -> None:
        # $SLURM_JOB_ID inside task 123_4 is the raw id 130.
        store = FakeStore()
        runner = _lease_runner(
            {130: "123 clusterA RUNNING alice", 123: "123 clusterA RUNNING alice"}
        )
        result = make_service(store, slurm_execute=runner).lease_jobs(
            TARGET, ["130", "123"]
        )
        assert [x.job_id for x in store.written] == [123]
        assert any("130 is a task of array 123" in n for n in result.notes)

    def test_task_id_looks_up_its_array_and_notes_it(self) -> None:
        store = FakeStore()
        calls: list[int] = []
        runner = _lease_runner({123: "123 c RUNNING alice"}, calls=calls)
        result = make_service(store, slurm_execute=runner).lease_jobs(TARGET, ["123_4"])
        assert calls == [123]
        assert any("123_4 leases its whole array 123" in n for n in result.notes)

    def test_notes_for_ended_jobs_and_other_users(self) -> None:
        store = FakeStore()
        runner = _lease_runner(
            {
                5: ("", 1, "5|c|COMPLETED|alice", 0),
                6: "6 c RUNNING bob",
            }
        )
        result = make_service(store, slurm_execute=runner).lease_jobs(
            TARGET, ["5", "6"]
        )
        assert [x.job_id for x in store.written] == [5, 6]
        assert any("job 5 has already ended (COMPLETED)" in n for n in result.notes)
        assert any("job 6 belongs to user bob" in n for n in result.notes)
        assert not any("job 5 belongs" in n for n in result.notes)

    def test_missing_snapshot_stops_before_any_job_lookup(self) -> None:
        store = FakeStore()
        store.locate_error = SnapshotNotFoundError("snapshot missing")
        calls: list[int] = []
        service = make_service(store, slurm_execute=_lease_runner({}, calls=calls))
        with pytest.raises(SnapshotNotFoundError, match="snapshot missing"):
            service.lease_jobs(TARGET, ["1"])
        assert calls == [] and "write_leases" not in store.calls

    def test_bad_job_id_and_no_runner_fail_before_any_remote_call(self) -> None:
        store = FakeStore()
        with pytest.raises(SnapshotValidationError):
            make_service(store, slurm_execute=_lease_runner({})).lease_jobs(
                TARGET, ["x"]
            )
        with pytest.raises(SnapshotRemoteError, match="no SLURM command runner"):
            make_service(store, slurm_execute=None).lease_jobs(TARGET, ["1"])
        assert store.calls == []

    def test_literal_root_conflict_fails_before_any_remote_call(self) -> None:
        store = FakeStore()
        service = make_service(
            store,
            slurm_execute=_lease_runner({}),
            snapshot_root="/data/proj/snap",
            mounts=[MountConfig(name="m", local="/l", remote="/data/proj")],
        )
        with pytest.raises(SnapshotValidationError):
            service.lease_jobs(TARGET, ["1"])
        assert store.calls == []
