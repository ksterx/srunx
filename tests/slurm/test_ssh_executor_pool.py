"""Tests for :class:`SlurmSSHExecutorPool` + :class:`SSHWorkflowJobExecutor`.

Phase 2 Step 4 of the SSH sweep integration. Verifies that the pool:

* Reuses free clients on sequential checkouts.
* Bounds concurrent checkouts to ``size`` and serializes extras.
* Drops broken clients instead of returning them to the free queue.
* Checks a client out per remote operation, so more jobs than clients
  can be monitored at once and a cancel is not starved (#269).
* Renders SLURM scripts identically to the local :class:`Slurm` executor.
* Cleans up on ``close`` + re-builds on subsequent checkouts.
"""

from __future__ import annotations

import re
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from srunx.domain import Job, JobStatus
from srunx.runtime.rendering import render_job_script
from srunx.runtime.templates import get_template_path
from srunx.slurm.clients.ssh import SlurmSSHClient, SlurmSSHClientSpec
from srunx.slurm.ssh_executor import (
    SlurmSSHExecutorPool,
    SSHWorkflowJobExecutor,
)
from srunx.ssh.core.config import ProxySettings

# --- Helpers ---------------------------------------------------------


def _make_spec(profile_name: str | None = None) -> SlurmSSHClientSpec:
    return SlurmSSHClientSpec(
        profile_name=profile_name,
        hostname="testhost.example.com",
        username="tester",
        key_filename=None,
        port=22,
        proxy_jump=None,
        mounts=(),
    )


def _bare_adapter(*, connected: bool = True) -> SlurmSSHClient:
    """Build a minimal adapter bypassing ``__init__``, safe for unit tests."""
    adapter = object.__new__(SlurmSSHClient)
    adapter._io_lock = threading.RLock()
    adapter._client = MagicMock()
    adapter.callbacks = []
    adapter._profile_name = None
    adapter._hostname = "testhost.example.com"
    adapter._username = "tester"
    adapter._key_filename = None
    adapter._port = 22
    adapter._proxy = ProxySettings()
    adapter._explicit_mounts = ()
    adapter.submission_source = "web"

    # Emulate a live paramiko session so ``is_connected`` returns True.
    if connected:
        transport = MagicMock()
        transport.is_active.return_value = True
        ssh = MagicMock()
        ssh.get_transport.return_value = transport
        adapter._client.connection.ssh_client = ssh
    else:
        adapter._client.connection.ssh_client = None
    return adapter


# --- Tests -----------------------------------------------------------


class TestPoolBasicLifecycle:
    def test_checkout_reuses_same_adapter_sequentially(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Sequential checkouts reuse the same adapter (no session thrash)."""
        built: list[SlurmSSHClient] = []

        def fake_build(self: SlurmSSHExecutorPool) -> SlurmSSHClient:
            a = _bare_adapter()
            built.append(a)
            return a

        monkeypatch.setattr(SlurmSSHExecutorPool, "_build_client", fake_build)

        pool = SlurmSSHExecutorPool(_make_spec(), size=2)
        try:
            with pool.lease() as executor:
                assert isinstance(executor, SSHWorkflowJobExecutor)
            assert built == []  # a lease alone opens no session
            with pool._checkout() as first_client:
                pass
            with pool._checkout() as second_client:
                assert second_client is first_client
        finally:
            pool.close()

        assert len(built) == 1

    def test_close_disconnects_and_rebuilds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """After ``close``, the next pool must build fresh adapters."""
        build_count = [0]

        def fake_build(self: SlurmSSHExecutorPool) -> SlurmSSHClient:
            build_count[0] += 1
            return _bare_adapter()

        monkeypatch.setattr(SlurmSSHExecutorPool, "_build_client", fake_build)

        pool = SlurmSSHExecutorPool(_make_spec(), size=2)
        with pool._checkout():
            pass  # warm the pool

        assert build_count[0] == 1
        pool.close()

        # Post-close lease and checkout must raise.
        with pytest.raises(RuntimeError, match="closed"):
            with pool.lease():
                pass
        with pytest.raises(RuntimeError, match="closed"):
            with pool._checkout():
                pass

    def test_close_is_idempotent(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            SlurmSSHExecutorPool,
            "_build_client",
            lambda self: _bare_adapter(),
        )
        pool = SlurmSSHExecutorPool(_make_spec(), size=1)
        pool.close()
        pool.close()  # second call must not raise

    def test_size_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="positive"):
            SlurmSSHExecutorPool(_make_spec(), size=0)


class TestPoolConcurrency:
    def test_bounded_concurrent_checkouts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With ``size=2``, a 3rd thread blocks until one of the first two releases."""
        monkeypatch.setattr(
            SlurmSSHExecutorPool,
            "_build_client",
            lambda self: _bare_adapter(),
        )

        pool = SlurmSSHExecutorPool(_make_spec(), size=2)
        hold_release = threading.Event()
        acquired_count = [0]
        acquired_lock = threading.Lock()
        both_acquired = threading.Event()
        third_acquired = threading.Event()

        def hold_lease() -> None:
            with pool._checkout():
                with acquired_lock:
                    acquired_count[0] += 1
                    if acquired_count[0] == 2:
                        both_acquired.set()
                hold_release.wait(timeout=5.0)

        def third_lease() -> None:
            with pool._checkout():
                third_acquired.set()

        t1 = threading.Thread(target=hold_lease)
        t2 = threading.Thread(target=hold_lease)
        t1.start()
        t2.start()

        # Ensure both holders have a lease before we launch the contender.
        assert both_acquired.wait(timeout=2.0)

        t3 = threading.Thread(target=third_lease)
        t3.start()

        # The 3rd lease must NOT have acquired yet.
        assert not third_acquired.wait(timeout=0.3)

        # Release the holders; one of them will hand its adapter to t3.
        hold_release.set()
        assert third_acquired.wait(timeout=3.0)

        t1.join(timeout=2.0)
        t2.join(timeout=2.0)
        t3.join(timeout=2.0)
        pool.close()

    def test_broken_adapter_is_discarded_on_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A checkout that returns a disconnected adapter must drop it + rebuild.

        Breaks the lease *during* its usage so the release-time health
        check fails, then asserts the next lease mints a fresh adapter
        and ``_created`` bookkeeping stays within the pool's cap.
        """
        built: list[SlurmSSHClient] = []

        def builder(self: SlurmSSHExecutorPool) -> SlurmSSHClient:
            a = _bare_adapter(connected=True)
            built.append(a)
            return a

        monkeypatch.setattr(SlurmSSHExecutorPool, "_build_client", builder)

        pool = SlurmSSHExecutorPool(_make_spec(), size=1)

        # First checkout — break the session so the release health check
        # treats the client as unhealthy and drops it.
        with pool._checkout() as client:
            assert client._client.connection.ssh_client is not None
            client._client.connection.ssh_client.get_transport.return_value.is_active.return_value = False

        # Created counter must have been decremented; next checkout mints anew.
        assert pool._created == 0

        with pool._checkout() as client:
            assert client is not built[0]
            # Keep it healthy so release returns it cleanly.

        # Capacity bookkeeping: _created stays ≤ size.
        assert pool._created <= pool.size
        assert len(built) == 2  # fresh build happened after the broken drop

        pool.close()


class TestRenderParity:
    """SSH-rendered script must match a locally-rendered one bit-for-bit.

    Locks down that the Job-level ``template`` / ``srun_args`` /
    ``launch_prefix`` fallbacks flow through identically on both paths.
    """

    def test_local_and_ssh_produce_identical_script(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        job = Job(
            name="parity",
            command=["python", "train.py"],
            srun_args="--qos=high",
            launch_prefix="mpirun",
            log_dir=str(tmp_path / "logs"),
            work_dir=str(tmp_path / "work"),
        )

        # Local reference render.
        local_script = render_job_script(
            get_template_path("base"), job, output_dir=tmp_path
        )
        expected = Path(local_script).read_text()

        # SSH render: mock out every SSH I/O call in ``SlurmSSHClient.run``
        # and capture the script_content passed to submit_sbatch_job.
        adapter = _bare_adapter()

        captured: dict[str, str] = {}

        def fake_submit(
            script_content: str,
            *,
            job_name=None,
            dependency=None,
            job_env_vars=None,
            script_args=None,
        ):
            captured["script"] = script_content
            slurm_job = MagicMock()
            slurm_job.job_id = "99999"
            slurm_job.name = job_name
            return slurm_job

        adapter._client.slurm.submit_sbatch_job = fake_submit  # type: ignore[method-assign,assignment]

        # Short-circuit monitor + DB.
        monkeypatch.setattr(
            adapter, "_monitor_until_terminal", lambda _jid: "COMPLETED"
        )
        monkeypatch.setattr(
            "srunx.slurm.clients.ssh.SlurmSSHClient._record_job_submission",
            staticmethod(lambda *a, **k: None),
        )
        monkeypatch.setattr(
            "srunx.slurm.clients.ssh.SlurmSSHClient._record_completion_safe",
            staticmethod(lambda *a, **k: None),
        )

        result = adapter.run(job)
        assert result.status == JobStatus.COMPLETED
        assert "script" in captured
        assert captured["script"] == expected


_CONTROLLER_STATES = frozenset(
    {"PENDING", "RUNNING", "COMPLETING", "SUSPENDED", "REQUEUED", "SPECIAL_EXIT"}
)


class _FakeCluster:
    """Remote SLURM shared by every pooled client of one test.

    Jobs stay ``RUNNING`` until ``release_after`` jobs were submitted (or
    the job is scancelled), so a test can require several jobs to be
    monitored at the same time.

    The clients' commands are answered as the cluster's shell would: the
    monitor's ``squeue`` and ``sacct`` command lines get rows in the format
    they ask for, after the begin marker. :meth:`status` says what each
    command sees: a controller state is ``squeue``'s row (and ``sacct``'s),
    an end state is only ``sacct``'s, and a ``(squeue, sacct)`` pair sets
    both (``None``: no row). A test that sets :attr:`polls` gives the raw
    rows instead: each ``squeue`` call (the first query of a poll) moves to
    the next ``(squeue rows, sacct rows)`` pair, the last one repeats.
    """

    def __init__(self, release_after: int) -> None:
        self.release_after = release_after
        self.submitted: list[str] = []
        self.cancelled: list[str] = []
        self.max_in_flight = 0
        self.unset_failure: str | None = None
        self.polls: list[tuple[str, str]] | None = None
        self.squeue_calls = 0
        self._in_flight = 0
        self._lock = threading.Lock()

    def _operation(self) -> None:
        """Count the operations running at once."""
        with self._lock:
            self._in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self._in_flight)
        time.sleep(0.005)
        with self._lock:
            self._in_flight -= 1

    def submit(self, script_content: str, **_kwargs: object) -> MagicMock:
        self._operation()
        with self._lock:
            job_id = str(100 + len(self.submitted))
            self.submitted.append(job_id)
        result = MagicMock()
        result.job_id = job_id
        return result

    def status(self, job_id: str) -> str | tuple[str | None, str | None]:
        with self._lock:
            if job_id in self.cancelled:
                return "CANCELLED"
            if len(self.submitted) >= self.release_after:
                return "COMPLETED"
            return "RUNNING"

    def _rows(self, job_id: str) -> tuple[str | None, str | None]:
        seen = self.status(job_id)
        if isinstance(seen, tuple):
            return seen
        return (seen if seen in _CONTROLLER_STATES else None), seen

    def command(self, cmd: str, **kw: object) -> tuple[str, str, int]:
        if match := re.search(r"scancel -v (\d+);", cmd):
            with self._lock:
                self.cancelled.append(match[1])
            return (
                "srunx-scancel-exit=0\n",
                f"scancel: Terminating job {match[1]}\n",
                0,
            )
        if cmd.startswith("scontrol"):
            return "", "", 1
        self._operation()
        if self.unset_failure is not None:
            return "", f"srunx-unset-failed={self.unset_failure}\n", 1
        marker = kw.get("begin_marker")
        assert isinstance(marker, str), cmd
        job_id = re.search(r"--jobs (\S+)", cmd)
        assert job_id is not None, cmd
        squeue_rows, sacct_rows = self._answer(job_id[1], cmd.startswith("squeue"))
        out = f"\n{marker}\n"  # the remote shell prints it on both streams
        if cmd.startswith("squeue"):
            assert cmd.startswith("squeue --local "), cmd
            return out + squeue_rows + "\nsrunx-squeue-exit=0 srunx-clusters=\n", out, 0
        assert cmd.startswith("sacct"), cmd
        return out + sacct_rows, out, 0

    def _answer(self, job_id: str, squeue: bool) -> tuple[str, str]:
        with self._lock:
            if squeue:
                self.squeue_calls += 1
            if self.polls is not None:
                return self.polls[min(self.squeue_calls, len(self.polls)) - 1]
        squeue_state, sacct_state = self._rows(job_id)
        return (
            f"{job_id}|{squeue_state}|N/A|0:10|n1|None|train\n" if squeue_state else "",
            f"{job_id}|{sacct_state}|N/A|N/A|0:10|n1|0:0|train\n"
            if sacct_state
            else "",
        )


@pytest.fixture
def fake_cluster(monkeypatch: pytest.MonkeyPatch) -> _FakeCluster:
    """Pool clients talk to one :class:`_FakeCluster`; polls are fast."""
    cluster = _FakeCluster(release_after=1)

    def build(self: SlurmSSHExecutorPool) -> SlurmSSHClient:
        adapter = _bare_adapter()
        adapter._profile_name = self._spec.profile_name  # as from_spec does
        slurm = adapter._client.slurm  # a MagicMock in _bare_adapter
        slurm.submit_sbatch_job = cluster.submit  # type: ignore[method-assign,assignment]
        slurm.execute_slurm_command = cluster.command  # type: ignore[method-assign,assignment]
        slurm.slurm_path = None  # type: ignore[misc]
        return adapter

    monkeypatch.setattr(SlurmSSHExecutorPool, "_build_client", build)
    monkeypatch.setattr(
        "srunx.observability.storage.cli_helpers.recorded_array_ids",
        lambda ids, *, scheduler_key: set(),
    )
    monkeypatch.setattr("srunx.slurm.monitor.MONITOR_POLL_INTERVAL", 0.01)
    # A starved monitor must not hang the suite.
    monkeypatch.setenv("SRUNX_SSH_MONITOR_TIMEOUT", "5")
    monkeypatch.setattr(
        SlurmSSHClient, "_record_job_submission", staticmethod(lambda *a, **k: None)
    )
    monkeypatch.setattr(SlurmSSHClient, "_record_completion_safe", lambda *a, **k: None)
    return cluster


def _job(name: str, tmp_path: Path) -> Job:
    return Job(
        name=name,
        command=["echo", name],
        log_dir=str(tmp_path / "logs"),
        work_dir=str(tmp_path),
    )


class TestPoolStarvation:
    """#269: a job holds a pooled client only per remote operation."""

    def test_more_monitored_jobs_than_clients_all_complete(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """Six jobs monitored at once share a pool of two clients.

        Every job stays RUNNING until all six were submitted, so a job
        that held its client while monitoring would starve the others
        until the lease timeout fails them.
        """
        fake_cluster.release_after = 6
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)
        jobs = [_job(f"j{i}", tmp_path) for i in range(6)]
        errors: list[BaseException] = []

        def run(job: Job) -> None:
            try:
                with pool.lease() as executor:
                    executor.run(job)
            except BaseException as exc:  # noqa: BLE001 — reported below
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(job,)) for job in jobs]
        try:
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10.0)
        finally:
            pool.close()

        assert errors == []
        assert [job.status for job in jobs] == [JobStatus.COMPLETED] * 6
        assert len(fake_cluster.submitted) == 6
        # The pool still bounds the sessions and the operations in flight.
        assert fake_cluster.max_in_flight <= 2

    def test_cancel_is_prompt_while_every_client_monitors(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """A cancel gets a client while the pool's only client's job runs."""
        fake_cluster.release_after = 99  # runs until scancelled
        pool = SlurmSSHExecutorPool(_make_spec(), size=1, lease_timeout=0.5)
        job = _job("long", tmp_path)
        outcome: list[BaseException | None] = []

        def run() -> None:
            try:
                with pool.lease() as executor:
                    executor.run(job)
                outcome.append(None)
            except BaseException as exc:  # noqa: BLE001 — asserted below
                outcome.append(exc)

        t = threading.Thread(target=run)
        t.start()
        try:
            deadline = time.monotonic() + 5.0
            while not fake_cluster.submitted and time.monotonic() < deadline:
                time.sleep(0.01)
            assert fake_cluster.submitted, "job was never submitted"
            time.sleep(0.05)  # the job is now in its monitor loop

            with pool.lease() as executor:
                assert isinstance(executor, SSHWorkflowJobExecutor)
                executor.cancel(fake_cluster.submitted[0])
            t.join(timeout=5.0)
        finally:
            pool.close()

        assert fake_cluster.cancelled == [fake_cluster.submitted[0]]
        assert len(outcome) == 1
        assert isinstance(outcome[0], RuntimeError)
        assert "CANCELLED" in str(outcome[0])

    def test_busy_pool_skips_a_poll_instead_of_failing_the_job(
        self,
        fake_cluster: _FakeCluster,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A poll that finds no free client waits for the next poll.

        The job is already on the cluster: failing it would make the
        runner retry (resubmit) a job that is still running.
        """
        monkeypatch.setattr("srunx.slurm.monitor.MONITOR_POLL_INTERVAL", 0.05)
        skipped: list[str] = []
        poll = SSHWorkflowJobExecutor._poll_status

        def recording_poll(self: SSHWorkflowJobExecutor, job_id: str) -> Any:
            answer = poll(self, job_id)
            if answer is None:
                skipped.append(job_id)
            return answer

        monkeypatch.setattr(SSHWorkflowJobExecutor, "_poll_status", recording_poll)
        fake_cluster.release_after = 99
        pool = SlurmSSHExecutorPool(_make_spec(), size=1, lease_timeout=0.1)
        job = _job("held", tmp_path)
        errors: list[BaseException] = []

        def run() -> None:
            try:
                with pool.lease() as executor:
                    executor.run(job)
            except BaseException as exc:  # noqa: BLE001 — asserted below
                errors.append(exc)

        t = threading.Thread(target=run)
        t.start()
        try:
            deadline = time.monotonic() + 5.0
            while not fake_cluster.submitted and time.monotonic() < deadline:
                time.sleep(0.01)
            assert fake_cluster.submitted, "job was never submitted"

            # Hold the only client across several lease timeouts.
            with pool._checkout():
                time.sleep(0.5)
                fake_cluster.release_after = 1
            t.join(timeout=5.0)
        finally:
            pool.close()

        assert errors == []
        assert skipped, "no poll waited out the lease timeout"
        assert job.status == JobStatus.COMPLETED

    def test_closed_pool_fails_the_monitor(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """Closing the pool under a monitored job fails it at the next poll."""
        fake_cluster.release_after = 99
        pool = SlurmSSHExecutorPool(_make_spec(), size=1, lease_timeout=0.5)
        job = _job("orphan", tmp_path)
        errors: list[BaseException] = []

        def run() -> None:
            try:
                with pool.lease() as executor:
                    executor.run(job)
            except BaseException as exc:  # noqa: BLE001 — asserted below
                errors.append(exc)

        t = threading.Thread(target=run)
        t.start()
        deadline = time.monotonic() + 5.0
        while not fake_cluster.submitted and time.monotonic() < deadline:
            time.sleep(0.01)
        pool.close()
        t.join(timeout=5.0)

        assert len(errors) == 1
        assert isinstance(errors[0], RuntimeError)
        assert "closed" in str(errors[0])


class TestMonitorFailureIsNotResubmitted:
    """#291: through the pooled executor, a job whose monitor stops before
    the job ended is submitted once, even with ``retry``; a job that ended
    (in any failure state) and a rejection (no job id) are still retried."""

    @pytest.fixture(autouse=True)
    def _db(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
        from srunx.observability.storage.connection import init_db

        init_db()

    @staticmethod
    def _job(tmp_path: Path, *, retry: int) -> Job:
        return Job(
            name="train",
            command=["echo"],
            log_dir=str(tmp_path / "logs"),
            work_dir=str(tmp_path),
            retry=retry,
            retry_delay=0,
        )

    @staticmethod
    def _runner(job: Job, pool: SlurmSSHExecutorPool) -> Any:
        from srunx.domain import Workflow
        from srunx.runtime.workflow.runner import WorkflowRunner

        return WorkflowRunner(
            Workflow(name="wf", jobs=[job]), executor_factory=pool.lease
        )

    def test_monitor_timeout_submits_once(
        self,
        fake_cluster: _FakeCluster,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.common.exceptions import JobOutcomeUnknownError

        fake_cluster.release_after = 99  # the job never ends
        monkeypatch.setenv("SRUNX_SSH_MONITOR_TIMEOUT", "0.2")
        pool = SlurmSSHExecutorPool(_make_spec("gpu"), size=2, lease_timeout=0.5)

        try:
            with pytest.raises(JobOutcomeUnknownError) as info:
                self._runner(self._job(tmp_path, retry=2), pool).run()
        finally:
            pool.close()

        assert fake_cluster.submitted == ["100"]
        assert fake_cluster.cancelled == []
        assert info.value.job_id == "100"
        assert info.value.cluster == "gpu"
        assert "srunx squeue --cluster gpu -j 100" in str(info.value)

    def test_read_only_query_variable_submits_once(
        self,
        fake_cluster: _FakeCluster,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """#291 review: the status query cannot run (a read-only SQUEUE_*
        variable). Before, it answered NOT_FOUND and the job was recorded
        UNKNOWN while it kept running; now the run fails naming the job,
        its cluster and the variable, and the job is not resubmitted."""
        from srunx.common.exceptions import JobOutcomeUnknownError

        fake_cluster.unset_failure = "SQUEUE_STATES"
        pool = SlurmSSHExecutorPool(_make_spec("gpu"), size=2, lease_timeout=0.5)

        try:
            with pytest.raises(JobOutcomeUnknownError) as info:
                self._runner(self._job(tmp_path, retry=2), pool).run()
        finally:
            pool.close()

        assert fake_cluster.submitted == ["100"]
        assert fake_cluster.cancelled == []
        message = str(info.value)
        assert "job id 100" in message
        assert "srunx squeue --cluster gpu -j 100" in message
        assert "SQUEUE_STATES" in message

    def test_pool_closed_under_a_monitored_job_submits_once(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """A status poll that cannot run (the pool was closed) ends the
        monitor; the job id is known, so the outcome is unknown, not a
        failure to retry."""
        from srunx.common.exceptions import JobOutcomeUnknownError

        fake_cluster.release_after = 99
        pool = SlurmSSHExecutorPool(_make_spec("gpu"), size=1, lease_timeout=0.5)
        runner = self._runner(self._job(tmp_path, retry=2), pool)
        errors: list[BaseException] = []

        def run() -> None:
            try:
                runner.run()
            except BaseException as exc:  # noqa: BLE001 — asserted below
                errors.append(exc)

        t = threading.Thread(target=run)
        t.start()
        deadline = time.monotonic() + 5.0
        while not fake_cluster.submitted and time.monotonic() < deadline:
            time.sleep(0.01)
        pool.close()
        t.join(timeout=5.0)

        assert fake_cluster.submitted == ["100"]
        assert len(errors) == 1
        assert isinstance(errors[0], JobOutcomeUnknownError)
        assert errors[0].job_id == "100"
        assert "closed" in str(errors[0])

    @pytest.mark.parametrize(
        "state",
        ["FAILED", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL", "DEADLINE"],
    )
    def test_terminal_failure_is_still_retried(
        self,
        fake_cluster: _FakeCluster,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        state: str,
    ) -> None:
        """The job ended, so a retry cannot run it twice."""

        def status(job_id: str) -> str:
            return state if job_id == "100" else "COMPLETED"

        monkeypatch.setattr(fake_cluster, "status", status)
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)

        try:
            results = self._runner(self._job(tmp_path, retry=1), pool).run()
        finally:
            pool.close()

        assert fake_cluster.submitted == ["100", "101"]
        assert results["train"].status == JobStatus.COMPLETED

    @pytest.mark.parametrize("ended_run", ["PREEMPTED", "NODE_FAIL"])
    def test_requeued_job_is_not_resubmitted(
        self, fake_cluster: _FakeCluster, tmp_path: Path, ended_run: str
    ) -> None:
        """#291 review: Slurm requeues the job under the same id. While sacct
        still shows the finished run (PREEMPTED / NODE_FAIL) the controller
        lists the job PENDING, so it is the same job running again, not a
        failure to retry."""
        ended = f"100|{ended_run}|N/A|N/A|0:10|n1|0:0|train\n"
        fake_cluster.polls = [
            ("100|RUNNING|N/A|0:10|n1|None|train\n", ""),
            ("100|PENDING|N/A|0:00||BeginTime|train\n", ended),
            ("100|RUNNING|N/A|0:10|n1|None|train\n", ended),
            ("", "100|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n"),
        ]
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)

        try:
            results = self._runner(self._job(tmp_path, retry=1), pool).run()
        finally:
            pool.close()

        assert fake_cluster.submitted == ["100"]
        assert fake_cluster.squeue_calls == 4
        assert results["train"].status == JobStatus.COMPLETED

    def test_array_with_a_failed_task_and_a_running_one_keeps_polling(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """#299: sacct lists task 0 FAILED first while task 1 runs; the array
        has not ended and must not be resubmitted."""
        failed_0 = "100_0|FAILED|N/A|N/A|0:10|n1|1:0|arr\n"
        fake_cluster.polls = [
            ("100_1|RUNNING|N/A|0:10|n1|None|arr\n", failed_0),
            ("", failed_0 + "100_1|COMPLETED|N/A|N/A|0:10|n1|0:0|arr\n"),
        ]
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)

        try:
            with pytest.raises(Exception, match="FAILED"):
                self._runner(self._job(tmp_path, retry=0), pool).run()
        finally:
            pool.close()

        assert fake_cluster.submitted == ["100"]
        assert fake_cluster.squeue_calls == 2

    def test_purged_failed_task_ends_the_array_failed(
        self, fake_cluster: _FakeCluster, tmp_path: Path
    ) -> None:
        """#291 review: task 0 was purged from slurmctld (MinJobAge) while
        task 1 ran; once no task is queued, its NODE_FAIL still counts."""
        fake_cluster.polls = [
            ("100_1|RUNNING|N/A|0:10|n1|None|arr\n", ""),
            (
                "",
                "100_0|NODE_FAIL|N/A|N/A|0:10|n1|0:0|arr\n"
                "100_1|COMPLETED|N/A|N/A|0:10|n1|0:0|arr\n",
            ),
        ]
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)

        try:
            with pytest.raises(Exception, match="FAILED"):
                self._runner(self._job(tmp_path, retry=0), pool).run()
        finally:
            pool.close()

        assert fake_cluster.squeue_calls == 2

    def test_rejected_submission_is_retried(
        self,
        fake_cluster: _FakeCluster,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.common.exceptions import SbatchRejectedError

        attempts: list[str] = []
        submit = fake_cluster.submit

        def reject_first(script_content: str, **kwargs: object) -> MagicMock:
            attempts.append("sbatch")
            if len(attempts) == 1:
                raise SbatchRejectedError("sbatch rejected the job. busy")
            return submit(script_content, **kwargs)

        monkeypatch.setattr(fake_cluster, "submit", reject_first)
        pool = SlurmSSHExecutorPool(_make_spec(), size=2, lease_timeout=0.5)

        try:
            results = self._runner(self._job(tmp_path, retry=2), pool).run()
        finally:
            pool.close()

        assert attempts == ["sbatch", "sbatch"]
        assert fake_cluster.submitted == ["100"]
        assert results["train"].status == JobStatus.COMPLETED
