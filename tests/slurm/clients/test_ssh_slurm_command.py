"""Tests for :meth:`SlurmSSHClient.run_slurm_command`."""

from __future__ import annotations

import shutil
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from srunx.slurm.clients.ssh import SlurmSSHClient
from tests.integration._local_shell import REAL_RUN


def _client(slurm_path: str | None = None) -> tuple[SlurmSSHClient, MagicMock]:
    client = object.__new__(SlurmSSHClient)
    client._io_lock = threading.RLock()
    inner = MagicMock()
    inner.slurm.slurm_path = slurm_path
    client._client = inner
    return client, inner.slurm.execute_slurm_command


def test_returns_stdout_stderr_and_exit_code() -> None:
    client, execute_mock = _client()
    execute_mock.return_value = ("out\n", "warn\n", 0)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    assert client.run_slurm_command("squeue -h") == ("out\n", "warn\n", 0)
    execute_mock.assert_called_once_with("squeue -h", timeout=None)


def test_timeout_reaches_the_command() -> None:
    """A caller expecting a long silent command raises the stall limit (#282)."""
    client, execute_mock = _client()
    execute_mock.return_value = ("", "", 0)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    client.run_slurm_command("sacct -j 1,2,3", timeout=300)
    assert execute_mock.call_args.kwargs["timeout"] == 300


def test_unset_env_prefixes_reach_the_command() -> None:
    """srunx's own queries drop the login profile's filters (#296)."""
    client, execute_mock = _client()
    execute_mock.return_value = ("", "", 0)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    client.run_slurm_command("squeue -h", unset_env_prefixes=["SQUEUE_", "SACCT_"])
    assert execute_mock.call_args.kwargs["unset_env_prefixes"] == (
        "SQUEUE_",
        "SACCT_",
    )


def test_non_zero_exit_does_not_raise() -> None:
    client, execute_mock = _client()
    execute_mock.return_value = ("", "boom", 3)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    assert client.run_slurm_command("false") == ("", "boom", 3)


def test_connects_first_and_holds_the_io_lock() -> None:
    client, execute_mock = _client()
    seen: list[str] = []

    def held() -> bool:
        # An RLock owned by this thread can be re-acquired; one owned by
        # another thread cannot, so probe from a second thread.
        result: list[bool] = []
        t = threading.Thread(
            target=lambda: result.append(client._io_lock.acquire(blocking=False))
        )
        t.start()
        t.join()
        if result[0]:
            client._io_lock.release()
        return not result[0]

    def ensure() -> None:
        seen.append(f"ensure:{held()}")

    def execute(cmd: str, **_kw: object) -> tuple[str, str, int]:
        seen.append(f"execute:{held()}")
        return "", "", 0

    client._ensure_connected = ensure  # type: ignore[method-assign]
    execute_mock.side_effect = execute
    client.run_slurm_command("x")
    assert seen == ["ensure:True", "execute:True"]


def test_connection_error_propagates() -> None:
    client, execute_mock = _client()
    client._ensure_connected = MagicMock(side_effect=RuntimeError("down"))  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="down"):
        client.run_slurm_command("x")


def test_paramiko_error_is_a_transport_error() -> None:
    """Every caller sees a dropped channel as a transport failure (#272)."""
    from unittest.mock import patch

    import paramiko

    from srunx.common.exceptions import TransportConnectionError

    client, execute_mock = _client()
    execute_mock.side_effect = paramiko.ChannelException(2, "Connect failed")
    with (
        patch.object(client, "_ensure_connected"),
        pytest.raises(TransportConnectionError),
    ):
        client.run_slurm_command("squeue -h")


def _bash_runner(client_exec: MagicMock, env_path: str):
    """Make the fake paramiko layer run commands through a real bash."""

    def run(cmd: str, **_kw: object) -> tuple[str, str, int]:
        proc = REAL_RUN(
            ["/bin/bash", "-c", cmd],
            capture_output=True,
            text=True,
            env={"PATH": env_path},
            check=False,
        )
        return proc.stdout, proc.stderr, proc.returncode

    client_exec.side_effect = run


def test_known_slurm_dir_is_prepended_to_path_for_chained_commands() -> None:
    client, execute_mock = _client("/opt/slurm bin")
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    execute_mock.return_value = ("", "", 0)
    client.run_slurm_command("echo a; squeue -h")
    (sent,) = execute_mock.call_args.args
    assert sent == (
        "{ export PATH='/opt/slurm bin':\"$PATH\" || true; } && echo a; squeue -h"
    )


def _run_after(setup: str, client_exec: MagicMock) -> None:
    """Run each command as ``execute_slurm_command`` chains it: ``<setup> && cmd``."""

    def run(cmd: str, **_kw: object) -> tuple[str, str, int]:
        proc = REAL_RUN(
            ["/bin/bash", "-c", f"{setup} && {cmd}"],
            capture_output=True,
            text=True,
            env={"PATH": "/usr/bin:/bin"},
            check=False,
        )
        return proc.stdout, proc.stderr, proc.returncode

    client_exec.side_effect = run


@pytest.mark.parametrize("slurm_path", ["/opt/slurm/bin", None])
def test_failed_setup_stops_the_command(slurm_path: str | None) -> None:
    """#300: the PATH prefix stays in the setup's ``&&`` chain, so a failed
    setup step (or unset loop) stops the command, as without the prefix."""
    client, execute_mock = _client(slurm_path)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    _run_after("false", execute_mock)
    out, _, rc = client.run_slurm_command("echo ran")
    assert rc == 1
    assert "ran" not in out


def test_read_only_path_does_not_stop_the_command() -> None:
    """A login profile's ``readonly PATH`` left the command running before
    the prefix joined the chain; it still does."""
    client, execute_mock = _client("/opt/slurm/bin")
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    _run_after("readonly PATH; true", execute_mock)
    out, _, rc = client.run_slurm_command("echo ran")
    assert rc == 0
    assert out == "ran\n"


def test_no_path_prefix_when_no_slurm_dir_is_known() -> None:
    client, execute_mock = _client(None)
    client._ensure_connected = MagicMock()  # type: ignore[method-assign]
    execute_mock.return_value = ("", "", 0)
    client.run_slurm_command("echo a; squeue -h")
    assert execute_mock.call_args.args == ("echo a; squeue -h",)


def test_squeue_reachable_only_through_the_discovered_dir_is_found(
    tmp_path: Path,
) -> None:
    slurm_bin = tmp_path / "slurm bin"
    slurm_bin.mkdir()
    shim = slurm_bin / "squeue"
    shim.write_text("#!/bin/sh\necho found-squeue\n")
    shim.chmod(0o755)
    base = tmp_path / "base"
    base.mkdir()
    (base / "echo").symlink_to(shutil.which("echo") or "/bin/echo")

    def run_with(slurm_path: str | None) -> tuple[str, str, int]:
        client, execute_mock = _client(slurm_path)
        client._ensure_connected = MagicMock()  # type: ignore[method-assign]
        _bash_runner(execute_mock, str(base))
        return client.run_slurm_command("echo start; squeue -h")

    out, _, rc = run_with(str(slurm_bin))
    assert rc == 0 and "found-squeue" in out
    _, _, rc = run_with(None)
    assert rc != 0  # without the prefix squeue is not on PATH


class TestRunControlInExecutor:
    """``run(..., control=...)``: submit under the control, stop on cancel."""

    @staticmethod
    def _client(status: object = "COMPLETED") -> tuple[SlurmSSHClient, MagicMock]:
        client = object.__new__(SlurmSSHClient)
        client._io_lock = threading.RLock()
        client._ensure_connected = MagicMock()  # type: ignore[method-assign]
        client._explicit_mounts = ()
        client._profile_name = "pyxis"
        client.submission_source = "mcp"
        client.callbacks = []
        client._record_job_submission = MagicMock()  # type: ignore[method-assign]
        client._record_completion_safe = MagicMock()  # type: ignore[method-assign]
        inner = MagicMock()
        inner.slurm.submit_sbatch_job.return_value = MagicMock(job_id="55")
        client._client = inner

        def query_states(job_ids: list[str], *, own_cluster: bool = False):
            from srunx.slurm.protocols import JobSnapshot, QueueAnswer

            (job_id,) = job_ids
            state = status(job_id) if callable(status) else str(status)
            return QueueAnswer(
                states={job_id: JobSnapshot(status=state)},
                squeue_answered=True,
                squeue_error=None,
                from_accounting=frozenset(),
            )

        client.query_states = query_states  # type: ignore[method-assign]
        return client, inner.slurm.submit_sbatch_job

    @staticmethod
    def _job():
        from srunx.domain import Job

        return Job(name="j", command=["echo", "hi"], log_dir="", work_dir="")

    @staticmethod
    def _control():
        from srunx.runtime.workflow.control import RunControl

        # A run id with no row: the DB check never reports a cancel.
        return RunControl(kind="workflow", run_id=999_999, db_poll_seconds=3600)

    def test_submission_and_record_happen_under_the_control(self) -> None:
        control = self._control()
        client, submit = self._client()
        held: list[bool] = []

        def probe(*_a, **_k):
            result: list[bool] = []
            t = threading.Thread(
                target=lambda: result.append(
                    control._submission_lock.acquire(blocking=False)  # noqa: SLF001
                )
            )
            t.start()
            t.join()
            if result[0]:
                control._submission_lock.release()  # noqa: SLF001
            held.append(not result[0])

        submit.side_effect = lambda *a, **k: (probe(), MagicMock(job_id="55"))[1]
        client._record_job_submission.side_effect = probe  # type: ignore[attr-defined]

        job = client.run(self._job(), control=control)

        assert job.job_id == "55"
        assert held == [True, True]
        assert control.submitted_ids == ("55",)

    def test_cancelled_before_submit_submits_nothing(self) -> None:
        from srunx.runtime.workflow.control import WorkflowCancelled

        control = self._control()
        control.request_cancel()
        client, submit = self._client()
        with pytest.raises(WorkflowCancelled):
            client.run(self._job(), control=control)
        submit.assert_not_called()

    def test_monitor_stops_within_one_poll_of_a_cancel(self) -> None:
        from srunx.runtime.workflow.control import WorkflowCancelled

        control = self._control()
        polled = threading.Event()

        def status(_job_id: str) -> str:
            polled.set()
            return "RUNNING"

        client, _ = self._client(status)
        outcome: list[BaseException | None] = []

        def worker() -> None:
            try:
                client.run(self._job(), control=control)
                outcome.append(None)
            except BaseException as exc:  # noqa: BLE001
                outcome.append(exc)

        t = threading.Thread(target=worker, daemon=True)
        t.start()
        assert polled.wait(5)
        control.request_cancel()
        t.join(5)  # far below the 10 s poll interval
        assert not t.is_alive()
        assert len(outcome) == 1 and isinstance(outcome[0], WorkflowCancelled)
        client._record_completion_safe.assert_not_called()  # type: ignore[attr-defined]

    def test_without_control_behaves_as_before(self) -> None:
        client, submit = self._client()
        job = client.run(self._job())
        assert job.job_id == "55"
        submit.assert_called_once()
