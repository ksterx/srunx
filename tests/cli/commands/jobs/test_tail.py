"""Tests for ``srunx tail`` — one-shot and ``--follow``, local and SSH.

Both transports go through ``job_ops.tail_log_incremental`` (#272); the
log lookup itself is tested in ``tests/slurm/test_logs.py`` and the
client tests.
"""

from __future__ import annotations

from typing import Literal
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.slurm.protocols import JobSnapshot, LogChunk


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


def _chunk(stdout: str, stderr: str, *, out_off: int, err_off: int) -> LogChunk:
    return LogChunk(
        stdout=stdout,
        stderr=stderr,
        stdout_offset=out_off,
        stderr_offset=err_off,
    )


class TestTailFollowValidation:
    def test_rejects_non_positive_interval(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["tail", "12345", "--follow", "--interval", "0"])
        assert result.exit_code != 0
        combined = result.stdout + (result.stderr or "")
        assert "positive" in combined.lower()


class TestTailFollowSsh:
    """``--follow`` over SSH must poll ``tail_log_incremental`` with the
    offset returned by the previous chunk and keep streaming until
    Ctrl+C — same structural pattern as ``squeue -i``.
    """

    def _fake_handle(self, job_ops: MagicMock):
        from srunx.transport.registry import TransportHandle

        return TransportHandle(
            scheduler_key="ssh:dgx",
            profile_name="dgx",
            transport_type="ssh",
            job_ops=job_ops,
            queue_client=job_ops,
            executor_factory=MagicMock(),
            submission_context=None,
        )

    def test_poll_loop_advances_offsets_and_prints_new_chunks(
        self, runner: CliRunner
    ) -> None:
        """Each tick's offset must flow into the next ``tail_log_incremental``
        call so we never re-read already-printed bytes.
        """
        chunks = [
            _chunk("first\n", "", out_off=6, err_off=0),
            _chunk("second\n", "warn\n", out_off=13, err_off=5),
            _chunk("", "", out_off=13, err_off=5),
        ]
        call_args: list[tuple[int, int]] = []

        def fake_tail(
            job_id: str,
            out_off: int,
            err_off: int,
            *,
            last_n: int | None = None,
            job_name: str | None = None,
        ) -> LogChunk:
            call_args.append((out_off, err_off))
            return (
                chunks.pop(0)
                if chunks
                else _chunk("", "", out_off=out_off, err_off=err_off)
            )

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = fake_tail

        sleep_calls = {"n": 0}

        def fake_sleep(_seconds: float) -> None:
            sleep_calls["n"] += 1
            # Let the loop run through all three canned chunks then abort.
            if sleep_calls["n"] >= 3:
                raise KeyboardInterrupt

        with (
            patch(
                "srunx.transport.registry._build_ssh_handle",
                return_value=(self._fake_handle(job_ops), None),
            ),
            patch("time.sleep", fake_sleep),
        ):
            result = runner.invoke(
                app,
                ["tail", "12345", "--follow", "--interval", "0.01", "--cluster", "dgx"],
            )

        assert result.exit_code == 0, result.stdout + (result.stderr or "")
        # First call at offset (0, 0); then (6, 0) from chunk 1; then (13, 5) from chunk 2.
        assert call_args[:3] == [(0, 0), (6, 0), (13, 5)]
        assert "first" in result.stdout
        assert "second" in result.stdout

    def test_last_flag_forwarded_as_last_n_on_initial_call(
        self, runner: CliRunner
    ) -> None:
        """``--last N`` must reach the adapter as ``last_n=N`` on the
        *initial* poll so the remote runs ``tail -n N`` and only the
        tail ships over SSH. Subsequent ticks must NOT pass ``last_n``
        (the follow loop is already incrementing offsets).
        """
        seen_last_n: list[int | None] = []

        def fake_tail(
            job_id: str,
            out_off: int,
            err_off: int,
            *,
            last_n: int | None = None,
            job_name: str | None = None,
        ) -> LogChunk:
            seen_last_n.append(last_n)
            return _chunk("tail\n", "", out_off=5, err_off=0)

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = fake_tail

        tick = {"n": 0}

        def fake_sleep(_seconds: float) -> None:
            tick["n"] += 1
            if tick["n"] >= 2:
                raise KeyboardInterrupt

        with (
            patch(
                "srunx.transport.registry._build_ssh_handle",
                return_value=(self._fake_handle(job_ops), None),
            ),
            patch("time.sleep", fake_sleep),
        ):
            result = runner.invoke(
                app,
                [
                    "tail",
                    "12345",
                    "--follow",
                    "--interval",
                    "0.01",
                    "--cluster",
                    "dgx",
                    "--last",
                    "50",
                ],
            )

        assert result.exit_code == 0
        # Initial call gets last_n=50; every subsequent call gets None
        # so the adapter falls back to pure-offset delta reads.
        assert seen_last_n[0] == 50
        assert all(x is None for x in seen_last_n[1:])

    def test_non_follow_one_shot_forwards_last_n(self, runner: CliRunner) -> None:
        """``srunx tail 123 --last 50 --profile X`` (no --follow) must
        push ``last_n=50`` into the single SSH call so the remote
        ships only the tail."""
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk(
            "only tail lines\n", "", out_off=100, err_off=0
        )
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(self._fake_handle(job_ops), None),
        ):
            result = runner.invoke(
                app,
                ["tail", "12345", "--cluster", "dgx", "--last", "50"],
            )
        assert result.exit_code == 0
        job_ops.tail_log_incremental.assert_called_once_with(
            "12345", 0, 0, last_n=50, job_name=None
        )

    def test_default_last_is_ten_not_full_log(self, runner: CliRunner) -> None:
        """``srunx tail <id> --profile X`` with no ``--last`` and no
        ``--all`` must default to 10 lines — matches native ``tail``
        and prevents an accidental multi-GB SSH download.
        """
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk("", "", out_off=0, err_off=0)
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(self._fake_handle(job_ops), None),
        ):
            result = runner.invoke(app, ["tail", "12345", "--cluster", "dgx"])
        assert result.exit_code == 0
        job_ops.tail_log_incremental.assert_called_once_with(
            "12345", 0, 0, last_n=10, job_name=None
        )

    def test_all_flag_dumps_full_log(self, runner: CliRunner) -> None:
        """``--all`` overrides ``--last`` and passes ``last_n=None`` to
        the adapter, which falls through to the legacy ``cat`` path."""
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk(
            "everything\n", "", out_off=11, err_off=0
        )
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(self._fake_handle(job_ops), None),
        ):
            result = runner.invoke(app, ["tail", "12345", "--cluster", "dgx", "--all"])
        assert result.exit_code == 0
        job_ops.tail_log_incremental.assert_called_once_with(
            "12345", 0, 0, last_n=None, job_name=None
        )

    def test_zero_last_rejected_unless_all(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["tail", "12345", "--last", "0"])
        assert result.exit_code != 0
        combined = result.stdout + (result.stderr or "")
        assert "positive" in combined.lower() or "--all" in combined

    def test_transient_poll_failure_does_not_kill_loop(self, runner: CliRunner) -> None:
        """An exception from ``tail_log_incremental`` mid-loop must
        surface as a dim notice and the next tick must still run.
        Matches the error-tolerance contract of ``_run_squeue_live``.
        """
        first = _chunk("hello\n", "", out_off=6, err_off=0)
        recovered = _chunk("world\n", "", out_off=12, err_off=0)
        side_effects: list = [first, RuntimeError("ssh hiccup"), recovered]

        def fake_tail(*_a, **_kw) -> LogChunk:
            item = side_effects.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = fake_tail

        tick = {"n": 0}

        def fake_sleep(_seconds: float) -> None:
            tick["n"] += 1
            # Stop after we've seen the post-error recovery chunk.
            if tick["n"] >= 3:
                raise KeyboardInterrupt

        with (
            patch(
                "srunx.transport.registry._build_ssh_handle",
                return_value=(self._fake_handle(job_ops), None),
            ),
            patch("time.sleep", fake_sleep),
        ):
            result = runner.invoke(
                app,
                ["tail", "12345", "--follow", "--interval", "0.01", "--cluster", "dgx"],
            )

        assert result.exit_code == 0
        # Both pre-error and post-error chunks reach stdout.
        assert "hello" in result.stdout
        assert "world" in result.stdout


class TestStringJobIds:
    """Array task ids reach the job ops as strings (REQ-F1, AC-F6)."""

    def _handle(self, job_ops: MagicMock):
        from srunx.transport.registry import TransportHandle

        return TransportHandle(
            scheduler_key="ssh:dgx",
            profile_name="dgx",
            transport_type="ssh",
            job_ops=job_ops,
            queue_client=job_ops,
            executor_factory=MagicMock(),
            submission_context=None,
        )

    def test_tail_passes_array_task_id(self, runner: CliRunner) -> None:
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk("", "", out_off=0, err_off=0)
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(self._handle(job_ops), None),
        ):
            result = runner.invoke(app, ["tail", "123_4", "--cluster", "dgx"])
        assert result.exit_code == 0, result.stdout + (result.stderr or "")
        job_ops.tail_log_incremental.assert_called_once_with(
            "123_4", 0, 0, last_n=10, job_name=None
        )

    def test_malformed_id_exits_2(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["tail", "12a"])
        assert result.exit_code == 2


# --- one path for both transports (#272) -----------------------------------


def _handle(job_ops, transport: Literal["local", "ssh"] = "ssh"):
    from srunx.transport.registry import TransportHandle

    return TransportHandle(
        scheduler_key="local" if transport == "local" else "ssh:dgx",
        profile_name=None if transport == "local" else "dgx",
        transport_type=transport,
        job_ops=job_ops,
        queue_client=job_ops,
        executor_factory=MagicMock(),
        submission_context=None,
    )


def _patched(job_ops, transport: str):
    if transport == "local":
        return patch(
            "srunx.transport.registry._build_local_handle",
            lambda *a, **k: _handle(job_ops, "local"),
        )
    return patch(
        "srunx.transport.registry._build_ssh_handle",
        return_value=(_handle(job_ops), None),
    )


def _args(transport: str, *extra: str) -> list[str]:
    cluster = "local" if transport == "local" else "dgx"
    return ["tail", "12345", "--cluster", cluster, *extra]


@pytest.mark.parametrize("transport", ["local", "ssh"])
class TestOnePathForBothTransports:
    def test_one_shot_goes_through_job_ops(
        self, runner: CliRunner, transport: str
    ) -> None:
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk(
            "out\n", "err\n", out_off=4, err_off=4
        )
        with _patched(job_ops, transport):
            result = runner.invoke(app, _args(transport, "--name", "train"))
        assert result.exit_code == 0, result.output
        assert result.stdout == "out\n"
        assert "err\n" in result.stderr
        job_ops.tail_log_incremental.assert_called_once_with(
            "12345", 0, 0, last_n=10, job_name="train"
        )

    def test_no_log_exits_1_with_one_line(
        self, runner: CliRunner, transport: str
    ) -> None:
        from srunx.slurm.logs import LogNotFoundError

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = LogNotFoundError(
            "12345", ["scontrol: no record", "pattern: no match in /home/me"]
        )
        with _patched(job_ops, transport):
            result = runner.invoke(app, _args(transport))
        assert result.exit_code == 1
        assert result.stdout == ""
        lines = [line for line in result.stderr.splitlines() if "12345" in line]
        assert len(lines) == 1, result.stderr
        assert lines[0].startswith("No log found for job 12345")
        assert "pattern: no match in /home/me" in lines[0]

    def test_unreadable_log_exits_1(self, runner: CliRunner, transport: str) -> None:
        from srunx.slurm.logs import LogUnreadableError

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = LogUnreadableError(
            "/w/o.out", "Permission denied"
        )
        with _patched(job_ops, transport):
            result = runner.invoke(app, _args(transport))
        assert result.exit_code == 1
        assert "Cannot read log file /w/o.out: Permission denied" in result.stderr

    def test_follow_repeats_a_notice_once(
        self, runner: CliRunner, transport: str
    ) -> None:
        from srunx.slurm.logs import LogNotFoundError

        missing = LogNotFoundError("12345", ["scontrol: no record"])
        answers: list = [
            missing,
            missing,
            missing,
            _chunk("up\n", "", out_off=3, err_off=0),
        ]

        def fake_tail(*_a, **_kw) -> LogChunk:
            item = answers.pop(0) if answers else _chunk("", "", out_off=3, err_off=0)
            if isinstance(item, Exception):
                raise item
            return item

        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = fake_tail
        job_ops.status.return_value.status.value = "RUNNING"
        ticks = {"n": 0}

        def fake_sleep(_seconds: float) -> None:
            ticks["n"] += 1
            if ticks["n"] >= 4:
                raise KeyboardInterrupt

        with _patched(job_ops, transport), patch("time.sleep", fake_sleep):
            result = runner.invoke(app, _args(transport, "--follow"))
        assert result.exit_code == 0, result.output
        assert result.stderr.count("log not yet available") == 1
        assert "up\n" in result.stdout


@pytest.mark.parametrize("transport", ["local", "ssh"])
def test_follow_says_when_the_log_was_rewritten(
    runner: CliRunner, transport: str
) -> None:
    """A requeued job rewrites its log: the new content follows a notice."""
    restarted = LogChunk(
        stdout="again\n", stderr="", stdout_offset=6, stderr_offset=0, restarted=True
    )
    answers = [_chunk("A" * 100, "", out_off=100, err_off=0), restarted]
    job_ops = MagicMock()
    job_ops.tail_log_incremental.side_effect = lambda *a, **k: (
        answers.pop(0) if answers else _chunk("", "", out_off=6, err_off=0)
    )
    job_ops.status.return_value.status.value = "RUNNING"
    ticks = {"n": 0}

    def fake_sleep(_seconds: float) -> None:
        ticks["n"] += 1
        if ticks["n"] >= 3:
            raise KeyboardInterrupt

    with _patched(job_ops, transport), patch("time.sleep", fake_sleep):
        result = runner.invoke(app, _args(transport, "--follow"))
    assert result.exit_code == 0, result.output
    assert result.stdout.endswith("again\n")
    assert result.stderr.count("log file was rewritten") == 1


@pytest.mark.parametrize("transport", ["local", "ssh"])
def test_follow_reads_forward_after_the_offsets_return_to_zero(
    runner: CliRunner, transport: str
) -> None:
    """A poll that gave up on a log cut twice (or found it empty) returns
    offset 0; later polls read the new log forward from its start, never as
    a new tail read, so lines written in between are not skipped."""
    gave_up = LogChunk(
        stdout="", stderr="", stdout_offset=0, stderr_offset=0, restarted=True
    )
    answers = [_chunk("A" * 100, "", out_off=100, err_off=0), gave_up]
    job_ops = MagicMock()
    job_ops.tail_log_incremental.side_effect = lambda *a, **k: (
        answers.pop(0) if answers else _chunk("", "", out_off=0, err_off=0)
    )
    job_ops.status.return_value.status.value = "RUNNING"
    ticks = {"n": 0}

    def fake_sleep(_seconds: float) -> None:
        ticks["n"] += 1
        if ticks["n"] >= 3:
            raise KeyboardInterrupt

    with _patched(job_ops, transport), patch("time.sleep", fake_sleep):
        result = runner.invoke(app, _args(transport, "--follow"))
    assert result.exit_code == 0, result.output
    calls = job_ops.tail_log_incremental.call_args_list
    assert len(calls) == 3
    assert calls[0].kwargs["last_n"] is not None  # the first read is a tail read
    assert calls[2].args == ("12345", 0, 0)
    assert calls[2].kwargs["last_n"] is None


class TestFollowEnd:
    def test_local_follow_stops_when_the_job_ends(self, runner: CliRunner) -> None:
        job_ops = MagicMock()
        job_ops.tail_log_incremental.side_effect = [
            _chunk("first\n", "", out_off=6, err_off=0),
            _chunk("", "", out_off=6, err_off=0),
            _chunk("last\n", "", out_off=11, err_off=0),
        ]
        job_ops.queue_by_ids.return_value = {"12345": JobSnapshot(status="COMPLETED")}
        with (
            _patched(job_ops, "local"),
            patch("time.sleep", lambda _s: None),
        ):
            result = runner.invoke(app, _args("local", "--follow"))
        assert result.exit_code == 0, result.output
        # The bytes written just before the job ended are still printed.
        assert result.stdout == "first\nlast\n"
        assert "COMPLETED" in result.stderr
        job_ops.queue_by_ids.assert_called_once_with(["12345"])
        job_ops.status.assert_not_called()

    def test_local_follow_asks_status_when_the_queue_has_no_answer(
        self, runner: CliRunner
    ) -> None:
        from srunx.common.exceptions import JobNotFoundError

        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk("", "", out_off=0, err_off=0)
        job_ops.queue_by_ids.return_value = {}
        job_ops.status.side_effect = JobNotFoundError("Job 12345 not found")
        with _patched(job_ops, "local"), patch("time.sleep", lambda _s: None):
            result = runner.invoke(app, _args("local", "--follow"))
        assert result.exit_code == 0, result.output
        assert "no longer known to SLURM" in result.stderr
        job_ops.status.assert_called_once_with("12345")

    def test_local_follow_uses_the_interval(self, runner: CliRunner) -> None:
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk("", "", out_off=0, err_off=0)
        job_ops.queue_by_ids.side_effect = [
            {"12345": JobSnapshot(status="RUNNING")},
            {"12345": JobSnapshot(status="FAILED")},
        ]
        slept: list[float] = []
        with _patched(job_ops, "local"), patch("time.sleep", slept.append):
            result = runner.invoke(
                app, _args("local", "--follow", "--interval", "0.25")
            )
        assert result.exit_code == 0, result.output
        assert slept == [0.25]

    @pytest.mark.parametrize("end_state", ["NODE_FAIL", "BOOT_FAIL", "DEADLINE"])
    def test_local_follow_stops_at_an_end_state_status_cannot_name(
        self, runner: CliRunner, end_state: str
    ) -> None:
        """#298: the local client's ``status()`` answers UNKNOWN for end
        states JobStatus has no member for; SLURM's own state still ends it,
        read once (squeue, then sacct) per check."""
        import subprocess

        from srunx.slurm.clients.local import LocalClient

        commands: list[str] = []

        def cluster(cmd: list[str], **_kw: object) -> subprocess.CompletedProcess:
            commands.append(cmd[0])
            if cmd[0] == "squeue":
                return subprocess.CompletedProcess(
                    cmd, 1, "", "slurm_load_jobs error: Invalid job id specified"
                )
            assert cmd[0] == "sacct", cmd
            if "JobID,JobName,State" in cmd:  # get_job_status
                return subprocess.CompletedProcess(cmd, 0, f"12345|x|{end_state}\n", "")
            row = f"12345|{end_state}|N/A|N/A|0:10|n1|1:0|x\n"
            return subprocess.CompletedProcess(cmd, 0, row, "")

        ticks: list[float] = []

        def sleep(seconds: float) -> None:
            ticks.append(seconds)
            if len(ticks) > 3:
                raise KeyboardInterrupt  # still following: the test fails below

        job_ops = LocalClient()
        with (
            patch.object(
                job_ops,
                "tail_log_incremental",
                return_value=_chunk("", "", out_off=0, err_off=0),
            ),
            patch("srunx.slurm.clients.local.subprocess.run", side_effect=cluster),
            _patched(job_ops, "local"),
            patch("time.sleep", sleep),
        ):
            result = runner.invoke(app, _args("local", "--follow"))

        assert result.exit_code == 0, result.output
        assert f"finished: {end_state}" in result.stderr
        assert ticks == []
        assert commands == ["squeue", "sacct"]

    def test_ssh_follow_does_not_stop_at_job_end(self, runner: CliRunner) -> None:
        job_ops = MagicMock()
        job_ops.tail_log_incremental.return_value = _chunk("", "", out_off=0, err_off=0)
        ticks = {"n": 0}

        def fake_sleep(_seconds: float) -> None:
            ticks["n"] += 1
            if ticks["n"] >= 3:
                raise KeyboardInterrupt

        with _patched(job_ops, "ssh"), patch("time.sleep", fake_sleep):
            result = runner.invoke(app, _args("ssh", "--follow"))
        assert result.exit_code == 0
        job_ops.status.assert_not_called()


class TestArrayTaskLogEndToEnd:
    """``srunx tail 123_4`` finds ``slurm-%A_%a.out`` on either transport."""

    @staticmethod
    def _answers(tmp_path):
        import subprocess

        def slurm(argv, *, unset_env_prefixes=()):
            if argv[0] == "scontrol" and argv[-1] == "123_4":
                return (
                    "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=arr\n"
                    f"   WorkDir={tmp_path}\n"
                    f"   StdOut={tmp_path}/slurm-%A_%a.out\n"
                    f"   StdErr={tmp_path}/slurm-%A_%a.out\n",
                    "",
                    0,
                )
            if argv[0] in {"scontrol", "squeue", "sacct"}:
                return "", "", 1
            p = subprocess.Popen(
                list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            out, err = p.communicate()
            return out, err, p.returncode

        (tmp_path / "slurm-123_4.out").write_text("".join(f"l{i}\n" for i in range(20)))
        return slurm

    def test_local(self, runner: CliRunner, tmp_path, monkeypatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients.local.run_local_argv", self._answers(tmp_path)
        )
        result = runner.invoke(app, ["tail", "123_4", "--cluster", "local", "-n", "2"])
        assert result.exit_code == 0, result.output
        assert result.stdout == "l18\nl19\n"

    def test_ssh(self, runner: CliRunner, tmp_path, monkeypatch) -> None:
        import shlex

        from srunx.slurm.clients.ssh import SlurmSSHClient

        answers = self._answers(tmp_path)
        adapter = SlurmSSHClient(hostname="h", username="me")
        monkeypatch.setattr(
            adapter,
            "run_slurm_command",
            lambda cmd, *, timeout=None, unset_env_prefixes=(): answers(
                shlex.split(cmd)
            ),
        )
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_handle(adapter), None),
        ):
            result = runner.invoke(
                app, ["tail", "123_4", "--cluster", "dgx", "-n", "2"]
            )
        assert result.exit_code == 0, result.output
        assert result.stdout == "l18\nl19\n"
