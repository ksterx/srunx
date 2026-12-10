"""Tests for srunx.ssh.core.utils shell-safety helpers."""

import re

import paramiko
import pytest

from srunx.ssh.core.utils import (
    configure_host_key_verification,
    query_slurm_job_state,
    quote_shell_path,
)


class TestQuoteShellPath:
    def test_absolute_path_quoted(self):
        assert quote_shell_path("/tmp/a b") == "'/tmp/a b'"

    def test_home_path_expands_but_is_injection_safe(self):
        # $HOME must expand remotely, but a $()/backtick in the suffix must not.
        out = quote_shell_path("~/logs/$(id)")
        assert out.startswith('"$HOME/"')
        # The dangerous part sits inside single quotes → not substituted.
        assert "'logs/$(id)'" in out

    def test_home_path_no_suffix(self):
        assert quote_shell_path("~/") == "\"$HOME/\"''"


class TestHostKeyVerification:
    def test_default_policy_is_reject(self, monkeypatch):
        monkeypatch.delenv("SRUNX_SSH_HOST_KEY_POLICY", raising=False)
        client = paramiko.SSHClient()
        configure_host_key_verification(client)
        assert isinstance(client._policy, paramiko.RejectPolicy)

    def test_accept_new_policy(self, monkeypatch):
        monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "accept-new")
        client = paramiko.SSHClient()
        configure_host_key_verification(client)
        assert isinstance(client._policy, paramiko.AutoAddPolicy)

    def test_warn_policy_opt_in(self, monkeypatch):
        monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "warn")
        client = paramiko.SSHClient()
        configure_host_key_verification(client)
        assert isinstance(client._policy, paramiko.WarningPolicy)


class TestKnownHostsOverride:
    """UserKnownHostsFile handling in configure_host_key_verification (#260)."""

    def test_accept_new_creates_missing_first_file(self, tmp_path, monkeypatch):
        from srunx.ssh.core.utils import configure_host_key_verification

        monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "accept-new")
        first = tmp_path / "missing_known_hosts"
        second = tmp_path / "second"
        second.write_text("")
        client = paramiko.SSHClient()
        configure_host_key_verification(client, [str(first), str(second)])

        key = paramiko.RSAKey.generate(2048)
        client._policy.missing_host_key(client, "compute.1", key)

        assert first.read_text() == f"compute.1 ssh-rsa {key.get_base64()}\n"
        assert (first.stat().st_mode & 0o777) == 0o600
        assert second.read_text() == ""
        assert client.get_host_keys().lookup("compute.1") is not None

    def test_unreadable_entry_is_skipped(self, tmp_path):
        from srunx.ssh.core.utils import configure_host_key_verification

        client = paramiko.SSHClient()
        configure_host_key_verification(client, [str(tmp_path)])  # a directory
        assert len(client.get_host_keys()) == 0

    def test_accept_new_appends_on_its_own_line(self, tmp_path, monkeypatch):
        from srunx.ssh.core.utils import configure_host_key_verification

        monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "accept-new")
        known = tmp_path / "known"
        old = paramiko.RSAKey.generate(2048)
        known.write_text(f"other ssh-rsa {old.get_base64()}")  # no trailing \\n
        client = paramiko.SSHClient()
        configure_host_key_verification(client, [str(known)])
        key = paramiko.RSAKey.generate(2048)
        client._policy.missing_host_key(client, "compute.1", key)

        reloaded = paramiko.HostKeys(str(known))
        assert reloaded.lookup("other") is not None
        assert reloaded.lookup("compute.1") is not None


class TestQuerySlurmJobStateIdValidation:
    def test_trailing_newline_rejected_before_any_command(self) -> None:
        calls: list[str] = []

        def execute(cmd: str) -> tuple[str, str, int]:
            calls.append(cmd)
            return "", "", 0

        class _Log:
            def error(self, *args: object, **kwargs: object) -> None:
                pass

        assert query_slurm_job_state("123\n", execute, _Log()) == "ERROR"
        assert calls == []


class TestQuerySlurmJobStateNames:
    """#291 review: sacct cuts a state longer than its column (10 characters
    by default) to ``OUT_OF_ME+``, which no caller recognises as ended."""

    @staticmethod
    def _sacct(row_state: str):
        calls: list[str] = []

        def execute(cmd: str) -> tuple[str, str, int]:
            calls.append(cmd)
            if cmd.startswith("sacct"):
                match = re.search(r"State%(\d+)", cmd)
                width = int(match.group(1)) if match else 10
                state = row_state
                if len(state) > width:
                    state = state[: width - 1] + "+"
                return f"     123 {state:>{width}} \n", "", 0
            if "squeue" in cmd:
                return "", "", 0  # the controller no longer holds the job
            return "", "", 1

        return execute, calls

    class _Log:
        def error(self, *args: object, **kwargs: object) -> None:
            pass

    @pytest.mark.parametrize(
        ("row_state", "expected"),
        [
            ("OUT_OF_MEMORY", "OUT_OF_MEMORY"),
            ("NODE_FAIL", "NODE_FAIL"),
            ("CANCELLED by 1000", "CANCELLED"),
            ("RUNNING", "RUNNING"),
        ],
    )
    def test_full_state_name(self, row_state: str, expected: str) -> None:
        execute, _calls = self._sacct(row_state)

        assert query_slurm_job_state("123", execute, self._Log()) == expected


class TestQuerySlurmJobStateRequeue:
    """#291 review: Slurm requeues a preempted job (PreemptMode=REQUEUE) or a
    NODE_FAIL / BOOT_FAIL job (JobRequeue=1) under the same id. Until the next
    run's record exists, sacct (no -D) shows the finished run's state, so the
    controller must confirm the job has really ended."""

    class _Log:
        def __init__(self) -> None:
            self.warnings: list[str] = []

        def error(self, *args: object, **kwargs: object) -> None:
            pass

        def warning(self, message: str, *args: object) -> None:
            self.warnings.append(message.format(*args))

    @pytest.fixture(autouse=True)
    def _no_earlier_warnings(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from srunx.ssh.core import utils

        monkeypatch.setattr(utils, "_unconfirmed_warned_at", {})

    @staticmethod
    def _cluster(sacct_state: str, squeue: object, *, sacct_id: str = "123"):
        calls: list[str] = []

        def execute(cmd: str) -> tuple[str, str, int]:
            calls.append(cmd)
            if cmd.startswith("sacct"):
                return f"{sacct_id}          {sacct_state} \n", "", 0
            if "squeue" in cmd:
                if isinstance(squeue, Exception):
                    raise squeue
                assert isinstance(squeue, tuple)
                return squeue
            return "", "", 1

        return execute, calls

    @staticmethod
    def _rows(*states: str) -> tuple[str, str, int]:
        return "".join(f"srunx-state={s}\n" for s in states), "", 0

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    @pytest.mark.parametrize("current", ["PENDING", "REQUEUED", "RUNNING"])
    def test_requeued_job_keeps_the_controller_state(
        self, ended: str, current: str
    ) -> None:
        execute, _calls = self._cluster(ended, self._rows(current))

        assert query_slurm_job_state("123", execute, self._Log()) == current

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_job_the_controller_still_holds_as_ended(self, ended: str) -> None:
        execute, _calls = self._cluster(ended, self._rows(ended))

        assert query_slurm_job_state("123", execute, self._Log()) == ended

    def test_controller_end_state_wins_over_the_old_run(self) -> None:
        """The requeued run already finished: sacct still has the preempted
        run, the controller the new run's end."""
        execute, _calls = self._cluster("PREEMPTED", self._rows("COMPLETED"))

        assert query_slurm_job_state("123", execute, self._Log()) == "COMPLETED"

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    @pytest.mark.parametrize(
        "squeue",
        [
            ("", "", 0),
            ("", "slurm_load_jobs error: Invalid job id specified\n", 1),
        ],
        ids=["no-row", "invalid-job-id"],
    )
    def test_job_gone_from_the_controller_has_ended(
        self, ended: str, squeue: tuple[str, str, int]
    ) -> None:
        execute, _calls = self._cluster(ended, squeue)

        assert query_slurm_job_state("123", execute, self._Log()) == ended

    @pytest.mark.parametrize(
        "squeue",
        [
            ("", "slurm_load_jobs error: Unable to contact slurm controller\n", 1),
            ("", "", 255),
            TimeoutError("SSH command timed out"),
        ],
        ids=["controller-down", "ssh-failure", "timeout"],
    )
    def test_unconfirmed_end_is_not_an_end(self, squeue: object) -> None:
        """ERROR is not terminal: the monitor keeps polling (and its timeout
        reports the outcome unknown); it never resubmits."""
        execute, _calls = self._cluster("PREEMPTED", squeue)

        assert query_slurm_job_state("123", execute, self._Log()) == "ERROR"

    def test_confirmation_command(self) -> None:
        """It starts with ``squeue`` so ``execute_slurm_command`` finds the
        binary, and the caller's environment setup drops SQUEUE_* / SACCT_*
        (``SlurmRemoteClient.get_job_status``)."""
        execute, calls = self._cluster("NODE_FAIL", self._rows("PENDING"))

        query_slurm_job_state("123", execute, self._Log())

        squeue_cmd = next(c for c in calls if "squeue" in c)
        # No pipe: squeue's own exit code must stay visible.
        assert squeue_cmd == "squeue -h -j 123 -t all -o 'srunx-state=%T'"

    @pytest.mark.parametrize(
        "stdout",
        [
            "PENDING\n",
            "Welcome to the GPU cluster\n",
            "  srunx-state=PENDING  extra\n",
            "motd srunx-state=PENDING\n",
        ],
    )
    def test_login_profile_output_is_not_a_state(self, stdout: str) -> None:
        """Only whole ``srunx-state=<STATE>`` lines are squeue's rows; a job
        with none of them is gone from the controller."""
        execute, _calls = self._cluster("PREEMPTED", (stdout, "", 0))

        assert query_slurm_job_state("123", execute, self._Log()) == "PREEMPTED"

    def test_profile_lines_around_the_rows_are_ignored(self) -> None:
        execute, _calls = self._cluster(
            "PREEMPTED",
            ("Last login: today\nsrunx-state=PENDING\nbye\n", "", 0),
        )

        assert query_slurm_job_state("123", execute, self._Log()) == "PENDING"

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            (("NODE_FAIL", "PENDING"), "PENDING"),
            (("PREEMPTED", "COMPLETED", "RUNNING"), "RUNNING"),
            (("COMPLETED", "REQUEUED"), "REQUEUED"),
        ],
    )
    def test_array_with_an_active_task_is_not_ended(
        self, rows: tuple[str, ...], expected: str
    ) -> None:
        """Codex review: for the array's own id squeue lists one row per
        task; a requeued task means the array has not ended, whatever the
        first row says."""
        execute, _calls = self._cluster(
            "NODE_FAIL", self._rows(*rows), sacct_id="123_0"
        )

        assert query_slurm_job_state("123", execute, self._Log()) == expected

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            (("COMPLETED", "NODE_FAIL"), "NODE_FAIL"),
            (("PREEMPTED", "CANCELLED", "COMPLETED"), "PREEMPTED"),
            (("COMPLETED", "COMPLETED"), "COMPLETED"),
        ],
    )
    def test_array_with_every_task_ended_takes_the_most_severe(
        self, rows: tuple[str, ...], expected: str
    ) -> None:
        """Same order as the array parent state (``SEVERITY``)."""
        execute, _calls = self._cluster(
            "NODE_FAIL", self._rows(*rows), sacct_id="123_0"
        )

        assert query_slurm_job_state("123", execute, self._Log()) == expected

    def test_one_cluster_header_is_fine(self) -> None:
        execute, _calls = self._cluster(
            "PREEMPTED", ("CLUSTER: gpu\nsrunx-state=PENDING\n", "", 0)
        )

        assert query_slurm_job_state("123", execute, self._Log()) == "PENDING"

    def test_several_clusters_cannot_confirm(self) -> None:
        """SLURM_CLUSTERS naming several clusters: the rows may belong to
        another cluster's job with the same id (scancel refuses this too)."""
        execute, _calls = self._cluster(
            "PREEMPTED",
            (
                "CLUSTER: a\nsrunx-state=PREEMPTED\nCLUSTER: b\n"
                "srunx-state=COMPLETED\n",
                "",
                0,
            ),
        )

        assert query_slurm_job_state("123", execute, self._Log()) == "ERROR"

    @pytest.mark.parametrize("ended", ["OUT_OF_MEMORY", "DEADLINE", "FAILED"])
    def test_other_end_states_need_no_confirmation(self, ended: str) -> None:
        execute, calls = self._cluster(ended, AssertionError("not asked"))

        assert query_slurm_job_state("123", execute, self._Log()) == ended
        assert len(calls) == 1

    def test_end_states_match_the_array_parent_order(self) -> None:
        """ssh/ may not import slurm/, so the order is kept here too."""
        from srunx.slurm.array_state import SEVERITY, TERMINAL_STATES
        from srunx.ssh.core import utils

        assert utils._END_STATES_BY_SEVERITY == SEVERITY
        assert frozenset(utils._END_STATES_BY_SEVERITY) == TERMINAL_STATES


class TestUnconfirmedEndWarning:
    """Reviewer: an end the controller never confirms keeps the monitor
    polling silently; warn, at most once every 5 minutes per job."""

    class _Log:
        def __init__(self) -> None:
            self.warnings: list[str] = []

        def error(self, *args: object, **kwargs: object) -> None:
            pass

        def warning(self, message: str, *args: object) -> None:
            self.warnings.append(message.format(*args))

    @pytest.fixture
    def clock(self, monkeypatch: pytest.MonkeyPatch) -> list[float]:
        from srunx.ssh.core import utils

        now = [1000.0]
        monkeypatch.setattr(utils, "_unconfirmed_warned_at", {})
        monkeypatch.setattr(utils, "monotonic", lambda: now[0])
        return now

    @staticmethod
    def _execute(squeue: object):
        def execute(cmd: str) -> tuple[str, str, int]:
            if cmd.startswith("sacct"):
                return "123 PREEMPTED\n", "", 0
            if isinstance(squeue, Exception):
                raise squeue
            assert isinstance(squeue, tuple)
            return squeue

        return execute

    def test_names_the_job_and_what_happens(self, clock: list[float]) -> None:
        log = self._Log()
        execute = self._execute(
            ("", "slurm_load_jobs error: Unable to contact slurm controller\n", 1)
        )

        assert query_slurm_job_state("123", execute, log) == "ERROR"

        (warning,) = log.warnings
        assert "cannot confirm job 123 has ended" in warning.lower()
        assert "sacct: PREEMPTED" in warning
        assert "Unable to contact slurm controller" in warning
        assert "not resubmitted" in warning
        assert "SRUNX_SSH_MONITOR_TIMEOUT" in warning

    def test_at_most_once_every_five_minutes_per_job(self, clock: list[float]) -> None:
        log = self._Log()
        execute = self._execute(TimeoutError("SSH command timed out"))

        for _ in range(3):
            query_slurm_job_state("123", execute, log)
            clock[0] += 60
        assert len(log.warnings) == 1

        clock[0] += 120  # 300 s since the first warning
        query_slurm_job_state("123", execute, log)
        assert len(log.warnings) == 2
        assert "SSH command timed out" in log.warnings[1]

    def test_each_job_gets_its_own_warning(self, clock: list[float]) -> None:
        log = self._Log()

        def execute(cmd: str) -> tuple[str, str, int]:
            if cmd.startswith("sacct"):
                job = cmd.split()[2]
                return f"{job} NODE_FAIL\n", "", 0
            return "", "", 255

        query_slurm_job_state("123", execute, log)
        query_slurm_job_state("124", execute, log)

        assert len(log.warnings) == 2
        assert "124" in log.warnings[1]

    def test_answered_confirmation_does_not_warn(self, clock: list[float]) -> None:
        log = self._Log()

        query_slurm_job_state(
            "123", self._execute(("srunx-state=PENDING\n", "", 0)), log
        )
        query_slurm_job_state("123", self._execute(("", "", 0)), log)

        assert log.warnings == []
