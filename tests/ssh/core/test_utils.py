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
                # the controller no longer holds the job
                return _squeue_answer(stderr=_INVALID_ID, exit=1)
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


def _squeue_answer(
    *rows: str,
    stdout_prefix: str = "",
    stderr: str = "",
    exit: int = 0,
    clusters: str = "",
    marker: bool = True,
    rc: int = 0,
) -> tuple[str, str, int]:
    """What the remote shell returns for the requeue check: squeue's rows
    (``srunx-state=<STATE>``), then the exit marker line the command prints
    after squeue (squeue's exit status and ``$SLURM_CLUSTERS``)."""
    stdout = stdout_prefix + "".join(f"srunx-state={s}\n" for s in rows)
    if marker:
        stdout += f"\nsrunx-squeue-exit={exit} srunx-clusters={clusters}\n"
    return stdout, stderr, rc


_INVALID_ID = "slurm_load_jobs error: Invalid job id specified\n"
_SQUEUE_HELP = 'Try "squeue --help" for more information'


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
                if isinstance(squeue, BaseException):
                    raise squeue
                assert isinstance(squeue, tuple)
                return squeue
            return "", "", 1

        return execute, calls

    def _state(self, sacct_state: str, squeue: object, **kw: str) -> str:
        execute, _calls = self._cluster(sacct_state, squeue, **kw)
        return query_slurm_job_state("123", execute, self._Log())

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    @pytest.mark.parametrize("current", ["PENDING", "REQUEUED", "RUNNING"])
    def test_requeued_job_keeps_the_controller_state(
        self, ended: str, current: str
    ) -> None:
        assert self._state(ended, _squeue_answer(current)) == current

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_job_the_controller_still_holds_as_ended(self, ended: str) -> None:
        assert self._state(ended, _squeue_answer(ended)) == ended

    def test_controller_end_state_wins_over_the_old_run(self) -> None:
        """The requeued run already finished: sacct still has the preempted
        run, the controller the new run's end."""
        assert self._state("PREEMPTED", _squeue_answer("COMPLETED")) == "COMPLETED"

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_job_gone_from_the_controller_has_ended(self, ended: str) -> None:
        """For one id squeue answers ``Invalid job id`` (exit 1) once the
        controller no longer holds the job (squeue.c ``_print_job``)."""
        answer = _squeue_answer(stderr=_INVALID_ID, exit=1)

        assert self._state(ended, answer) == ended

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_array_task_gone_from_the_controller_has_ended(self, ended: str) -> None:
        """Codex review: ``squeue -j 123_4`` loads the array by its parent id
        and filters the task out (squeue opts.c / print.c ``_filter_job``),
        so a task the controller purged while its siblings remain gets no
        row and exit 0, not ``Invalid job id``. A requeued task would still
        be listed (``-t all``), so the task has ended."""
        execute, _calls = self._cluster(ended, _squeue_answer(), sacct_id="123_4")

        assert query_slurm_job_state("123_4", execute, self._Log()) == ended

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_plain_id_with_no_row_is_not_an_end(self, ended: str) -> None:
        """Codex review: squeue answers an unknown plain id with ``Invalid
        job id``. Exit 0 with no row only comes from a partial answer: in a
        federation where two clusters hold local id 123, an RPC failure to
        the job's cluster leaves the other one's answer, whose 123 is
        filtered out (job_info.c ``_load_fed_jobs``). The job may be
        requeued or running there."""
        assert self._state(ended, _squeue_answer()) == "ERROR"

    @pytest.mark.parametrize(
        "squeue",
        [
            _squeue_answer(
                stderr="slurm_load_jobs error: Unable to contact slurm controller\n",
                exit=1,
            ),
            ("", "", 255),
            ("srunx-state=PENDING\n", "", 0),  # no exit marker: did not finish
            ("srunx-state=PREEMPTED\n", "", 0),  # an ended row, no exit marker
            ("", "", 0),  # nothing at all
            TimeoutError("SSH command timed out"),
        ],
        ids=[
            "controller-down",
            "ssh-failure",
            "no-exit-marker",
            "ended-row-no-exit-marker",
            "empty",
            "timeout",
        ],
    )
    def test_unconfirmed_end_is_not_an_end(self, squeue: object) -> None:
        """ERROR is not terminal: the monitor keeps polling (and its timeout
        reports the outcome unknown); it never resubmits."""
        assert self._state("PREEMPTED", squeue) == "ERROR"

    def test_active_row_wins_over_a_failed_exit(self) -> None:
        """A RUNNING row is never dropped because squeue exited 1."""
        answer = _squeue_answer("RUNNING", stderr=_INVALID_ID, exit=1)

        assert self._state("PREEMPTED", answer) == "RUNNING"

    def test_ended_rows_with_a_failed_exit_are_not_an_end(self) -> None:
        answer = _squeue_answer(
            "PREEMPTED", stderr="squeue: error: something broke\n", exit=1
        )

        assert self._state("PREEMPTED", answer) == "ERROR"

    def test_confirmation_command(self) -> None:
        """It starts with ``squeue`` so ``execute_slurm_command`` finds the
        binary, and the caller's environment setup drops SQUEUE_* / SACCT_*
        (``SlurmRemoteClient.get_job_status``). ``--local``: only this
        cluster answers, so in a federation a sibling cannot answer for the
        job (job_info.c ``_load_fed_jobs``: a failed RPC to the job's cluster
        left the siblings' answer, ``Invalid job id`` or a filtered-out
        same-numbered job). squeue's exit status and ``$SLURM_CLUSTERS``
        come back on a marker line after the rows."""
        execute, calls = self._cluster("NODE_FAIL", _squeue_answer("PENDING"))

        query_slurm_job_state("123", execute, self._Log())

        squeue_cmd = next(c for c in calls if "squeue" in c)
        assert squeue_cmd == (
            "squeue --local -h -j 123 -t all -o 'srunx-state=%T'; "
            "printf '\\nsrunx-squeue-exit=%s srunx-clusters=%s\\n' "
            '"$?" "${SLURM_CLUSTERS-}"'
        )
        assert "head" not in squeue_cmd
        # csh login shells expand ``!`` even inside single quotes.
        assert "!" not in squeue_cmd

    @pytest.mark.parametrize(
        "stderr",
        [
            # glibc, then older glibc (backtick), then musl (no dashes).
            "squeue: unrecognized option '--local'\n" + _SQUEUE_HELP,
            "squeue: unrecognized option `--local'\n" + _SQUEUE_HELP,
            "squeue: unrecognized option: local\n" + _SQUEUE_HELP,
            # A login file's stderr before squeue's: still not squeue's answer.
            _INVALID_ID + "\nsqueue: unrecognized option '--local'\n" + _SQUEUE_HELP,
        ],
    )
    def test_squeue_without_local_cannot_confirm(self, stderr: str) -> None:
        """Slurm before 17.11 has no ``--local``: squeue stops at the option
        (exit 1, before loading any job), so the controller was never asked.
        Never ``Invalid job id``, whatever else stderr holds."""
        execute, _calls = self._cluster(
            "PREEMPTED", _squeue_answer(stderr=stderr, exit=1)
        )
        log = self._Log()

        assert query_slurm_job_state("123", execute, log) == "ERROR"
        assert any("--local" in w for w in log.warnings), log.warnings

    @pytest.mark.parametrize(
        "login_stderr",
        [
            "squeue: unrecognized option '--foo'\n" + _SQUEUE_HELP,
            "squeue: unrecognized option `--foo'\n" + _SQUEUE_HELP,
            "squeue: unrecognized option: foo\n" + _SQUEUE_HELP,
            "squeue: unrecognized option '--locale'\n" + _SQUEUE_HELP,
            "squeue: unrecognized option: localhost\n" + _SQUEUE_HELP,
        ],
    )
    def test_login_file_rejecting_another_option_keeps_the_end(
        self, login_stderr: str
    ) -> None:
        """Codex review: a login file running squeue with an option it lacks
        prints a rejection and squeue's ``--help`` hint too. Only a rejection
        of ``--local`` is the check's own, so the real ``Invalid job id``
        after it still means the job is gone."""
        stderr = login_stderr + "\n" + _INVALID_ID
        execute, _calls = self._cluster(
            "PREEMPTED", _squeue_answer(stderr=stderr, exit=1)
        )

        assert query_slurm_job_state("123", execute, self._Log()) == "PREEMPTED"

    @pytest.mark.parametrize(
        "prefix",
        [
            "PENDING\n",
            "Welcome to the GPU cluster\n",
            "  srunx-state=PENDING  extra\n",
        ],
    )
    @pytest.mark.parametrize(
        ("job_id", "expected"), [("123", "ERROR"), ("123_4", "PREEMPTED")]
    )
    def test_login_profile_output_is_not_a_row(
        self, prefix: str, job_id: str, expected: str
    ) -> None:
        """Only a line ending in ``srunx-state=<STATE>`` is a row: profile
        output alone is no row, never a state (exit 0 with no row: ERROR for
        a plain id, a purged task for an array task)."""
        answer = _squeue_answer(stdout_prefix=prefix)
        execute, _calls = self._cluster("PREEMPTED", answer, sacct_id=job_id)

        assert query_slurm_job_state(job_id, execute, self._Log()) == expected

    @pytest.mark.parametrize("banner", ["banner:", "motd "])
    @pytest.mark.parametrize("sacct_id", ["123", "123_4"])
    def test_banner_glued_to_the_first_row(self, banner: str, sacct_id: str) -> None:
        """Codex review: a login file printing without a final newline glues
        its text to squeue's first row; the row still counts. Dropping it
        would read as "no row", which now means the job has ended."""
        answer = _squeue_answer("PENDING", stdout_prefix=banner)
        execute, _calls = self._cluster("PREEMPTED", answer, sacct_id=sacct_id)

        assert query_slurm_job_state(sacct_id, execute, self._Log()) == "PENDING"

    def test_profile_lines_around_the_rows_are_ignored(self) -> None:
        answer = _squeue_answer(
            "PENDING", stdout_prefix="Last login: today\n", clusters=""
        )

        assert self._state("PREEMPTED", answer) == "PENDING"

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
        state = self._state("NODE_FAIL", _squeue_answer(*rows), sacct_id="123_0")

        assert state == expected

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
        state = self._state("NODE_FAIL", _squeue_answer(*rows), sacct_id="123_0")

        assert state == expected

    def test_one_cluster_in_slurm_clusters_is_fine(self) -> None:
        answer = _squeue_answer("PENDING", clusters="gpu")

        assert self._state("PREEMPTED", answer) == "PENDING"

    @pytest.mark.parametrize("clusters", ["a,b", "all", "ALL", "All", "gpu,"])
    @pytest.mark.parametrize(
        "answer",
        [
            # requeued and running on a, no such id on b
            {"rows": ("RUNNING",), "stderr": _INVALID_ID, "exit": 1},
            # finished on a, an unrelated job with the same id runs on b
            {"rows": ("PREEMPTED", "RUNNING"), "stderr": "", "exit": 0},
            {"rows": (), "stderr": _INVALID_ID, "exit": 1},
        ],
        ids=["running-and-invalid", "two-jobs", "invalid-only"],
    )
    def test_several_clusters_cannot_confirm(self, clusters: str, answer: dict) -> None:
        """Codex review: ``-h`` hides squeue's ``CLUSTER:`` lines, so with
        ``SLURM_CLUSTERS`` naming several clusters (or ``all``) the rows may
        be another cluster's job with this id (scancel refuses this too)."""
        squeue = _squeue_answer(
            *answer["rows"],
            stderr=answer["stderr"],
            exit=answer["exit"],
            clusters=clusters,
        )

        assert self._state("PREEMPTED", squeue) == "ERROR"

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


class TestQueryEnvironmentFailure:
    """Reviewer: when the query environment cannot be prepared (a read-only
    SQUEUE_* / SACCT_* variable) no step ran; that is neither "job not
    found" nor a state, so the query raises instead of answering."""

    class _Log:
        def error(self, *args: object, **kwargs: object) -> None:
            pass

        def warning(self, *args: object, **kwargs: object) -> None:
            pass

    def test_raised_from_the_sacct_step(self) -> None:
        from srunx.common.exceptions import QueryEnvironmentError

        def execute(cmd: str) -> tuple[str, str, int]:
            raise QueryEnvironmentError("SQUEUE_STATES")

        with pytest.raises(QueryEnvironmentError) as info:
            query_slurm_job_state("123", execute, self._Log())
        assert info.value.variable == "SQUEUE_STATES"

    def test_raised_from_the_requeue_check(self) -> None:
        from srunx.common.exceptions import QueryEnvironmentError

        def execute(cmd: str) -> tuple[str, str, int]:
            if cmd.startswith("sacct"):
                return "123 PREEMPTED\n", "", 0
            raise QueryEnvironmentError("SACCT_FEDERATION")

        with pytest.raises(QueryEnvironmentError):
            query_slurm_job_state("123", execute, self._Log())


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
            _squeue_answer(
                stderr="slurm_load_jobs error: Unable to contact slurm controller\n",
                exit=1,
            )
        )

        assert query_slurm_job_state("123", execute, log) == "ERROR"

        (warning,) = log.warnings
        assert "cannot confirm job 123 has ended" in warning.lower()
        assert "sacct: PREEMPTED" in warning
        assert "Unable to contact slurm controller" in warning
        assert "not resubmitted" in warning
        assert "SRUNX_SSH_MONITOR_TIMEOUT" in warning

    def test_names_several_clusters(self, clock: list[float]) -> None:
        log = self._Log()
        execute = self._execute(_squeue_answer("RUNNING", clusters="a,b"))

        query_slurm_job_state("123", execute, log)

        (warning,) = log.warnings
        assert "SLURM_CLUSTERS=a,b" in warning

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

        query_slurm_job_state("123", self._execute(_squeue_answer("PENDING")), log)
        query_slurm_job_state(
            "123", self._execute(_squeue_answer(stderr=_INVALID_ID, exit=1)), log
        )

        assert log.warnings == []
