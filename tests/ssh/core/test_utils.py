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
        def error(self, *args: object, **kwargs: object) -> None:
            pass

    @staticmethod
    def _cluster(sacct_state: str, squeue: object):
        calls: list[str] = []

        def execute(cmd: str) -> tuple[str, str, int]:
            calls.append(cmd)
            if cmd.startswith("sacct"):
                return f"123          {sacct_state} \n", "", 0
            if "squeue" in cmd:
                if isinstance(squeue, Exception):
                    raise squeue
                assert isinstance(squeue, tuple)
                return squeue
            return "", "", 1

        return execute, calls

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    @pytest.mark.parametrize("current", ["PENDING", "REQUEUED", "RUNNING"])
    def test_requeued_job_keeps_the_controller_state(
        self, ended: str, current: str
    ) -> None:
        execute, _calls = self._cluster(ended, (f"{current}\n", "", 0))

        assert query_slurm_job_state("123", execute, self._Log()) == current

    @pytest.mark.parametrize("ended", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
    def test_job_the_controller_still_holds_as_ended(self, ended: str) -> None:
        execute, _calls = self._cluster(ended, (f"{ended}\n", "", 0))

        assert query_slurm_job_state("123", execute, self._Log()) == ended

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

    def test_confirmation_cannot_be_hidden_by_squeue_variables(self) -> None:
        execute, calls = self._cluster("NODE_FAIL", ("PENDING\n", "", 0))

        query_slurm_job_state("123", execute, self._Log(), slurm_path="/opt/slurm/bin")

        squeue_cmd = next(c for c in calls if "squeue" in c)
        assert "-t all" in squeue_cmd and "-j 123" in squeue_cmd
        assert "-h" in squeue_cmd and "-o %T" in squeue_cmd
        assert "head" not in squeue_cmd  # its exit code must stay visible
        # Every inherited SQUEUE_* (SQUEUE_STATES, SQUEUE_USERS, ...) is
        # dropped before squeue runs, which is found by its full path.
        cleanup, _, rest = squeue_cmd.partition("/opt/slurm/bin/squeue ")
        assert "SQUEUE_*" in cleanup and "unset" in cleanup and rest

    def test_controller_header_line_is_skipped(self) -> None:
        execute, _calls = self._cluster("PREEMPTED", ("CLUSTER: gpu\nPENDING\n", "", 0))

        assert query_slurm_job_state("123", execute, self._Log()) == "PENDING"

    @pytest.mark.parametrize("ended", ["OUT_OF_MEMORY", "DEADLINE", "FAILED"])
    def test_other_end_states_need_no_confirmation(self, ended: str) -> None:
        execute, calls = self._cluster(ended, AssertionError("not asked"))

        assert query_slurm_job_state("123", execute, self._Log()) == ended
        assert len(calls) == 1
