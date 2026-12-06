"""Tests for srunx.ssh.core.utils shell-safety helpers."""

import paramiko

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
