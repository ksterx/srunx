"""Tests for SlurmSSHClient connection resolution (srunx.slurm.clients.ssh)."""

from __future__ import annotations

import pytest

from srunx.slurm.clients import ssh as ssh_mod
from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.ssh.core import ssh_config
from srunx.ssh.core.config import ServerProfile
from srunx.ssh.core.ssh_config import SSHHost

IAP = "gcloud compute start-iap-tunnel %h %p --listen-on-stdin --zone=z"


class _CM:
    def __init__(self, profile: ServerProfile) -> None:
        self._profile = profile

    def get_profile(self, name: str, *, with_mounts: bool = True):
        return self._profile


@pytest.fixture
def iap_host() -> SSHHost:
    return SSHHost(
        hostname="instance-1", user="me", identity_files=("/k",), proxy_command=IAP
    )


def _patch(monkeypatch, profile: ServerProfile, hosts: dict[str, SSHHost]) -> None:
    monkeypatch.setattr(ssh_mod, "ConfigManager", lambda: _CM(profile))
    monkeypatch.setattr(
        ssh_config,
        "resolve_ssh_host",
        lambda name, **_kw: hosts.get(name) or SSHHost(hostname=name),
    )


def test_ssh_host_profile_carries_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": iap_host})

    client = SlurmSSHClient(profile_name="gcp")

    assert client._client.connection.proxy_command == IAP
    assert client._client.connection.proxy_jump is None
    spec = client.connection_spec
    assert spec.proxy_command == IAP
    rsync = client._client._rsync_client
    assert rsync is not None and rsync.proxy_command == IAP


def test_direct_profile_picks_up_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="iap", username="me", key_filename="/k")
    _patch(monkeypatch, profile, {"iap": iap_host})

    client = SlurmSSHClient(profile_name="gcp")

    assert client.connection_spec.proxy_command == IAP
    assert client._client.files._rsync_client is not None
    assert client._client.files._rsync_client.proxy_command == IAP


def test_from_spec_preserves_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": iap_host})

    clone = SlurmSSHClient.from_spec(SlurmSSHClient(profile_name="gcp").connection_spec)

    assert clone._client.connection.proxy_command == IAP
    assert clone.connection_spec.proxy_command == IAP


def test_proxy_jump_profile_unchanged(monkeypatch):
    host = SSHHost(
        hostname="dgx", user="me", identity_files=("/k",), proxy_jump="bastion"
    )
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="dgx")
    _patch(monkeypatch, profile, {"dgx": host})

    spec = SlurmSSHClient(profile_name="dgx").connection_spec

    assert spec.proxy_jump == "bastion"
    assert spec.proxy_command is None


def test_failed_proxy_error_reaches_caller(monkeypatch):
    monkeypatch.setenv("SHELL", "/bin/sh")
    client = SlurmSSHClient(
        hostname="srunx-proxy-target.invalid",
        username="me",
        key_filename="/nonexistent/key",
        proxy_command="sh -c 'echo \"ERROR: (gcloud) IAP denied\" >&2; exit 1'",
    )

    with pytest.raises(RuntimeError, match="IAP denied"):
        client._ensure_connected()


def test_userless_host_resolves_local_user_and_clones(monkeypatch):
    import getpass

    host = SSHHost(
        hostname="instance-1", user="", identity_files=("/k",), proxy_command=IAP
    )
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": host})

    spec = SlurmSSHClient(profile_name="gcp").connection_spec
    assert spec.username == getpass.getuser()

    clone = SlurmSSHClient.from_spec(spec)  # used to raise: empty username
    assert clone.connection_spec.proxy_command == IAP


def test_explicit_cluster_port_survives_userless_block(monkeypatch):
    host = SSHHost(hostname="h.example.org", user="", identity_files=("/k",))
    profile = ServerProfile(
        hostname="h.example.org", username="me", key_filename="/k", port=2222
    )
    _patch(monkeypatch, profile, {"h.example.org": host})

    assert SlurmSSHClient(profile_name="c").connection_spec.port == 2222


def test_alias_with_several_identity_files_keeps_all(monkeypatch):
    host = SSHHost(hostname="h.example.org", user="me", identity_files=("/a", "/b"))
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="h")
    _patch(monkeypatch, profile, {"h": host})

    client = SlurmSSHClient(profile_name="c")

    assert client.connection_spec.key_filename == ("/a", "/b")
    assert client._client.connection.key_filename == ("/a", "/b")
    clone = SlurmSSHClient.from_spec(client.connection_spec)
    assert clone.connection_spec.key_filename == ("/a", "/b")


def _unreachable_client(monkeypatch):
    client = SlurmSSHClient(
        hostname="unreachable.invalid", username="me", key_filename="/nonexistent/key"
    )
    attempts: list[int] = []

    def connect() -> bool:
        attempts.append(1)
        return False

    monkeypatch.setattr(client._client, "connect", connect)
    return client, attempts


def test_connect_failure_is_a_typed_runtime_error(monkeypatch):
    from srunx.common.exceptions import SSHConnectError, TransportConnectionError

    client, _ = _unreachable_client(monkeypatch)
    with pytest.raises(SSHConnectError) as info:
        client._ensure_connected()
    # Old ``except RuntimeError`` handlers still catch it.
    assert isinstance(info.value, RuntimeError)
    assert isinstance(info.value, TransportConnectionError)


def test_typed_cancel_reports_a_connect_failure_as_connection_error(monkeypatch):
    from srunx.common.exceptions import RemoteCommandError, TransportConnectionError

    client, _ = _unreachable_client(monkeypatch)
    with pytest.raises(TransportConnectionError) as info:
        client.cancel("123")
    assert not isinstance(info.value, RemoteCommandError)


def test_cancel_service_tries_an_unreachable_cluster_once(monkeypatch):
    """The real adapter's connect failure makes the cancel service skip the
    rest of that cluster's jobs instead of reconnecting for each one."""
    from srunx.runtime.workflow.cancel import _cancel_jobs

    client, attempts = _unreachable_client(monkeypatch)
    cancelled, warnings = _cancel_jobs(
        [("1", "a", "ssh:dead"), ("2", "b", "ssh:dead")],
        lambda _j: None,
        cancel_for=lambda _key: client.cancel_job,
    )
    assert cancelled == []
    assert len(attempts) == 1
    assert "skipped" in warnings[1]


from srunx.slurm.scancel import UID_COMMAND, remote_scancel_command  # noqa: E402

EXIT_0 = "srunx-scancel-exit=0\n"


class TestCancelMany:
    @staticmethod
    def _adapter(*answers):
        """An adapter whose ``run_slurm_command`` gives *answers* in turn."""
        commands: list[str] = []
        queue = list(answers)
        adapter = object.__new__(SlurmSSHClient)

        def run(cmd: str):
            commands.append(cmd)
            answer = queue.pop(0)
            if isinstance(answer, BaseException):
                raise answer
            return answer

        adapter.run_slurm_command = run  # type: ignore[method-assign]
        return adapter, commands

    def test_one_quoted_verbose_scancel_for_every_id(self):
        from srunx.slurm.scancel import CancelOutcome

        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: Terminating job 3_[1-3]\n"
            "scancel: error: Kill job error on job id 2: "
            "Job/step already completing or completed\n"
        )
        adapter, commands = self._adapter((EXIT_0, stderr, 0))
        result = adapter.cancel_many(["1", "2", "3_[1-3]"])
        assert commands == [
            remote_scancel_command(["scancel", "-v", "1", "2", "3_[1-3]"])
        ]
        assert result.outcomes == [
            CancelOutcome("1", "cancelled"),
            CancelOutcome("2", "refused", "Job/step already completing or completed"),
            CancelOutcome("3_[1-3]", "cancelled"),
        ]

    def test_filters_are_limited_to_the_remote_uid(self):
        # A login profile may print to stdout around the marker line.
        adapter, commands = self._adapter(
            ("Welcome\nsrunx-uid=1001\n", "", 0), (EXIT_0, "", 0)
        )
        adapter.cancel_many([], name="my job", state="R")
        assert commands == [
            UID_COMMAND,
            remote_scancel_command(
                ["scancel", "-v", "--name=my job", "--state=R", "--user=1001"]
            ),
        ]

    def test_errno_exit_keeps_confirmed_ids(self):
        from srunx.slurm.scancel import CancelOutcome

        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: error: Kill job error on job id 2: Access/permission denied\n"
        )
        adapter, _ = self._adapter(("srunx-scancel-exit=210\n", stderr, 210))
        result = adapter.cancel_many(["1", "2"])
        assert result.completed is True
        assert result.returncode == 210
        assert result.outcomes == [
            CancelOutcome("1", "cancelled"),
            CancelOutcome("2", "refused", "Access/permission denied"),
        ]

    def test_missing_marker_confirms_nothing(self):
        # The remote shell died (or was killed) before scancel finished.
        stderr = "scancel: Terminating job 1\n"
        adapter, _ = self._adapter(("", stderr, 255))
        result = adapter.cancel_many(["1"])
        assert result.completed is False
        assert [o.status for o in result.outcomes] == ["unknown"]

    @pytest.mark.parametrize(
        "answer", [("", "id: boom\n", 1), ("srunx-uid=me\n", "", 0), ("1001\n", "", 0)]
    )
    def test_unreadable_uid_cancels_nothing(self, answer):
        from srunx.common.exceptions import RemoteCommandError

        adapter, commands = self._adapter(answer)
        with pytest.raises(RemoteCommandError):
            adapter.cancel_many([], name="train")
        assert commands == [UID_COMMAND]

    def test_several_remote_clusters_are_refused(self):
        """The remote shell found SLURM_CLUSTERS listing several clusters (after
        the login profile) and stopped before scancel."""
        from srunx.common.exceptions import AmbiguousClustersError

        adapter, commands = self._adapter(
            ("srunx-scancel-refused=SLURM_CLUSTERS\n", "", 0)
        )
        with pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"):
            adapter.cancel_many(["1", "2"])
        assert commands == [remote_scancel_command(["scancel", "-v", "1", "2"])]

    def test_ssh_failure_is_a_transport_error(self):
        import paramiko

        from srunx.common.exceptions import TransportConnectionError

        adapter, _ = self._adapter(paramiko.SSHException("reset"))
        with pytest.raises(TransportConnectionError):
            adapter.cancel_many(["1"])

    def test_connect_failure_stays_a_connection_error(self, monkeypatch):
        from srunx.common.exceptions import TransportConnectionError

        client, _ = _unreachable_client(monkeypatch)
        with pytest.raises(TransportConnectionError):
            client.cancel_many(["1", "2"])


def test_cluster_timeouts_reach_the_connection_and_pooled_clones(monkeypatch):
    """#282: the cluster's timeouts apply to the adapter and every sweep clone."""
    host = SSHHost(hostname="dgx", user="me", identity_files=("/k",))
    profile = ServerProfile(
        hostname="",
        username="",
        key_filename="",
        ssh_host="dgx",
        connect_timeout=4,
        command_timeout=200,
    )
    _patch(monkeypatch, profile, {"dgx": host})

    client = SlurmSSHClient(profile_name="dgx")
    clone = SlurmSSHClient.from_spec(client.connection_spec)

    for adapter in (client, clone):
        assert adapter._client.connection.connect_timeout == 4
        assert adapter._client.connection.command_timeout == 200
    assert clone.connection_spec == client.connection_spec


def test_direct_hostname_client_accepts_timeouts():
    client = SlurmSSHClient(
        hostname="h", username="me", connect_timeout=2.5, command_timeout=30
    )
    assert client._client.connection.connect_timeout == 2.5
    assert client._client.connection.command_timeout == 30
    assert client.connection_spec.connect_timeout == 2.5


class TestSingleCancel:
    """#283: ``cancel`` / ``cancel_job`` run the same ``scancel -v`` as
    ``cancel_many`` and raise unless scancel confirmed the cancel."""

    @staticmethod
    def _adapter(stdout: str, stderr: str, code: int = 0):
        """A real adapter whose remote SLURM shell gives one fixed answer."""
        import threading
        from types import SimpleNamespace

        commands: list[str] = []

        def execute(cmd: str, *_a, **_k):
            commands.append(cmd)
            return stdout, stderr, code

        adapter = object.__new__(SlurmSSHClient)
        adapter._io_lock = threading.RLock()
        adapter._profile_name = "dgx"
        adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
        adapter._client = SimpleNamespace(  # type: ignore[assignment]
            slurm=SimpleNamespace(slurm_path=None, execute_slurm_command=execute)
        )
        return adapter, commands

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    def test_confirmed_cancel_uses_the_cleaned_verbose_command(self, method):
        adapter, commands = self._adapter(EXIT_0, "scancel: Terminating job 123_4\n")
        getattr(adapter, method)("123_4")
        assert commands == [remote_scancel_command(["scancel", "-v", "123_4"])]

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    @pytest.mark.parametrize(
        ("reason", "exit_code", "error"),
        [
            ("Invalid job id specified", 0, "JobNotFoundError"),
            ("Job/step already completing or completed", 0, "JobAlreadyTerminalError"),
            ("Access/permission denied", 210, "JobCancelRefusedError"),
        ],
    )
    def test_scancel_refusals_raise(self, method, reason, exit_code, error):
        from srunx.common import exceptions

        stderr = (
            "scancel: Terminating job 5\n"
            f"scancel: error: Kill job error on job id 5: {reason}\n"
        )
        adapter, _ = self._adapter(f"srunx-scancel-exit={exit_code}\n", stderr)
        with pytest.raises(getattr(exceptions, error)):
            getattr(adapter, method)("5")

    @pytest.mark.parametrize(
        ("stdout", "stderr", "code"),
        [
            ("", "scancel: Terminating job 5\n", 255),  # shell died: no marker
            (EXIT_0, "", 0),  # scancel said nothing about the id
        ],
    )
    def test_unconfirmed_cancel_is_not_success(self, stdout, stderr, code):
        from srunx.common.exceptions import SchedulerUnavailableError

        adapter, _ = self._adapter(stdout, stderr, code)
        with pytest.raises(SchedulerUnavailableError):
            adapter.cancel("5")

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    def test_several_remote_clusters_are_a_refusal(self, method):
        from srunx.common.exceptions import AmbiguousClustersError

        adapter, _ = self._adapter("srunx-scancel-refused=SLURM_CLUSTERS\n", "")
        with pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"):
            getattr(adapter, method)("5")

    @pytest.mark.parametrize("bad", ["0", "4294967294", "5_[3-1]"])
    def test_ids_scancel_cannot_take_are_rejected_before_any_command(self, bad):
        adapter, commands = self._adapter(EXIT_0, "")
        with pytest.raises(ValueError):
            adapter.cancel(bad)
        assert commands == []
