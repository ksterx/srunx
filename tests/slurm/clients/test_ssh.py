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
