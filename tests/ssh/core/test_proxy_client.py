"""Tests for srunx.ssh.core.proxy_client (ProxyJump via paramiko)."""

from __future__ import annotations

import getpass
from unittest.mock import MagicMock, patch

import pytest

from srunx.ssh.core import proxy_client as proxy_mod
from srunx.ssh.core.proxy_client import ProxySSHClient
from srunx.ssh.core.ssh_config import SSHConfigError, SSHHost


def test_userless_jump_host_uses_local_user():
    jump = SSHHost(hostname="b.example.com", user="", identity_files=("/k",))
    with patch("srunx.ssh.core.proxy_client.paramiko.SSHClient") as client_cls:
        client = MagicMock()
        client_cls.return_value = client
        ProxySSHClient().create_proxy_connection(jump, "target", 22)
    assert client.connect.call_args.kwargs["username"] == getpass.getuser()


def test_multi_hop_proxy_jump_is_rejected():
    target = SSHHost(hostname="t", user="me", identity_files=("/k",))
    with pytest.raises(SSHConfigError, match="several jump hosts"):
        ProxySSHClient().connect_through_proxy(target, "a@j:2222,j2")


def test_jump_spec_user_and_port_reach_resolver(monkeypatch):
    seen = {}

    def fake_resolve(host, **kw):
        seen.update(host=host, **kw)
        raise RuntimeError("stop")

    monkeypatch.setattr(proxy_mod, "resolve_ssh_host", fake_resolve)
    target = SSHHost(hostname="t", user="me", identity_files=("/k",))
    with pytest.raises(RuntimeError, match="stop"):
        ProxySSHClient().connect_through_proxy(target, "alice@bastion:2222")
    assert seen == {
        "host": "bastion",
        "user": "alice",
        "port": 2222,
        "config_path": None,
    }


def test_nested_proxy_jump_is_rejected(monkeypatch):
    monkeypatch.setattr(
        proxy_mod,
        "resolve_ssh_host",
        lambda host, **_kw: SSHHost(hostname=host, proxy_jump="other"),
    )
    target = SSHHost(hostname="t", user="me", identity_files=("/k",))
    with pytest.raises(NotImplementedError, match="Nested ProxyJump"):
        ProxySSHClient().connect_through_proxy(target, "bastion")


def test_target_auth_tries_each_identity_file(monkeypatch):
    monkeypatch.setattr(
        proxy_mod,
        "resolve_ssh_host",
        lambda host, **_kw: SSHHost(hostname=host),
    )
    proxy = ProxySSHClient()
    monkeypatch.setattr(proxy, "create_proxy_connection", lambda *_a: MagicMock())
    transport = MagicMock()
    transport.is_authenticated.side_effect = lambda: transport.auth_publickey.called
    loaded: list[str] = []

    def from_path(path):
        loaded.append(path)
        if path == "/bad":
            raise proxy_mod.paramiko.SSHException("not a key")
        if path == "/encrypted":
            raise TypeError("Password was not given but private key is encrypted")
        if path == "/fido":
            raise Exception("sk-ssh-ed25519 private keys cannot be loaded")
        return f"key:{path}"

    monkeypatch.setattr(proxy_mod.paramiko, "Transport", lambda _chan: transport)
    monkeypatch.setattr(proxy_mod.paramiko.PKey, "from_path", staticmethod(from_path))
    target = SSHHost(
        hostname="t", user="me", identity_files=("/bad", "/encrypted", "/fido", "/good")
    )

    proxy.connect_through_proxy(target, "bastion")

    assert loaded == ["/bad", "/encrypted", "/fido", "/good"]
    transport.auth_publickey.assert_called_once_with("me", "key:/good")


def test_target_auth_falls_back_to_default_identity_files(monkeypatch):
    monkeypatch.setattr(
        proxy_mod, "resolve_ssh_host", lambda host, **_kw: SSHHost(hostname=host)
    )
    proxy = ProxySSHClient()
    monkeypatch.setattr(proxy, "create_proxy_connection", lambda *_a: MagicMock())
    transport = MagicMock()
    transport.is_authenticated.side_effect = lambda: transport.auth_publickey.called
    monkeypatch.setattr(proxy_mod.paramiko, "Transport", lambda _chan: transport)
    monkeypatch.setattr(
        proxy_mod.paramiko.PKey, "from_path", staticmethod(lambda p: f"key:{p}")
    )
    target = SSHHost(hostname="t", user="me", default_identity_files=("/d",))

    proxy.connect_through_proxy(target, "bastion")

    transport.auth_publickey.assert_called_once_with("me", "key:/d")


def test_both_hops_are_bounded_by_the_timeout(monkeypatch):
    """#282: the jump host, the tunnel and the target all honour ``timeout``."""
    jump = SSHHost(hostname="bastion", user="me", identity_files=("/k",))
    monkeypatch.setattr(proxy_mod, "resolve_ssh_host", lambda host, **_kw: jump)
    transport = MagicMock()
    transport.is_authenticated.return_value = True
    monkeypatch.setattr(proxy_mod.paramiko, "Transport", lambda _chan: transport)
    monkeypatch.setattr(
        proxy_mod.paramiko.PKey, "from_path", staticmethod(lambda p: f"key:{p}")
    )
    target = SSHHost(hostname="t", user="me", identity_files=("/k",))

    with patch("srunx.ssh.core.proxy_client.paramiko.SSHClient") as client_cls:
        jump_client = MagicMock()
        client_cls.return_value = jump_client
        ProxySSHClient(timeout=6).connect_through_proxy(target, "bastion")

    kwargs = jump_client.connect.call_args.kwargs
    assert kwargs["timeout"] == kwargs["banner_timeout"] == 6
    assert kwargs["auth_timeout"] == kwargs["channel_timeout"] == 6
    open_channel = jump_client.get_transport.return_value.open_channel
    assert open_channel.call_args.kwargs["timeout"] == 6
    transport.start_client.assert_called_once_with(timeout=6)
    assert transport.banner_timeout == transport.auth_timeout == 6
    assert transport.channel_timeout == 6


def test_direct_connection_helper_is_bounded(monkeypatch):
    with patch("srunx.ssh.core.proxy_client.paramiko.SSHClient") as client_cls:
        client = MagicMock()
        client_cls.return_value = client
        proxy_mod.create_proxy_aware_connection(
            hostname="h", username="me", key_filename="/k", timeout=3
        )

    kwargs = client.connect.call_args.kwargs
    assert kwargs["timeout"] == kwargs["banner_timeout"] == 3
    assert kwargs["auth_timeout"] == kwargs["channel_timeout"] == 3
