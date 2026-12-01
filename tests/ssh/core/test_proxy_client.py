"""Tests for srunx.ssh.core.proxy_client (ProxyJump via paramiko)."""

from __future__ import annotations

import getpass
from unittest.mock import MagicMock, patch

from srunx.ssh.core.proxy_client import ProxySSHClient
from srunx.ssh.core.ssh_config import SSHHost


def test_userless_jump_host_uses_local_user():
    jump = SSHHost(hostname="b.example.com", user="", identity_file="/k")
    with patch("srunx.ssh.core.proxy_client.paramiko.SSHClient") as client_cls:
        client = MagicMock()
        client_cls.return_value = client
        ProxySSHClient().create_proxy_connection(jump, "target", 22)
    assert client.connect.call_args.kwargs["username"] == getpass.getuser()
