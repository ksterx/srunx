"""Tests for srunx.ssh.core.connection.SSHConnection."""

from unittest.mock import Mock

import pytest

from srunx.ssh.core.client import SSHSlurmClient
from srunx.ssh.core.connection import SSHConnection


@pytest.fixture
def client():
    c = SSHSlurmClient(
        hostname="test.example.com",
        username="testuser",
        key_filename="/test/key",
    )
    c.connection.ssh_client = Mock()
    c.connection.sftp_client = Mock()
    c.connection.proxy_client = None
    return c


class TestExecuteWithEnvironment:
    def test_wraps_in_login_shell(self, client):
        client.connection.execute_command = Mock(return_value=("output", "error", 0))

        result = client.connection._execute_with_environment("echo hello")

        client.connection.execute_command.assert_called_once_with(
            "bash -l -c 'echo hello'"
        )
        assert result == ("output", "error", 0)


class TestKnownHostsOverride:
    def _conn(self, value: str) -> SSHConnection:
        return SSHConnection(
            hostname="h",
            username="u",
            proxy_command="nc %h %p",
            user_known_hosts_file=value,
        )

    def test_none_means_no_files(self):
        assert self._conn("none")._known_hosts_override() == []

    def test_files_are_split(self):
        assert self._conn("/a '/b c'")._known_hosts_override() == ["/a", "/b c"]
