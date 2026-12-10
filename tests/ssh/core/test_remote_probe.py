"""Tests for srunx.ssh.core.remote_probe."""

from unittest.mock import Mock

import pytest

from srunx.common.exceptions import TransportTimeoutError
from srunx.ssh.core import remote_probe
from srunx.ssh.core.connection import SSHConnection


class TestProbeRemoteEnv:
    def test_connect_failure_warning_names_the_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``connect()`` logs its failure at debug only, so the caller's
        warning is the one place the reason is shown."""
        config = Mock()
        config.return_value.get_profile.return_value = object()
        monkeypatch.setattr(remote_probe, "ConfigManager", config)
        monkeypatch.setattr(
            remote_probe,
            "connection_params",
            lambda _profile: {"hostname": "h", "username": "u"},
        )
        reason = TransportTimeoutError("SSH connection to u@h timed out after 15 s")

        def fail(self: SSHConnection) -> bool:
            self._last_error = reason
            return False

        monkeypatch.setattr(SSHConnection, "connect", fail)
        logger = Mock()
        monkeypatch.setattr(remote_probe, "logger", logger)

        assert remote_probe.probe_remote_env("gold") is None

        warning = str(logger.warning.call_args)
        assert "gold" in warning
        assert "timed out after 15 s" in warning
