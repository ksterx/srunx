"""Tests for ``srunx.web.deps``."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from srunx.web.deps import job_canceller


class TestJobCanceller:
    def test_selected_cluster_uses_the_selected_adapter(self) -> None:
        selected = MagicMock(scheduler_key="ssh:a")
        with patch("srunx.web.deps.adapter_for") as af:
            fn = job_canceller(selected)("ssh:a")
        af.assert_not_called()
        assert fn == selected.cancel_job

    def test_other_ssh_cluster_uses_its_own_adapter(self) -> None:
        other = MagicMock()
        with patch("srunx.web.deps.adapter_for", return_value=other) as af:
            fn = job_canceller(MagicMock(scheduler_key="ssh:a"))("ssh:b")
        af.assert_called_once_with("b")
        assert fn == other.cancel_job

    def test_no_selected_cluster_still_routes(self) -> None:
        other = MagicMock()
        with patch("srunx.web.deps.adapter_for", return_value=other):
            assert job_canceller(None)("ssh:b") == other.cancel_job

    def test_local_uses_local_scancel(self) -> None:
        # The autouse isolation fixture configures a ``local`` cluster.
        with patch("srunx.slurm.clients.local.LocalClient") as local:
            fn = job_canceller(None)("local")
        assert fn == local.return_value.cancel

    def test_local_without_a_local_cluster_raises(self) -> None:
        settings = MagicMock()
        settings.clusters = {"gpu": MagicMock(transport="ssh")}
        with (
            patch("srunx.common.config.load_settings", return_value=settings),
            patch("srunx.slurm.clients.local.LocalClient") as local,
            pytest.raises(RuntimeError, match="no local cluster"),
        ):
            job_canceller(None)("local")
        local.assert_not_called()

    def test_unconfigured_cluster_raises_with_the_reason(self) -> None:
        exc = HTTPException(404, "Unknown cluster 'gone'")
        with (
            patch("srunx.web.deps.adapter_for", side_effect=exc),
            pytest.raises(RuntimeError, match="Unknown cluster 'gone'"),
        ):
            job_canceller(None)("ssh:gone")

    @pytest.mark.parametrize("key", ["ssh:", "slurm:x", "weird"])
    def test_unknown_scheduler_key_raises(self, key: str) -> None:
        with pytest.raises(RuntimeError, match="unknown scheduler"):
            job_canceller(None)(key)
