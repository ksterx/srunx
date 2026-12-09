"""Tests for ``srunx.slurm.clients._ssh_resources`` on clusters that deny sinfo.

The partition listing succeeds but the per-partition node query is denied:
the denial must surface instead of reading as "no partitions" (#256).
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from srunx.common.exceptions import SchedulerCommandDeniedError
from srunx.slurm.clients._ssh_resources import list_partition_resources

DENIED = "bash: line 1: /usr/bin/sinfo: Permission denied\n"


def list_ok_nodes_denied(profile: str = "prod") -> MagicMock:
    """A client whose ``sinfo -o '%P'`` works but node queries are denied."""

    def run(cmd: str, **_kw: object) -> tuple[str, str, int]:
        if cmd.startswith("sinfo -o '%P'"):
            return "gpu*\ncpu\n", "", 0
        if cmd.startswith("sinfo"):
            return "", DENIED, 126
        return "", "", 0

    client = MagicMock()
    client._profile_name = profile
    client._client.slurm.execute_slurm_command.side_effect = run
    return client


class TestListPartitionResources:
    def test_denied_node_query_after_listing_raises(self) -> None:
        with pytest.raises(SchedulerCommandDeniedError) as info:
            list_partition_resources(list_ok_nodes_denied())
        assert info.value.cluster == "prod"

    def test_other_per_partition_failure_is_still_skipped(self) -> None:
        def run(cmd: str, **_kw: object) -> tuple[str, str, int]:
            if cmd.startswith("sinfo -o '%P'"):
                return "gpu\n", "", 0
            return "", "sinfo: error: timeout\n", 1

        client = MagicMock()
        client._profile_name = "prod"
        client._client.slurm.execute_slurm_command.side_effect = run
        assert list_partition_resources(client) == []
