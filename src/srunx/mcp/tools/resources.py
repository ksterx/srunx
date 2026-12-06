"""MCP tool: GPU/node resource queries."""

from __future__ import annotations

import subprocess
from typing import Any, cast

from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import (
    err,
    error_from_exception,
    ok,
    unavailable,
    validate_partition,
)
from srunx.mcp.transport import mcp_transport
from srunx.slurm.partitions import (
    PartitionRow,
    fetch_sinfo_rows_local,
    fetch_sinfo_rows_ssh,
)


@blocking_tool()
def get_resources(
    partition: str | None = None, cluster: str | None = None
) -> dict[str, Any]:
    """Get current GPU and node resource availability on the SLURM cluster.

    Args:
        partition: Specific partition to check (None for all partitions)
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        if partition:
            validate_partition(partition)
        with mcp_transport(cluster) as rt:
            # Resource queries are not part of the JobOperations Protocol
            # (the local client aggregates via ResourceMonitor; the SSH
            # adapter exposes get_resources). So branch on the resolved
            # transport rather than calling a uniform method.
            if rt.transport_type == "ssh":
                from srunx.slurm.clients.ssh import SlurmSSHClient

                adapter = cast(SlurmSSHClient, rt.job_ops)
                return ok(
                    partition=partition, resources=adapter.get_resources(partition)
                )

            from srunx.observability.monitoring.resource_monitor import ResourceMonitor

            monitor = ResourceMonitor(min_gpus=0, partition=partition)
            snapshot = monitor.get_partition_resources()
            return ok(
                partition=snapshot.partition,
                total_gpus=snapshot.total_gpus,
                gpus_in_use=snapshot.gpus_in_use,
                gpus_available=snapshot.gpus_available,
                gpu_utilization=round(snapshot.gpu_utilization, 3),
                jobs_running=snapshot.jobs_running,
                nodes_total=snapshot.nodes_total,
                nodes_idle=snapshot.nodes_idle,
                nodes_down=snapshot.nodes_down,
            )
    except Exception as e:
        return err(str(e))


@blocking_tool()
def sinfo(cluster: str | None = None, partition: str | None = None) -> dict[str, Any]:
    """List partition / node-state rows, like native ``sinfo``.

    Each row has ``partition``, ``is_default``, ``avail``, ``timelimit``,
    ``nodes``, ``state`` and ``nodelist``. Some clusters deny ``sinfo``; then
    the call fails with ``error_code: "unavailable"`` rather than returning an
    empty list.

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
        partition: Restrict to one partition.
    """
    try:
        if partition:
            validate_partition(partition)
        with mcp_transport(cluster) as rt:
            try:
                rows: list[PartitionRow]
                if rt.transport_type == "ssh":
                    from srunx.slurm.clients.ssh import SlurmSSHClient

                    rows = fetch_sinfo_rows_ssh(
                        cast(SlurmSSHClient, rt.job_ops), partition
                    )
                else:
                    rows = fetch_sinfo_rows_local(partition)
            except (
                RuntimeError,
                OSError,
                subprocess.CalledProcessError,
                subprocess.TimeoutExpired,
            ) as exc:
                detail = str(getattr(exc, "stderr", "") or exc).strip()
                return unavailable("sinfo is unavailable on this cluster", detail)
        return ok(partitions=[r.to_dict() for r in rows], count=len(rows))
    except Exception as e:
        return error_from_exception(e)
