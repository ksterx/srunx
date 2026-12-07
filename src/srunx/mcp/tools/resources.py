"""MCP tool: GPU/node resource queries."""

from __future__ import annotations

import subprocess
from typing import Any, cast

from srunx.common.exceptions import SchedulerCommandDeniedError
from srunx.mcp.app import blocking_tool, mcp
from srunx.mcp.helpers import (
    error_from_exception,
    ok,
    unavailable,
    validate_partition,
)
from srunx.mcp.transport import mcp_transport, open_mcp_transport
from srunx.observability.monitoring.resource_source import resource_source_for
from srunx.observability.monitoring.types import ResourceSnapshot
from srunx.slurm.partitions import (
    PartitionRow,
    fetch_sinfo_rows_local,
    fetch_sinfo_rows_ssh,
)
from srunx.slurm.waits import MAX_WAIT_SECONDS, poll_until


def _denied(exc: SchedulerCommandDeniedError, cluster: str | None) -> dict[str, Any]:
    """``unavailable`` naming the denied command and the cluster (#256)."""
    exc.cluster = exc.cluster or cluster
    return error_from_exception(exc)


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
            try:
                if rt.transport_type == "ssh":
                    from srunx.slurm.clients.ssh import SlurmSSHClient

                    adapter = cast(SlurmSSHClient, rt.job_ops)
                    return ok(
                        partition=partition,
                        resources=adapter.get_resources(partition),
                    )

                from srunx.observability.monitoring.resource_monitor import (
                    ResourceMonitor,
                )

                # strict: a denied squeue / failing sinfo must raise, not
                # read as "no GPUs in use" / "no GPUs at all".
                monitor = ResourceMonitor(min_gpus=0, partition=partition, strict=True)
                snapshot = monitor.get_partition_resources()
            except SchedulerCommandDeniedError as exc:
                return _denied(exc, cluster)
            except (
                RuntimeError,
                OSError,
                subprocess.CalledProcessError,
                subprocess.TimeoutExpired,
            ) as exc:
                detail = str(getattr(exc, "stderr", "") or exc).strip()
                return unavailable("resources cannot be queried", detail)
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
        return error_from_exception(e)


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
            except SchedulerCommandDeniedError as exc:
                return _denied(exc, cluster)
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


@mcp.tool()
async def wait_for_gpus(
    cluster: str | None = None,
    min_gpus: int = 1,
    partition: str | None = None,
    timeout_seconds: float = 60,
    interval_seconds: float = 30,
) -> dict[str, Any]:
    """Wait (bounded) until at least ``min_gpus`` GPUs are free.

    Works for local and SSH clusters. Returns as soon as enough GPUs are
    free; at ``timeout_seconds`` it returns the last observed count with
    ``timed_out: true`` (call again to keep waiting). The server keeps
    answering other tool calls while this waits.

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
        min_gpus: GPUs needed (at least 1).
        partition: Restrict to one partition (default: cluster-wide).
        timeout_seconds: How long to wait, 0 to 1800 (default 60).
        interval_seconds: Seconds between polls, at least 1 (default 30).
    """
    import anyio
    import anyio.to_thread

    try:
        if partition:
            validate_partition(partition)
        if min_gpus < 1:
            raise ValueError("min_gpus must be at least 1")
        if not 0 <= timeout_seconds <= MAX_WAIT_SECONDS:
            raise ValueError(
                f"timeout_seconds must be between 0 and {MAX_WAIT_SECONDS}"
            )
        if interval_seconds < 1:
            raise ValueError("interval_seconds must be at least 1")

        rt, close = await anyio.to_thread.run_sync(open_mcp_transport, cluster)
        try:
            source = resource_source_for(rt)

            def query() -> ResourceSnapshot:
                if source is not None:
                    return source.get_snapshot(partition)
                from srunx.observability.monitoring.resource_monitor import (
                    ResourceMonitor,
                )

                # strict: a denied squeue / failing sinfo must raise, not
                # read as "no GPUs in use" / "no GPUs at all".
                return ResourceMonitor(
                    min_gpus=0, partition=partition, strict=True
                ).get_partition_resources()

            try:
                outcome = await poll_until(
                    query,
                    lambda snap: snap.gpus_available >= min_gpus,
                    timeout=timeout_seconds,
                    interval=interval_seconds,
                    what=f"GPUs on {cluster}",
                )
            except SchedulerCommandDeniedError as exc:
                return _denied(exc, cluster)
            except (
                RuntimeError,
                OSError,
                subprocess.CalledProcessError,
                subprocess.TimeoutExpired,
            ) as exc:
                # Only the first poll's error reaches here (poll_until
                # tolerates later ones).
                detail = str(getattr(exc, "stderr", "") or exc).strip()
                return unavailable("GPU availability cannot be queried", detail)
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(close)
        return ok(
            available=outcome.satisfied,
            gpus_available=(
                outcome.value.gpus_available if outcome.value is not None else None
            ),
            min_gpus=min_gpus,
            partition=partition,
            timed_out=outcome.timed_out,
            elapsed_seconds=round(outcome.elapsed_seconds, 1),
        )
    except Exception as e:
        return error_from_exception(e)
