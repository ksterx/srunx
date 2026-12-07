"""Cluster selection for MCP tools.

MCP is an API surface reachable by any agent session, so — unlike the CLI —
it never picks a cluster from ambient state (``$SRUNX_CLUSTER``, the
project's ``cluster``, ``default_cluster``). Every cluster-acting tool takes
an explicit ``cluster`` name; tools that touch project mounts also take an
explicit ``project`` root instead of guessing from the server's cwd.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager

from srunx.common.config import no_project, project_scope
from srunx.common.logging import get_logger
from srunx.transport import (
    ResolvedTransport,
    TransportPolicy,
    open_transport,
    resolve_transport,
)

logger = get_logger(__name__)

MCP_POLICY = TransportPolicy(allow_implicit=False, cluster_arg="cluster")


@contextmanager
def mcp_transport(
    cluster: str | None,
    *,
    project: str | None = None,
    mount_name: str | None = None,
) -> Iterator[ResolvedTransport]:
    """Resolve transport for one MCP tool call.

    Thin wrapper over :func:`resolve_transport` that pins the MCP policy
    (explicit cluster only), suppresses the stderr banner (MCP has no
    human console), and tags submissions with ``submission_source='mcp'``.

    Args:
        cluster: The tool's ``cluster`` argument (required).
        project: Project root whose mounts apply (``None``: no project).
        mount_name: Explicit mount for path translation (``run_workflow``);
            ``None`` lets a single-mount project auto-select.
    """
    with (
        project_scope(project),
        resolve_transport(
            cluster=cluster,
            banner=False,
            submission_source="mcp",
            mount_name=mount_name,
            policy=MCP_POLICY,
        ) as resolved,
    ):
        try:
            yield resolved
        finally:
            # MCP runs as a long-lived server, so a single-shot tool call
            # must not leave its SSH session dangling for GC to reap (the
            # CLI gets away with it because its process exits). resolve_transport's
            # own finally only closes the executor pool, not the singleton
            # adapter that backs ``job_ops``, so disconnect it here.
            _disconnect_ssh(resolved)


def _disconnect_ssh(resolved: ResolvedTransport) -> None:
    """Best-effort disconnect of the SSH adapter behind ``job_ops``."""
    if resolved.transport_type != "ssh":
        return
    disconnect = getattr(resolved.job_ops, "disconnect", None)
    if callable(disconnect):
        try:
            disconnect()
        except Exception as exc:  # noqa: BLE001 — best-effort cleanup
            logger.debug("MCP SSH adapter disconnect failed (non-fatal): {}", exc)


def open_mcp_transport(
    cluster: str | None,
) -> tuple[ResolvedTransport, Callable[[], None]]:
    """Open a transport for an async tool that outlives one worker-thread hop.

    Same policy as :func:`mcp_transport` (explicit cluster only, no banner,
    ``submission_source='mcp'``), but enters no ``ContextVar`` scope, so the
    result can be used across ``await`` points and from worker threads. The
    caller must call the returned ``close`` (idempotent, never raises); it
    also disconnects the SSH adapter. Blocks while connecting: call it from a
    worker thread.
    """
    # Built under no_project() so the server's cwd project config is never
    # read; only the build needs the scope, the result is scope-free.
    with no_project():
        resolved, pool_close = open_transport(
            cluster=cluster,
            banner=False,
            submission_source="mcp",
            policy=MCP_POLICY,
        )

    closed = False

    def close() -> None:
        nonlocal closed
        if closed:
            return
        closed = True
        try:
            pool_close()
        finally:
            _disconnect_ssh(resolved)

    return resolved, close
