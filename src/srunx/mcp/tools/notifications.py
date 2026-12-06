"""MCP tools: notification endpoints (read-only listing) and watch attach.

Endpoints are created in the Web UI; nothing here creates, edits or reveals
one. Webhook URLs and every other endpoint config field stay in the database.

Deliveries are not sent by the MCP process. ``attach_notification`` records a
watch and a subscription; the web server's ``DeliveryPoller`` (together with
its ``ActiveWatchPoller``) observes the job and sends the messages, so a
notification only arrives while ``srunx ui`` is running.
"""

from __future__ import annotations

from typing import Any

from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import err, error_from_exception, ok, validate_job_id
from srunx.mcp.transport import MCP_POLICY
from srunx.observability.notifications import attach as attach_mod
from srunx.observability.storage.connection import initialized_connection
from srunx.observability.storage.repositories.endpoints import EndpointRepository
from srunx.transport.registry import peek_scheduler_key

ENDPOINT_KIND = "slack_webhook"

_DELIVERY_NOTE = (
    "Deliveries are sent by the web server's DeliveryPoller; start `srunx ui` "
    "for notifications to go out."
)

_ATTACH_ERROR_CODES: tuple[tuple[type[Exception], str], ...] = (
    (attach_mod.EndpointNotFoundError, "endpoint_not_found"),
    (attach_mod.EndpointDisabledError, "endpoint_disabled"),
    (attach_mod.InvalidPresetError, "invalid_preset"),
    (attach_mod.UnsupportedPresetError, "unsupported_preset"),
)


def attach_by_endpoint_name(
    *, job_id: str, endpoint_name: str, preset: str, scheduler_key: str
) -> attach_mod.AttachResult:
    """Attach a watch to *job_id* using the endpoint's *name*.

    One transaction covers endpoint validation, the watch / subscription insert
    and the baseline transition, like the CLI and the web router.

    Raises:
        attach_mod.AttachWatchError: a typed attach failure (unknown or disabled
            endpoint, invalid or unsupported preset).
    """
    with initialized_connection() as conn:
        endpoint = EndpointRepository(conn).get_by_name(ENDPOINT_KIND, endpoint_name)
        if endpoint is None or endpoint.id is None:
            raise attach_mod.EndpointNotFoundError(
                f"Endpoint {endpoint_name!r} not found."
            )
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = attach_mod.attach_job_notification(
                conn=conn,
                job_id=job_id,
                endpoint_id=endpoint.id,
                preset=preset,
                scheduler_key=scheduler_key,
            )
        except BaseException:
            conn.rollback()
            raise
        conn.commit()
        return result


@blocking_tool()
def list_endpoints() -> dict[str, Any]:
    """List notification endpoints by ``name``, ``kind`` and ``enabled``.

    Never returns webhook URLs or any other endpoint configuration. Endpoints
    are created in the Web UI (Settings, Notifications). Use a name with
    ``attach_notification`` or ``submit_job(endpoint=...)``; messages are sent
    by the web server's ``DeliveryPoller``, not by this process.
    """
    try:
        with initialized_connection() as conn:
            endpoints = EndpointRepository(conn).list(include_disabled=True)
        return ok(
            endpoints=[
                {
                    "name": e.name,
                    "kind": e.kind,
                    "enabled": e.disabled_at is None,
                }
                for e in endpoints
            ]
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def attach_notification(
    job_id: str,
    cluster: str | None = None,
    endpoint: str = "",
    preset: str = "terminal",
) -> dict[str, Any]:
    """Get notified when an existing job changes state.

    Records a watch and a subscription in srunx's database. The messages are
    sent by the web server's ``DeliveryPoller`` once it observes the job, so
    nothing is delivered unless ``srunx ui`` is running. Attaching the same
    (job, endpoint, preset) again reuses the existing watch.

    Args:
        job_id: SLURM job id (array task ids like ``123_4`` allowed).
        cluster: Cluster the job runs on (required; see ``list_clusters``).
        endpoint: Endpoint name (see ``list_endpoints``).
        preset: ``terminal`` (default), ``running_and_terminal`` or ``all``.

    Failures return a distinct ``error_code``: ``endpoint_not_found``,
    ``endpoint_disabled``, ``invalid_preset`` or ``unsupported_preset``.
    """
    try:
        job_id = validate_job_id(job_id)
        if not endpoint or not endpoint.strip():
            raise ValueError("an endpoint name is required (see list_endpoints)")
        scheduler_key = peek_scheduler_key(cluster=cluster, policy=MCP_POLICY)
        result = attach_by_endpoint_name(
            job_id=job_id,
            endpoint_name=endpoint,
            preset=preset,
            scheduler_key=scheduler_key,
        )
        note = (
            _DELIVERY_NOTE
            if result.created
            else f"Already enabled for this job and endpoint. {_DELIVERY_NOTE}"
        )
        return ok(
            watch_id=result.watch_id,
            subscription_id=result.subscription_id,
            note=note,
        )
    except Exception as e:
        for exc_type, code in _ATTACH_ERROR_CODES:
            if isinstance(e, exc_type):
                return err(str(e), code=code)
        return error_from_exception(e)
