"""Notification endpoint lookup for CLI workflow runs."""

from __future__ import annotations


def _resolve_endpoint_id(endpoint: str | None) -> int | None:
    """Look up a notification endpoint by name, returning its id or ``None``.

    Matches the attach logic used by :class:`NotificationWatchCallback`
    (lookup by name, skip when missing or disabled) so sweep runs honour
    ``--endpoint`` the same way non-sweep runs do.
    """
    if not endpoint:
        return None
    try:
        from srunx.observability.storage.connection import open_connection
        from srunx.observability.storage.repositories.endpoints import (
            EndpointRepository,
        )
    except ImportError:  # pragma: no cover — DB module unavailable
        return None
    conn = open_connection()
    try:
        row = EndpointRepository(conn).get_by_name("slack_webhook", endpoint)
    finally:
        conn.close()
    if row is None or row.disabled_at is not None or row.id is None:
        return None
    return row.id
