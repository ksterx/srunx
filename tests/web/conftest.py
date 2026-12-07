"""Shared setup for web API tests.

Starlette's ``TestClient`` sends ``Host: testserver``. The API's
anti-DNS-rebinding middleware (``WebSecurityMiddleware``) only accepts loopback
Host headers by default, so allow ``testserver`` for the test environment —
the same mechanism a real deployment uses to whitelist its reverse-proxy
hostname via ``SRUNX_WEB_ALLOWED_HOSTS``. Set at import time so it is present
before any per-test fixture rebuilds ``WebConfig``.
"""

import os

os.environ.setdefault("SRUNX_WEB_ALLOWED_HOSTS", "testserver")

from collections.abc import Iterator  # noqa: E402

import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def _release_kept_run_locks() -> Iterator[None]:
    """Web plain runs hand their run lock to a process-wide keeper; drop it."""
    yield
    from srunx.web.run_ownership import RUN_LOCK_KEEPER

    RUN_LOCK_KEEPER.release_all()
