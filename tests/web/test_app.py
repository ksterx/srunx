"""Tests for :mod:`srunx.web.app` (lifespan wiring of Web run ownership)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def make_app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):  # type: ignore[no-untyped-def]
    import srunx.web.config as config_mod

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.delenv("UVICORN_RELOAD", raising=False)
    for name in (
        "SRUNX_DISABLE_POLLER",
        "SRUNX_DISABLE_ACTIVE_WATCH_POLLER",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SRUNX_DISABLE_DELIVERY_POLLER", "1")
    monkeypatch.setenv("SRUNX_DISABLE_RESOURCE_SNAPSHOTTER", "1")
    original = config_mod._config
    config_mod._config = None

    def factory():  # type: ignore[no-untyped-def]
        from srunx.web.app import create_app

        return create_app()

    # Pollers are skipped under a --reload argv; pytest's argv is not one.
    with patch("sys.argv", ["srunx"]):
        yield factory
    config_mod._config = original


@pytest.mark.parametrize(
    ("env", "follows"),
    [
        ({}, True),
        ({"SRUNX_DISABLE_ACTIVE_WATCH_POLLER": "1"}, False),
        ({"SRUNX_DISABLE_POLLER": "1"}, False),
    ],
)
def test_follows_web_runs_only_when_the_active_watch_poller_runs(
    make_app, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], follows: bool
) -> None:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    app = make_app()
    with TestClient(app):
        assert app.state.follows_web_runs is follows
