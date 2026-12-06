"""Tests for :mod:`srunx.runtime.workflow.mounts`."""

from __future__ import annotations

import contextlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from srunx.runtime.workflow import mounts as mounts_mod
from srunx.runtime.workflow.mounts import (
    MountEvent,
    WorkflowMountError,
    hold_workflow_mounts,
    touched_mounts,
)
from srunx.ssh.core.config import MountConfig, ServerProfile
from srunx.sync.errors import SyncNotApprovedError
from srunx.sync.lock import SyncLockTimeoutError


def _mount(name: str, tmp_path: Path) -> MountConfig:
    return MountConfig(name=name, local=str(tmp_path / name), remote=f"/r/{name}")


def _rt(profile_name: str | None = "c", transport: str = "ssh") -> Any:
    return SimpleNamespace(
        transport_type=transport, profile_name=profile_name, submission_context=None
    )


@pytest.fixture
def profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ServerProfile:
    key = tmp_path / "k"
    key.write_text("x")
    prof = ServerProfile(
        hostname="h",
        username="u",
        key_filename=str(key),
        mounts=(_mount("a", tmp_path), _mount("b", tmp_path), _mount("c", tmp_path)),
    )
    from srunx.ssh.core.config import ConfigManager

    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: prof)
    return prof


@pytest.fixture
def sessions(monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    log: list[dict] = []

    @contextlib.contextmanager
    def fake_session(**kwargs):
        log.append({"op": "enter", **kwargs})
        try:
            yield SimpleNamespace(performed=kwargs["sync_required"])
        finally:
            log.append({"op": "exit", "mount": kwargs["mount"].name})

    monkeypatch.setattr("srunx.sync.service.mount_sync_session", fake_session)
    return log


class TestHoldWorkflowMounts:
    def test_locks_in_mount_order(self, profile, sessions) -> None:
        explicit = [profile.mounts[2], profile.mounts[0], profile.mounts[1]]
        with hold_workflow_mounts(
            rt=_rt(),
            workflow_for_mounts=None,
            sync_required=True,
            explicit_mounts=explicit,
        ) as names:
            assert names == ("a", "b", "c")
        enters = [e["mount"].name for e in sessions if e["op"] == "enter"]
        assert enters == ["a", "b", "c"]
        exits = [e["mount"] for e in sessions if e["op"] == "exit"]
        assert exits == ["c", "b", "a"]

    def test_held_without_sync(self, profile, sessions) -> None:
        events: list[MountEvent] = []
        with hold_workflow_mounts(
            rt=_rt(),
            workflow_for_mounts=None,
            sync_required=False,
            explicit_mounts=[profile.mounts[0]],
            on_event=events.append,
        ):
            assert [e["op"] for e in sessions] == ["enter"]
        assert sessions[0]["sync_required"] is False
        assert events == [MountEvent(mount="a", synced=False)]

    def test_one_session_per_mount(self, profile, sessions) -> None:
        with hold_workflow_mounts(
            rt=_rt(),
            workflow_for_mounts=None,
            sync_required=True,
            explicit_mounts=[profile.mounts[0]],
        ):
            pass
        assert len([e for e in sessions if e["op"] == "enter"]) == 1

    def test_body_exception_propagates_unwrapped(self, profile, sessions) -> None:
        with pytest.raises(RuntimeError, match="body boom"):
            with hold_workflow_mounts(
                rt=_rt(),
                workflow_for_mounts=None,
                sync_required=True,
                explicit_mounts=[profile.mounts[0]],
            ):
                raise RuntimeError("body boom")
        assert sessions[-1]["op"] == "exit"

    def test_sync_failure_is_mount_error(self, profile, monkeypatch) -> None:
        @contextlib.contextmanager
        def boom(**_kw):
            raise RuntimeError("rsync exploded")
            yield

        monkeypatch.setattr("srunx.sync.service.mount_sync_session", boom)
        with pytest.raises(WorkflowMountError, match="rsync failed"):
            with hold_workflow_mounts(
                rt=_rt(),
                workflow_for_mounts=None,
                sync_required=True,
                explicit_mounts=[profile.mounts[0]],
            ):
                pytest.fail("body must not run")

    def test_lock_timeout_is_mount_error_with_cause(self, profile, monkeypatch) -> None:
        @contextlib.contextmanager
        def boom(**_kw):
            raise SyncLockTimeoutError(Path("/x/lock"), 1.0)
            yield

        monkeypatch.setattr("srunx.sync.service.mount_sync_session", boom)
        with pytest.raises(WorkflowMountError) as ei:
            with hold_workflow_mounts(
                rt=_rt(),
                workflow_for_mounts=None,
                sync_required=True,
                explicit_mounts=[profile.mounts[0]],
            ):
                pass
        assert isinstance(ei.value.__cause__, SyncLockTimeoutError)

    def test_not_approved_passes_through(self, profile, monkeypatch) -> None:
        @contextlib.contextmanager
        def boom(**_kw):
            raise SyncNotApprovedError("no", cluster="c", local="/l", remote="/r")
            yield

        monkeypatch.setattr("srunx.sync.service.mount_sync_session", boom)
        with pytest.raises(SyncNotApprovedError):
            with hold_workflow_mounts(
                rt=_rt(),
                workflow_for_mounts=None,
                sync_required=True,
                explicit_mounts=[profile.mounts[0]],
            ):
                pass

    def test_local_transport_is_noop(self, profile, sessions) -> None:
        with hold_workflow_mounts(
            rt=_rt(None, "local"),
            workflow_for_mounts=None,
            sync_required=True,
            explicit_mounts=[profile.mounts[0]],
        ) as names:
            assert names == ()
        assert sessions == []

    def test_touched_mounts_exposed_in_order(self, profile) -> None:
        got = touched_mounts(_rt(), None, [profile.mounts[1], profile.mounts[0]])
        assert [m.name for m in got] == ["a", "b"]
        assert touched_mounts(_rt(None, "local"), None, [profile.mounts[0]]) == []


def test_module_has_no_ui_imports() -> None:
    src = Path(mounts_mod.__file__).read_text()
    for banned in ("typer", "rich", "click"):
        assert f"import {banned}" not in src
        assert f"from {banned}" not in src
