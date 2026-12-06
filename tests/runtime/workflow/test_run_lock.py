"""Tests for :mod:`srunx.runtime.workflow.run_lock`."""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from srunx.runtime.workflow.run_lock import (
    RunCreationLockTimeout,
    acquire_run_lock,
    claim_run_lock,
    is_run_lock_held,
    run_creation_lock,
    try_acquire_run_lock,
)


@pytest.fixture(autouse=True)
def _state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))


class TestRunLock:
    def test_try_acquire_returns_none_while_held(self) -> None:
        first = try_acquire_run_lock("workflow", 1)
        assert first is not None
        assert try_acquire_run_lock("workflow", 1) is None
        first.release()
        second = try_acquire_run_lock("workflow", 1)
        assert second is not None
        second.release()

    def test_kinds_and_ids_are_separate_locks(self) -> None:
        a = try_acquire_run_lock("workflow", 1)
        b = try_acquire_run_lock("sweep", 1)
        c = try_acquire_run_lock("workflow", 2)
        assert a is not None and b is not None and c is not None
        for lock in (a, b, c):
            lock.release()

    def test_is_run_lock_held_states(self) -> None:
        assert is_run_lock_held("workflow", 5) is None  # no lock file
        lock = try_acquire_run_lock("workflow", 5)
        assert lock is not None
        assert is_run_lock_held("workflow", 5) is True
        lock.release()
        assert is_run_lock_held("workflow", 5) is False  # file stays

    def test_probe_never_creates_a_lock_file(self) -> None:
        from srunx.runtime.workflow.run_lock import run_lock_path

        assert is_run_lock_held("sweep", 6) is None
        assert not run_lock_path("sweep", 6).exists()

    def test_claim_of_a_lockless_run_leaves_no_file(self) -> None:
        claim = claim_run_lock("sweep", 7)
        assert claim is not None
        assert is_run_lock_held("sweep", 7) is True
        assert claim_run_lock("sweep", 7) is None
        claim.release()
        assert is_run_lock_held("sweep", 7) is None  # never had an owner lock

    def test_claim_of_an_owned_run_keeps_its_file(self) -> None:
        owner = acquire_run_lock("sweep", 8)
        assert claim_run_lock("sweep", 8) is None  # live owner
        owner.release()
        claim = claim_run_lock("sweep", 8)  # orphaned: claimed for a resume
        assert claim is not None
        claim.release()
        assert is_run_lock_held("sweep", 8) is False  # still orphan-detectable

    def test_probe_racing_a_removing_release(self) -> None:
        """A probe that opened the file just before it was removed sees no lock."""
        import os

        from srunx.runtime.workflow import run_lock as run_lock_mod

        claim = claim_run_lock("sweep", 11)
        assert claim is not None
        real_open = os.open
        opened = threading.Event()
        released = threading.Event()

        def open_then_wait(path, flags, *args):  # type: ignore[no-untyped-def]
            fd = real_open(path, flags, *args)
            opened.set()
            assert released.wait(5)
            return fd

        result: list[bool | None] = []
        probe = threading.Thread(
            target=lambda: result.append(is_run_lock_held("sweep", 11))
        )
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(run_lock_mod.os, "open", open_then_wait)
            probe.start()
            assert opened.wait(5)
        claim.release()
        released.set()
        probe.join(5)
        assert result == [None]
        assert not run_lock_mod.run_lock_path("sweep", 11).exists()

    def test_release_from_another_thread(self) -> None:
        lock = acquire_run_lock("sweep", 3)
        t = threading.Thread(target=lock.release)
        t.start()
        t.join()
        assert is_run_lock_held("sweep", 3) is False

    def test_release_is_idempotent(self) -> None:
        lock = acquire_run_lock("workflow", 9)
        lock.release()
        lock.release()
        assert is_run_lock_held("workflow", 9) is False

    def test_acquire_raises_when_already_held(self) -> None:
        lock = acquire_run_lock("workflow", 4)
        with pytest.raises(RuntimeError):
            acquire_run_lock("workflow", 4, timeout=0.05)
        lock.release()

    def test_acquire_waits_out_a_status_probe(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A probe holding the new run's lock for an instant does not fail creation."""
        from srunx.runtime.workflow import run_lock as run_lock_mod

        probe = try_acquire_run_lock("workflow", 6)
        assert probe is not None
        real_try_flock = run_lock_mod._try_flock
        attempts: list[bool] = []

        def counting_try_flock(fd: int) -> bool:
            got = real_try_flock(fd)
            attempts.append(got)
            if not got:
                probe.release()  # the probe ends after the first failed try
            return got

        monkeypatch.setattr(run_lock_mod, "_try_flock", counting_try_flock)
        lock = acquire_run_lock("workflow", 6, timeout=5)
        assert attempts == [False, True]
        lock.release()


class TestRunCreationLock:
    def test_second_holder_waits_for_the_first(self) -> None:
        first_in = threading.Event()
        release_first = threading.Event()
        second_in = threading.Event()
        order: list[str] = []

        def first() -> None:
            with run_creation_lock():
                order.append("first")
                first_in.set()
                release_first.wait(5)
                order.append("first-out")

        def second() -> None:
            with run_creation_lock():
                order.append("second")
                second_in.set()

        t1 = threading.Thread(target=first)
        t1.start()
        assert first_in.wait(5)
        t2 = threading.Thread(target=second)
        t2.start()
        assert not second_in.wait(0.3)  # still blocked on the first holder
        release_first.set()
        t1.join(5)
        t2.join(5)
        assert order == ["first", "first-out", "second"]

    def test_times_out(self) -> None:
        holding = threading.Event()
        done = threading.Event()

        def holder() -> None:
            with run_creation_lock():
                holding.set()
                done.wait(5)

        t = threading.Thread(target=holder)
        t.start()
        assert holding.wait(5)
        with pytest.raises(RunCreationLockTimeout):
            with run_creation_lock(timeout=0.2):
                pass
        done.set()
        t.join(5)
