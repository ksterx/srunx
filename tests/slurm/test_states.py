"""Tests for srunx.slurm.states."""

from __future__ import annotations

import pytest

from srunx.slurm.states import SEVERITY, SLURM_TERMINAL_JOB_STATES


def test_every_end_state_srunx_knows_is_terminal() -> None:
    """One set of end states everywhere (#298): BOOT_FAIL and DEADLINE were
    missing here, so watches, notifications, waits and cancels missed them."""
    from srunx.slurm.array_state import TERMINAL_STATES
    from srunx.snapshot import job_states

    assert {"BOOT_FAIL", "DEADLINE"} <= SLURM_TERMINAL_JOB_STATES
    assert frozenset(SEVERITY) == SLURM_TERMINAL_JOB_STATES
    assert len(SEVERITY) == len(SLURM_TERMINAL_JOB_STATES)
    assert TERMINAL_STATES == SLURM_TERMINAL_JOB_STATES
    # snapshot/ may not import slurm/, so it keeps its own copy.
    assert job_states.TERMINAL_STATES == SLURM_TERMINAL_JOB_STATES


@pytest.mark.parametrize(
    "state",
    [
        "UNKNOWN",
        "PENDING",
        "RUNNING",
        "COMPLETING",
        "SUSPENDED",
        # The job may run again: released, requeued, or run by a federation
        # sibling.
        "SPECIAL_EXIT",
        "RESV_DEL_HOLD",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "REVOKED",
    ],
)
def test_a_job_that_may_still_run_is_not_terminal(state: str) -> None:
    assert state not in SLURM_TERMINAL_JOB_STATES
