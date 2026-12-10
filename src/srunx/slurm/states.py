"""SLURM protocol-level state constants.

Separate from :class:`srunx.domain.JobStatus` (the domain-level enum)
because SLURM's raw state vocabulary is wider than what srunx models:
SLURM emits ``NODE_FAIL`` / ``PREEMPTED`` / ``OUT_OF_MEMORY`` /
``BOOT_FAIL`` / ``DEADLINE`` for terminal failures that srunx currently
collapses into ``FAILED`` at the domain boundary. Keeping these strings
in a single module lets every caller that speaks SLURM-native states
(notification preset filter, active-watch poller, waits, workflow cancel,
history refresh, array parent aggregation) agree on the set without
risking drift when a new terminal state is added.
"""

from __future__ import annotations

SEVERITY: tuple[str, ...] = (
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "BOOT_FAIL",
    "DEADLINE",
    "TIMEOUT",
    "PREEMPTED",
    "CANCELLED",
    "COMPLETED",
)
"""Every SLURM end state srunx knows, most severe first (an ended array
parent takes its most severe task's state). Not ``SPECIAL_EXIT``,
``RESV_DEL_HOLD``, ``REVOKED`` or the ``REQUEUE*`` states: such a job may
still run (again)."""

SLURM_TERMINAL_JOB_STATES: frozenset[str] = frozenset(SEVERITY)
"""The end states of :data:`SEVERITY` as a set."""
