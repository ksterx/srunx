"""Sync errors shared by the approval and service modules.

Kept in their own module so ``approval`` (which ``service`` imports) can
subclass :class:`SyncAbortedError` without a circular import.
"""

from __future__ import annotations


class SyncAbortedError(RuntimeError):
    """Raised when sync is refused — the CLI should abort submission.

    Subclassing :class:`RuntimeError` keeps it distinct from the
    underlying ``subprocess.CalledProcessError`` / rsync failures, so
    the CLI layer can pick an appropriate exit code and message.
    """


class SyncNotApprovedError(SyncAbortedError):
    """The sync target has not been approved and no prompt was possible.

    Carries the target so callers (MCP) can report it structurally.
    """

    def __init__(self, message: str, *, cluster: str, local: str, remote: str) -> None:
        super().__init__(message)
        self.cluster = cluster
        self.local = local
        self.remote = remote
