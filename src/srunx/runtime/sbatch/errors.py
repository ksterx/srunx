"""Errors raised by the shared sbatch service.

No Typer / Rich / Click here: the CLI maps these to ``typer.BadParameter`` /
``typer.Exit`` using :attr:`SbatchError.exit_code`, MCP maps them to error
codes.

``SbatchSubmissionError`` here is the service's failure type; it is unrelated to
``srunx.common.exceptions.SbatchSubmitError`` (a ``RuntimeError`` the SSH
client raises when the remote ``sbatch`` command fails).
"""

from __future__ import annotations

from typing import ClassVar


class SbatchError(Exception):
    """Base class. ``exit_code`` is the CLI exit code for this failure."""

    default_exit_code: ClassVar[int] = 1

    def __init__(
        self,
        message: str,
        *,
        exit_code: int | None = None,
        param_hint: str | None = None,
    ) -> None:
        super().__init__(message)
        self.exit_code: int = self.default_exit_code if exit_code is None else exit_code
        self.param_hint = param_hint


class SbatchUsageError(SbatchError):
    """The request is invalid; nothing was submitted (CLI exit 2)."""

    default_exit_code = 2


class SbatchSubmissionError(SbatchError):
    """Preparation or submission failed after the request was accepted.

    Exit 1 by default; in-place sync / ``sbatch`` failures pass
    ``exit_code=2`` because they exit 2 in the CLI today.
    """

    default_exit_code = 1
