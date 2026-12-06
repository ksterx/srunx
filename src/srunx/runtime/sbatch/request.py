"""Value types shared by the sbatch service entry points."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class SbatchEvent:
    """Progress the service reports while submitting.

    The service never prints; the caller decides how to show these (the CLI
    writes ``snapshot`` to stderr and ``sync`` to stdout, MCP ignores them).
    """

    kind: Literal["snapshot", "sync"]
    message: str
    mount: str | None = None
