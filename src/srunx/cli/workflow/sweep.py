"""Sweep-related helpers for CLI workflow runs.

Includes the dry-run preview and the SIGINT-aware sweep runner that drives
:class:`SweepOrchestrator`.
"""

from __future__ import annotations

import signal
from pathlib import Path
from typing import Any

from rich.console import Console

from srunx.callbacks import Callback
from srunx.common.logging import get_logger
from srunx.runtime.sweep import SweepSpec
from srunx.runtime.sweep.orchestrator import SweepOrchestrator
from srunx.transport import ResolvedTransport

logger = get_logger(__name__)


def _preview_sweep_dry_run(
    sweep_spec: SweepSpec,
    workflow_data: dict[str, Any],
    args_override: dict[str, Any],
) -> None:
    """Expand the matrix and print cell count / per-cell args without executing."""
    from srunx.runtime.sweep.expand import expand_matrix

    base_args: dict[str, Any] = {
        **(workflow_data.get("args") or {}),
        **args_override,
    }
    cells = expand_matrix(sweep_spec.matrix, base_args)
    console = Console()
    console.print("🔍 Sweep dry run:")
    console.print(f"  Cell count: {len(cells)}")
    console.print(f"  Matrix: {sweep_spec.matrix}")
    console.print(f"  Max parallel: {sweep_spec.max_parallel}")
    console.print(f"  Fail fast: {sweep_spec.fail_fast}")
    for i, cell in enumerate(cells):
        console.print(f"  Cell {i}: {cell}")


def _run_sweep(
    yaml_file: Path,
    workflow_data: dict[str, Any],
    args_override: dict[str, Any],
    sweep_spec: SweepSpec,
    callbacks: list[Callback],
    endpoint_id: int | None,
    preset: str,
    rt: ResolvedTransport,
    submission_context: Any | None = None,
) -> None:
    """Drive :class:`SweepOrchestrator` under a SIGINT → request_cancel guard.

    The first Ctrl+C calls :meth:`SweepOrchestrator.request_cancel`, which
    only drains the pending cells: cells that are already running finish and
    their jobs keep running. (An MCP or Web cancel goes through
    ``request_cancel_all`` instead, which also stops the running cells and
    ``scancel``s their jobs.) A second Ctrl+C re-raises ``KeyboardInterrupt``
    so the user can escape a stuck orchestrator.

    The resolved transport's ``executor_factory`` and ``submission_context``
    are forwarded to the orchestrator so SSH-backed sweeps route each
    cell through the pool + mount translation path already used by the
    Web / MCP sweep surfaces.
    """
    # Caller may supply an override (CLI workflow Phase 2 passes one
    # with ``allow_in_place=True`` after the workflow lock is held).
    # When omitted, fall back to the transport's default context.
    effective_context = (
        submission_context if submission_context is not None else rt.submission_context
    )
    orchestrator = SweepOrchestrator(
        workflow_yaml_path=yaml_file,
        workflow_data=workflow_data,
        args_override=args_override or None,
        sweep_spec=sweep_spec,
        submission_source="cli",
        callbacks=callbacks,
        endpoint_id=endpoint_id,
        preset=preset,
        executor_factory=rt.executor_factory,
        submission_context=effective_context,
    )

    original_handler = signal.getsignal(signal.SIGINT)
    cancel_requested = {"n": 0}

    def _on_sigint(signum: int, frame: Any) -> None:
        cancel_requested["n"] += 1
        if cancel_requested["n"] == 1:
            logger.warning(
                "Received Ctrl+C — requesting sweep cancel. Press Ctrl+C again to abort."
            )
            try:
                orchestrator.request_cancel()
            except Exception:  # noqa: BLE001
                # Defensive catch — signal handlers must not crash the
                # process. Logging + falling through to the
                # default-int-handler swap is the safest outcome.
                logger.warning("request_cancel raised", exc_info=True)
            # Restore default so the second Ctrl+C raises KeyboardInterrupt.
            signal.signal(signal.SIGINT, signal.default_int_handler)

    signal.signal(signal.SIGINT, _on_sigint)
    try:
        sweep_run = orchestrator.run()
    finally:
        signal.signal(signal.SIGINT, original_handler)

    logger.info(
        f"Sweep {sweep_run.id} finished: status={sweep_run.status} "
        f"cells={sweep_run.cell_count} completed={sweep_run.cells_completed} "
        f"failed={sweep_run.cells_failed} cancelled={sweep_run.cells_cancelled}"
    )
