"""Workflow preparation shared by ``srunx flow run`` and MCP ``run_workflow``.

Merges the YAML ``sweep:`` block with a caller's sweep axes and expands the
matrix into per-cell args. Nothing here evaluates workflow content: no
``python:`` argument is run and no workflow is loaded (see
:func:`validate_all_sweep_cells` for the one place that does load, on request).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from srunx.common.exceptions import WorkflowValidationError
from srunx.runtime.sweep import SweepSpec
from srunx.runtime.sweep.expand import expand_matrix, merge_sweep_specs

if TYPE_CHECKING:
    from srunx.callbacks import Callback


def load_yaml_sweep(yaml_file: Path) -> tuple[dict[str, Any], SweepSpec | None]:
    """Return ``(raw_yaml_dict, yaml_sweep_spec)``.

    ``yaml_sweep_spec`` is ``None`` when the YAML has no ``sweep:`` block.
    An invalid block raises :class:`WorkflowValidationError`.
    """
    with open(yaml_file, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        return {}, None
    raw_sweep = data.get("sweep")
    if raw_sweep is None:
        return data, None
    if not isinstance(raw_sweep, dict):
        raise WorkflowValidationError(
            "YAML sweep: must be a mapping with matrix / fail_fast / max_parallel"
        )
    try:
        spec = SweepSpec.model_validate(raw_sweep)
    except ValueError as exc:
        # Pydantic v2 ``ValidationError`` extends ``ValueError``: bad matrix
        # entries, missing max_parallel, etc.
        raise WorkflowValidationError(f"invalid YAML sweep block: {exc}") from exc
    return data, spec


@dataclass(frozen=True)
class PreparedWorkflow:
    """A workflow file with its merged sweep, ready to validate or run.

    ``sweep_spec`` is ``None`` for a plain run. ``cell_args`` holds the
    effective args of every sweep cell (YAML args, then ``args_override``,
    then the cell's matrix values); empty without a sweep.
    """

    yaml_file: Path
    workflow_data: dict[str, Any]
    args_override: dict[str, Any]
    sweep_spec: SweepSpec | None
    cell_args: list[dict[str, Any]]


def prepare_workflow(
    yaml_file: Path,
    *,
    args_override: dict[str, Any] | None,
    sweep_axes: dict[str, list[Any]] | None,
    fail_fast: bool | None,
    max_parallel: int | None,
) -> PreparedWorkflow:
    """Merge the YAML sweep with the caller's and expand the cells.

    Same merge rules as ``srunx flow run``: caller axes replace same-named YAML
    axes, ``fail_fast=None`` leaves the YAML value, ``max_parallel`` must end up
    set when there is a sweep.

    Raises:
        WorkflowValidationError: invalid YAML sweep block, an arg that is also a
            sweep axis, or a missing / invalid ``max_parallel``.
    """
    overrides = dict(args_override or {})
    workflow_data, yaml_spec = load_yaml_sweep(yaml_file)
    spec = merge_sweep_specs(
        yaml_spec, dict(sweep_axes or {}), overrides, fail_fast, max_parallel
    )
    cells: list[dict[str, Any]] = []
    if spec is not None:
        base_args = {**(workflow_data.get("args") or {}), **overrides}
        cells = expand_matrix(spec.matrix, base_args)
    return PreparedWorkflow(
        yaml_file=Path(yaml_file),
        workflow_data=workflow_data,
        args_override=overrides,
        sweep_spec=spec,
        cell_args=cells,
    )


def validate_all_sweep_cells(
    prepared: PreparedWorkflow, *, callbacks: Sequence[Callback] = ()
) -> None:
    """Load and validate the workflow once per sweep cell.

    A Jinja or validation error in any cell (for example only cell 3 uses an
    undeclared arg) fails, reported with the cell index and args.
    """
    from srunx.runtime.workflow.runner import WorkflowRunner

    for idx, cell_args in enumerate(prepared.cell_args):
        try:
            runner = WorkflowRunner.from_yaml(
                prepared.yaml_file, callbacks=list(callbacks), args_override=cell_args
            )
            runner.workflow.validate()
        except WorkflowValidationError as exc:
            raise WorkflowValidationError(
                f"cell {idx} args={cell_args}: {exc}"
            ) from exc
