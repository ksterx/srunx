"""MCP tools: SLURM script templates (list, show). Read-only."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import err, error_from_exception, ok
from srunx.runtime import templates as runtime_templates

_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def _view(info: dict[str, str]) -> dict[str, Any]:
    return {
        "name": info["name"],
        "description": info.get("description"),
        "use_case": info.get("use_case"),
        "user_defined": info.get("user_defined") == "true"
        or info["name"] not in runtime_templates.BUILTIN_TEMPLATES,
    }


@blocking_tool()
def list_templates() -> dict[str, Any]:
    """List the SLURM script templates ``submit_job(template=...)`` accepts.

    Returns built-in templates and the user's own (from the srunx config
    directory), each with ``name``, ``description``, ``use_case`` and
    ``user_defined``.
    """
    try:
        items = [_view(t) for t in runtime_templates.list_templates()]
        return ok(templates=items, count=len(items))
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def show_template(name: str) -> dict[str, Any]:
    """Show one template's description and Jinja source.

    Args:
        name: Template name (see ``list_templates``).
    """
    try:
        if not isinstance(name, str) or not _NAME.match(name):
            return err(
                f"Invalid template name {name!r}: use letters, digits, '_' and '-'.",
                code="usage_error",
                param="name",
            )
        known = [t["name"] for t in runtime_templates.list_templates()]
        if name not in known:
            return err(
                f"Template '{name}' not found. Available templates: "
                + ", ".join(known),
                code="not_found",
            )
        info = _view(runtime_templates.get_template_info(name))
        content = Path(runtime_templates.get_template_path(name)).read_text(
            encoding="utf-8"
        )
        return ok(**info, content=content)
    except Exception as e:
        return error_from_exception(e)
