"""Tests for srunx.mcp.tools.templates (list_templates, show_template)."""

from __future__ import annotations

import pytest

from srunx.mcp.tools.templates import list_templates, show_template
from srunx.runtime import templates as runtime_templates


@pytest.fixture
def user_template() -> None:
    runtime_templates.create_user_template(
        "mine", "My template", "testing", "#!/bin/bash\necho {{ job_name }}\n"
    )


class TestListTemplates:
    def test_lists_builtin(self):
        result = list_templates()
        assert result["success"] is True
        names = [t["name"] for t in result["templates"]]
        assert "base" in names
        assert result["count"] == len(result["templates"])
        base = next(t for t in result["templates"] if t["name"] == "base")
        assert base["description"] and base["use_case"]
        assert base["user_defined"] is False

    def test_includes_user_templates(self, user_template):
        result = list_templates()
        mine = next(t for t in result["templates"] if t["name"] == "mine")
        assert mine["user_defined"] is True
        assert mine["description"] == "My template"

    def test_no_filesystem_paths(self, user_template):
        import json

        assert str(runtime_templates.get_template_path("mine")) not in json.dumps(
            list_templates()
        )


class TestShowTemplate:
    def test_builtin_content(self):
        result = show_template(name="base")
        assert result["success"] is True
        assert result["name"] == "base"
        assert "#SBATCH" in result["content"]
        assert result["description"]

    def test_user_template_content(self, user_template):
        result = show_template(name="mine")
        assert result["content"] == "#!/bin/bash\necho {{ job_name }}\n"
        assert result["user_defined"] is True

    def test_unknown_is_not_found(self):
        result = show_template(name="nope")
        assert result["success"] is False
        assert result["error_code"] == "not_found"
        assert "base" in result["error"]

    @pytest.mark.parametrize("bad", ["../etc/passwd", "a/b", "", "x y", "..", "a.b"])
    def test_malformed_name_is_usage_error(self, bad):
        result = show_template(name=bad)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_name_required(self):
        assert show_template(name=None)["error_code"] == "usage_error"  # type: ignore[arg-type]
