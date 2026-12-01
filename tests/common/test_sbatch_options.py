"""Tests for srunx.common.sbatch_options: defaults.sbatch validation."""

from __future__ import annotations

import pytest

from srunx.common.sbatch_options import (
    config_option_error,
    config_option_token,
    option_group,
)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("exclude", "node[001-004]"),
        ("account", "research"),
        ("requeue", True),
        ("exclusive", True),
        ("exclusive", "user"),
        ("nice", 10),
        ("mail-type", "BEGIN,END"),
    ],
)
def test_valid_entries(key, value):
    assert config_option_error(key, value) is None


@pytest.mark.parametrize(
    ("key", "value", "fragment"),
    [
        ("--exclude", "x", "without leading dashes"),
        ("partition", "gpu", "resources"),  # srunx-managed
        ("excl", "x", "unknown"),  # abbreviations are not accepted
        ("parsable", True, "never allowed"),
        ("clusters", "other", "not configurable"),
        ("output", "o.log", "log_dir"),
        ("error", "e.log", "log_dir"),
        ("requeue", False, "unset"),
        ("exclude", True, "requires a value"),
        ("requeue", "yes", "is a flag"),
        ("exclude", "", "non-empty"),
        ("exclude", "a\nb", "single-line"),
        ("exclude", ["a"], "string"),
        ("nice", 1.5, "string"),
    ],
)
def test_invalid_entries(key, value, fragment):
    error = config_option_error(key, value)
    assert error is not None and fragment in error


def test_token():
    assert config_option_token("requeue", True) == "--requeue"
    assert config_option_token("exclude", "n[1-2]") == "--exclude=n[1-2]"
    assert config_option_token("nice", 5) == "--nice=5"


def test_groups():
    assert option_group("--requeue") == {"--requeue", "--no-requeue"}
    assert "--mem" in option_group("--mem-per-cpu")
    assert "--oversubscribe" in option_group("--exclusive")
    assert option_group("--exclude") == {"--exclude"}
