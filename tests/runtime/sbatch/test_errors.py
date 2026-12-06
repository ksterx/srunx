"""Tests for ``srunx.runtime.sbatch.errors``."""

from __future__ import annotations

import pytest

from srunx.runtime.sbatch.errors import (
    SbatchError,
    SbatchSubmitError,
    SbatchUsageError,
)


class TestExitCodes:
    def test_usage_error_defaults_to_2(self):
        assert SbatchUsageError("x").exit_code == 2

    def test_submit_error_defaults_to_1(self):
        assert SbatchSubmitError("x").exit_code == 1

    def test_per_instance_exit_code_overrides_the_default(self):
        assert SbatchSubmitError("x", exit_code=2).exit_code == 2
        assert SbatchUsageError("x", exit_code=1).exit_code == 1

    def test_default_is_per_class_not_shared_between_instances(self):
        SbatchSubmitError("a", exit_code=2)
        assert SbatchSubmitError("b").exit_code == 1

    def test_param_hint_and_message(self):
        err = SbatchUsageError("bad", param_hint="--sbatch-arg")
        assert str(err) == "bad"
        assert err.param_hint == "--sbatch-arg"
        assert SbatchUsageError("bad").param_hint is None

    @pytest.mark.parametrize("cls", [SbatchUsageError, SbatchSubmitError])
    def test_subclasses_of_the_base(self, cls):
        assert issubclass(cls, SbatchError)
