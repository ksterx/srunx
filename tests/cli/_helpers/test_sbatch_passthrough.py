"""Tests for ``srunx.cli._helpers.sbatch_passthrough``.

Covers the pure ``argv -> argv`` rewrite (:func:`rewrite_sbatch_argv`) and the
discovery of the command's own options. Validation and the option tables are
tested in ``tests/runtime/sbatch/test_options.py``.
"""

from __future__ import annotations

import pytest
import typer

from srunx.cli._helpers.sbatch_passthrough import (
    own_option_specs,
    rewrite_sbatch_argv,
)
from srunx.cli.main import app


def _own():
    """Real own-option specs for the live ``sbatch`` command, including the
    ``-h``/``--help`` option Click auto-adds (only visible once the
    context is built the way real CLI dispatch builds it: sub-command
    context parented under the root, so ``help_option_names`` from the
    root's ``context_settings`` is inherited)."""
    root = typer.main.get_command(app)
    root_ctx = root.make_context("srunx", ["sbatch"], resilient_parsing=True)
    cmd = root.commands["sbatch"]
    sub_ctx = cmd.make_context("sbatch", [], parent=root_ctx, resilient_parsing=True)
    return own_option_specs(cmd.get_params(sub_ctx))


class TestRewriteFiveFormsEquivalent:
    @pytest.mark.parametrize(
        "argv",
        [
            ["--array=1-10", "s.sh"],
            ["--array", "1-10", "s.sh"],
            ["--array", "1-10", "--", "s.sh"],
            ["-a", "1-10", "s.sh"],
            ["-a1-10", "s.sh"],
        ],
    )
    def test_rewrite_five_forms_equivalent(self, argv):
        result = rewrite_sbatch_argv(argv, _own())
        passthrough = [t for t in result if t.startswith("--sbatch-arg=")]
        assert passthrough == ["--sbatch-arg=--array=1-10"]
        assert "s.sh" in result


def test_rewrite_mixed_with_own_flags():
    result = rewrite_sbatch_argv(["-t", "5:00", "--array", "1-10", "s.sh"], _own())
    assert result == ["-t", "5:00", "--sbatch-arg=--array=1-10", "s.sh"]


class TestRewriteOwnOptionWins:
    def test_wrap_then_array_own_wraps_first(self):
        # own's --wrap takes a value; the following --array must be
        # consumed AS --wrap's value, not reinterpreted as a table option.
        result = rewrite_sbatch_argv(["--wrap", "--array"], _own())
        assert result == ["--wrap", "--array"]

    def test_dash_n4_not_rewritten(self):
        result = rewrite_sbatch_argv(["-N4", "s.sh"], _own())
        assert result == ["-N", "4", "s.sh"]

    def test_sync_no_sync_not_rewritten(self):
        assert rewrite_sbatch_argv(["--sync"], _own()) == ["--sync"]
        assert rewrite_sbatch_argv(["--no-sync"], _own()) == ["--no-sync"]

    def test_vj_cluster_own_wins_entirely(self):
        # -v (own flag) + -J (own, takes value) clustered: Click would
        # read "-v"=True, "-J"'s value = the *next* token. Must not let
        # the table steal --array here.
        result = rewrite_sbatch_argv(["-vJ", "--array", "script.sh"], _own())
        assert result == ["-v", "-J", "--array", "script.sh"]

    def test_vn_space_form_own_wins(self):
        result = rewrite_sbatch_argv(["-vN", "4", "script.sh"], _own())
        assert result == ["-v", "-N", "4", "script.sh"]


def test_rewrite_sbatch_arg_value_not_reinterpreted():
    # --sbatch-arg is own and takes a value; its value must pass through
    # untouched even though it looks like a table spelling.
    result = rewrite_sbatch_argv(["--sbatch-arg", "--array=1-10"], _own())
    assert result == ["--sbatch-arg", "--array=1-10"]


def test_rewrite_double_dash_passthrough():
    result = rewrite_sbatch_argv(["--", "--array", "1-10"], _own())
    assert result == ["--script-arg=1-10", "--", "--array"]


def test_rewrite_unknown_token_untouched():
    result = rewrite_sbatch_argv(["--profil", "s.sh"], _own())
    assert result == ["--profil", "s.sh"]


def test_rewrite_optional_arg_option_takes_equals_only():
    # --exclusive has an optional argument; space form must NOT swallow
    # the script path as its value.
    result = rewrite_sbatch_argv(["--exclusive", "s.sh"], _own())
    assert result == ["--sbatch-arg=--exclusive", "s.sh"]


def test_rewrite_required_value_may_start_with_dash():
    result = rewrite_sbatch_argv(["--begin", "-5", "s.sh"], _own())
    assert result == ["--sbatch-arg=--begin=-5", "s.sh"]


def test_rewrite_trailing_value_option_left_bare():
    """The rewrite leaves a bare value-taking option alone; rejecting it is
    :func:`validate_passthrough_args`' job (see
    ``TestRejectBareValueTakingOption``)."""
    result = rewrite_sbatch_argv(["--array"], _own())
    assert result == ["--sbatch-arg=--array"]


class TestShortClusterRewrite:
    """A valueless short flag does not swallow the rest of its cluster.

    getopt_long keeps scanning after a flag that takes no argument, so
    ``-HO`` is ``--hold --overcommit``, never ``--hold=O``.
    """

    def test_valueless_flags_decompose(self):
        assert rewrite_sbatch_argv(["-HO", "s.sh"], _own()) == [
            "--sbatch-arg=--hold",
            "--sbatch-arg=--overcommit",
            "s.sh",
        ]

    def test_valueless_flags_then_value_taking_tail(self):
        assert rewrite_sbatch_argv(["-HOa", "1-5", "s.sh"], _own()) == [
            "--sbatch-arg=--hold",
            "--sbatch-arg=--overcommit",
            "--sbatch-arg=--array=1-5",
            "s.sh",
        ]

    def test_value_taking_short_still_consumes_remainder(self):
        # -a takes a value, so the rest of the cluster IS its value.
        assert rewrite_sbatch_argv(["-aH", "s.sh"], _own()) == [
            "--sbatch-arg=--array=H",
            "s.sh",
        ]


class TestOwnOptionsDiscovered:
    """Regression guard for typer's vendored-Click split (typer >= 0.26).

    :func:`own_option_specs` selects option parameters with an isinstance
    test. When that test stopped matching typer's option class, the set
    came back *empty* — no own spelling left to protect, so every
    srunx-native flag was handed to the native-sbatch rewrite and
    ``srunx sbatch --wrap "cmd"`` died with "sbatch option '--wrap' is
    not allowed via --sbatch-arg" (and ``--help`` with "Missing job
    source"). The breakage is silent at the filter itself, so assert the
    discovery directly rather than only its downstream effects.
    """

    def test_own_specs_not_empty(self):
        assert _own()

    @pytest.mark.parametrize(
        "spelling",
        ["--wrap", "-J", "--job-name", "-N", "--nodes", "--sbatch-arg", "--help", "-h"],
    )
    def test_native_spelling_discovered(self, spelling):
        assert any(spelling in spec.spellings for spec in _own())

    def test_wrap_command_not_rewritten_to_passthrough(self):
        # The exact user-facing symptom of an empty own set.
        assert rewrite_sbatch_argv(["--wrap", "sleep 60"], _own()) == [
            "--wrap",
            "sleep 60",
        ]


class TestRewriteScriptArgs:
    """Like real sbatch, every token after the script belongs to the script."""

    def test_tokens_after_script_become_script_args(self):
        result = rewrite_sbatch_argv(
            ["--cluster", "c", "-p", "gpu", "s.sh", "cfg.yaml", "--prepare-only"],
            _own(),
        )
        assert result == [
            "--cluster",
            "c",
            "-p",
            "gpu",
            "--script-arg=cfg.yaml",
            "--script-arg=--prepare-only",
            "s.sh",
        ]

    def test_srunx_options_after_script_go_to_script(self):
        result = rewrite_sbatch_argv(["s.sh", "--cluster", "x", "--dry-run"], _own())
        assert result == [
            "--script-arg=--cluster",
            "--script-arg=x",
            "--script-arg=--dry-run",
            "s.sh",
        ]

    def test_option_values_are_not_the_script(self):
        result = rewrite_sbatch_argv(["-t", "5:00", "--array", "1-3", "s.sh"], _own())
        assert result == ["-t", "5:00", "--sbatch-arg=--array=1-3", "s.sh"]

    def test_double_dash_before_script(self):
        result = rewrite_sbatch_argv(["--", "-odd.sh", "a"], _own())
        assert result == ["--script-arg=a", "--", "-odd.sh"]

    def test_trailing_double_dash_kept(self):
        assert rewrite_sbatch_argv(["--dry-run", "--"], _own()) == ["--dry-run", "--"]
