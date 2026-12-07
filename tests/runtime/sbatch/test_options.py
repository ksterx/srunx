"""Tests for ``srunx.runtime.sbatch.options``.

Covers the reject-list + format validator (:func:`validate_passthrough_args`),
the table / own-option invariants (R3.3 / AC9), and that
:data:`OWN_OPTION_SPECS` matches the live ``srunx sbatch`` Typer parameters.
The argv rewrite (CLI only) is covered in
``tests/cli/_helpers/test_sbatch_passthrough.py``.
"""

from __future__ import annotations

import pytest
import typer

from srunx.cli._helpers.sbatch_passthrough import own_option_specs
from srunx.cli.main import app
from srunx.common.sbatch_options import REJECTED_SBATCH_OPTIONS, SBATCH_OPTIONS
from srunx.runtime.sbatch.errors import SbatchUsageError
from srunx.runtime.sbatch.options import OWN_OPTION_SPECS, validate_passthrough_args


def _live_own_specs():
    """Own-option specs derived from the live ``sbatch`` Typer command,
    including the ``-h``/``--help`` option Click auto-adds (only visible once
    the context is built the way real CLI dispatch builds it: sub-command
    context parented under the root)."""
    root = typer.main.get_command(app)
    root_ctx = root.make_context("srunx", ["sbatch"], resilient_parsing=True)
    cmd = root.commands["sbatch"]
    sub_ctx = cmd.make_context("sbatch", [], parent=root_ctx, resilient_parsing=True)
    return own_option_specs(cmd.get_params(sub_ctx))


def test_own_option_specs_match_typer_params():
    """A flag added to (or removed from) the sbatch command must be mirrored in
    ``OWN_OPTION_SPECS``; otherwise ``--sbatch-arg=--new-flag`` skips the
    bare-value check or the own-spelling guard."""
    assert set(OWN_OPTION_SPECS) == set(_live_own_specs())


class TestRejectBareValueTakingOption:
    """A value-taking option left bare must be rejected before submission.

    Letting it through is not a harmless "sbatch will complain" case:
    sbatch consumes the following script path as the option's value, is
    left with no batch script, and falls back to reading one from stdin —
    hanging an interactive shell or submitting whatever is piped in.
    """

    @pytest.mark.parametrize("tok", ["--array", "--comment", "--account"])
    def test_bare_value_option_rejected(self, tok):
        with pytest.raises(SbatchUsageError, match="requires a value"):
            validate_passthrough_args([tok], OWN_OPTION_SPECS)

    @pytest.mark.parametrize("tok", ["-a", "-t", "-d", "-o"])
    def test_bare_short_value_option_rejected(self, tok):
        """Same hazard via the short spelling."""
        with pytest.raises(SbatchUsageError, match="requires a value"):
            validate_passthrough_args([tok], OWN_OPTION_SPECS)

    @pytest.mark.parametrize(
        "tok", ["--job-name", "--chdir", "--nodes", "--time", "--partition", "--mem"]
    )
    def test_bare_modeled_long_option_rejected(self, tok):
        """Options srunx models itself are absent from SBATCH_OPTIONS, but a
        raw ``--sbatch-arg=--job-name`` still reaches sbatch, where it takes
        a mandatory value — so the same stdin-fallback hazard applies."""
        with pytest.raises(SbatchUsageError, match="requires a value"):
            validate_passthrough_args([tok], OWN_OPTION_SPECS)

    @pytest.mark.parametrize("tok", ["--job-name=x", "--chdir=/tmp"])
    def test_modeled_long_option_with_value_accepted(self, tok):
        assert validate_passthrough_args([tok], OWN_OPTION_SPECS) == [tok]

    def test_every_own_value_taking_long_is_guarded(self):
        """Mechanical completeness check.

        The set is derived from Click at call time rather than listed by
        hand precisely so it cannot drift; a hand-written list was missing
        16 of these. This test fails if the derivation regresses to a
        partial source.
        """
        guarded = []
        for spec in OWN_OPTION_SPECS:
            if not spec.takes_value:
                continue
            for spelling in spec.spellings:
                if not spelling.startswith("--"):
                    continue
                try:
                    validate_passthrough_args([spelling], OWN_OPTION_SPECS)
                except SbatchUsageError:
                    guarded.append(spelling)
        # Every value-taking long srunx defines must be caught when bare.
        expected = {
            s
            for spec in OWN_OPTION_SPECS
            if spec.takes_value
            for s in spec.spellings
            if s.startswith("--")
        }
        assert set(guarded) == expected

    @pytest.mark.parametrize("tok", ["--arr", "--depend", "--comm"])
    def test_bare_abbreviated_value_option_rejected(self, tok):
        """The module docstring advertises ``--sbatch-arg=--arr=1-10`` as the
        way to opt into an abbreviation, so a bare abbreviation is an
        expected input and must be caught the same way."""
        with pytest.raises(SbatchUsageError, match="requires a value"):
            validate_passthrough_args([tok], OWN_OPTION_SPECS)

    @pytest.mark.parametrize("tok", ["-aH", "-a1-10", "--arr=1-10"])
    def test_short_and_abbreviated_with_value_accepted(self, tok):
        assert validate_passthrough_args([tok], OWN_OPTION_SPECS) == [tok]

    @pytest.mark.parametrize("tok", ["-Ateam", "-Jtrain", "-olog.out", "-C gpu"])
    def test_attached_value_ending_in_option_letter_accepted(self, tok):
        """The scan must stop at the first value-taking letter.

        Everything after it is that option's attached value — even when the
        value happens to end in a letter that names another value-taking
        option (``-Ateam`` ends in ``m`` = ``--distribution``, ``-Jtrain``
        in ``n`` = ``--ntasks``, ``-olog.out`` in ``t`` = ``--time``).
        Checking the last character instead rejects all three.
        """
        assert validate_passthrough_args([tok], OWN_OPTION_SPECS) == [tok]

    def test_value_taking_letter_mid_cluster_without_value_rejected(self):
        # -v takes no value, -t does and ends the cluster.
        with pytest.raises(SbatchUsageError, match="requires a value"):
            validate_passthrough_args(["-vt"], OWN_OPTION_SPECS)

    @pytest.mark.parametrize("tok", ["--array=1-10", "--comment=hi"])
    def test_with_value_accepted(self, tok):
        assert validate_passthrough_args([tok], OWN_OPTION_SPECS) == [tok]

    @pytest.mark.parametrize("tok", ["--exclusive", "--hold", "--requeue"])
    def test_valueless_options_still_accepted(self, tok):
        assert validate_passthrough_args([tok], OWN_OPTION_SPECS) == [tok]


class TestRejectExactAndPrefix:
    @pytest.mark.parametrize(
        "token",
        [
            "--parsable",
            "--pars",
            "--test-only",
            "--test-onl",
            "--te",
            "--quiet",
            "--qu",
            "-Q",
            "--wrap=x",
            "--wr",
            "--help",
            "-h",
            "--usage",
            "--version",
            "-V",
        ],
    )
    def test_reject_exact_and_prefix(self, token):
        with pytest.raises(SbatchUsageError):
            validate_passthrough_args([token], OWN_OPTION_SPECS)


class TestRejectNonOptionToken:
    @pytest.mark.parametrize("token", ["foo", "-", "--"])
    def test_reject_non_option_token(self, token):
        with pytest.raises(SbatchUsageError):
            validate_passthrough_args([token], OWN_OPTION_SPECS)


def test_validate_accepts_normal_tokens():
    tokens = ["--array=1-10", "--exclusive", "--qos=normal"]
    assert validate_passthrough_args(tokens, OWN_OPTION_SPECS) == tokens


def test_short_cluster_rejects_hq_and_qh_but_not_jq():
    with pytest.raises(SbatchUsageError):
        validate_passthrough_args(["-HQ"], OWN_OPTION_SPECS)
    with pytest.raises(SbatchUsageError):
        validate_passthrough_args(["-QH"], OWN_OPTION_SPECS)
    # -J takes a value; "Q" here is -J's value, not a real -Q flag.
    assert validate_passthrough_args(["-JQ"], OWN_OPTION_SPECS) == ["-JQ"]


class TestTableInvariants:
    def test_table_disjoint_from_own_options(self):
        own_spellings: set[str] = set()
        for spec in OWN_OPTION_SPECS:
            own_spellings.update(spec.spellings)

        table_spellings: set[str] = set()
        for long, (short, _tv) in SBATCH_OPTIONS.items():
            table_spellings.add(long)
            if short:
                table_spellings.add(short)

        assert table_spellings & own_spellings == set()

    def test_rejected_own_intersection_is_exact(self):
        own_spellings: set[str] = set()
        for spec in OWN_OPTION_SPECS:
            own_spellings.update(spec.spellings)

        rejected_spellings: set[str] = set()
        for long, short in REJECTED_SBATCH_OPTIONS.items():
            rejected_spellings.add(long)
            if short:
                rejected_spellings.add(short)

        assert rejected_spellings & own_spellings == {
            "--quiet",
            "-Q",
            "--wrap",
            "--help",
            "-h",
        }
