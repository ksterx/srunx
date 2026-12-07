"""Validation of passthrough sbatch tokens and srunx's own option table.

Framework-free (no Typer / Rich / Click): the CLI and MCP both validate the
final ``--sbatch-arg`` list here before any I/O.

* :data:`OWN_OPTION_SPECS` -- the spellings of srunx's own ``sbatch`` options
  and whether each takes a value. A native sbatch option srunx models itself
  (``--job-name``, ``--mem``, ``--gres`` ...) is absent from
  :data:`~srunx.common.sbatch_options.SBATCH_OPTIONS`, yet a raw
  ``--sbatch-arg=--job-name`` still reaches sbatch, where it takes a mandatory
  value. The CLI's Typer parameters are the source of truth;
  ``tests/runtime/sbatch/test_options.py`` fails when this table drifts from
  them.
* :func:`validate_passthrough_args` -- enforces the token-format rule and the
  reject list against the final list of passthrough tokens, whether they were
  rewritten from native spellings by the CLI or typed by hand.

Long-option abbreviations (``getopt_long`` style, e.g. ``--arr=1-10``) are
resolved here in two places: the reject list (real sbatch would resolve a
rejected option's abbreviation the same way, so refusing to recognize it
would let a rejected option slip through under a shortened spelling) and the
"value-taking option left bare" check (``--sbatch-arg=--arr=1-10`` is the
advertised way to use an abbreviation, so a bare ``--arr`` is an expected
input).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from srunx.common.sbatch_options import (
    REJECTED_SBATCH_OPTIONS,
    SBATCH_OPTIONS,
)
from srunx.runtime.sbatch.errors import SbatchUsageError

SBATCH_ARG_OPT = "--sbatch-arg"
SCRIPT_ARG_OPT = "--script-arg"

# Every real sbatch(1) short option that takes a mandatory argument, used
# only to decompose a raw short-option cluster (e.g. ``-JQ``) into its
# individual letters for the reject check in
# ``_short_cluster_contains_rejected``. This intentionally includes short
# spellings srunx models as "own" (``-J``/``--job-name``,
# ``-N``/``--nodes``, ...) as well as passthrough-table shorts, because a
# raw cluster passed manually via ``--sbatch-arg=-JQ`` must be decomposed
# using real sbatch semantics regardless of which side of the own/table
# split a given letter falls on.
_OWN_SHORT_TAKES_VALUE: dict[str, bool] = {
    "D": True,
    "J": True,
    "N": True,
    "c": True,
    "p": True,
    "t": True,
    "w": True,
    "Q": False,
    "h": False,
    "v": False,
}


def _all_short_takes_value() -> dict[str, bool]:
    merged = dict(_OWN_SHORT_TAKES_VALUE)
    for _long, (short, takes_value) in SBATCH_OPTIONS.items():
        if short:
            merged[short.lstrip("-")] = takes_value
    return merged


ALL_SHORT_TAKES_VALUE: dict[str, bool] = _all_short_takes_value()
_REJECTED_SHORT_LETTERS: frozenset[str] = frozenset(
    short.lstrip("-") for short in REJECTED_SBATCH_OPTIONS.values() if short
)


@dataclass(frozen=True)
class OwnOptionSpec:
    """A srunx-native option's spellings + whether it consumes a value."""

    spellings: frozenset[str]
    takes_value: bool


OWN_OPTION_SPECS: tuple[OwnOptionSpec, ...] = (
    OwnOptionSpec(frozenset({"--wrap"}), True),
    OwnOptionSpec(frozenset({"--cluster"}), True),
    OwnOptionSpec(frozenset({"--project"}), True),
    OwnOptionSpec(frozenset({"--unset"}), True),
    OwnOptionSpec(frozenset({"--yes", "-y"}), False),
    OwnOptionSpec(frozenset({"--quiet", "-Q"}), False),
    OwnOptionSpec(frozenset({"--job-name", "-J"}), True),
    OwnOptionSpec(frozenset({"--log-dir"}), True),
    OwnOptionSpec(frozenset({"--chdir", "-D"}), True),
    OwnOptionSpec(frozenset({"--nodes", "-N"}), True),
    OwnOptionSpec(frozenset({"--gpus-per-node"}), True),
    OwnOptionSpec(frozenset({"--gres"}), True),
    OwnOptionSpec(frozenset({"--ntasks-per-node"}), True),
    OwnOptionSpec(frozenset({"--cpus-per-task", "-c"}), True),
    OwnOptionSpec(frozenset({"--mem"}), True),
    OwnOptionSpec(frozenset({"--time", "-t"}), True),
    OwnOptionSpec(frozenset({"--nodelist", "-w"}), True),
    OwnOptionSpec(frozenset({"--partition", "-p"}), True),
    OwnOptionSpec(frozenset({"--conda"}), True),
    OwnOptionSpec(frozenset({"--venv"}), True),
    OwnOptionSpec(frozenset({"--container"}), True),
    OwnOptionSpec(frozenset({"--container-runtime"}), True),
    OwnOptionSpec(frozenset({"--no-container"}), False),
    OwnOptionSpec(frozenset({"--env"}), True),
    OwnOptionSpec(frozenset({"--dry-run"}), False),
    OwnOptionSpec(frozenset({"--wait"}), False),
    OwnOptionSpec(frozenset({"--slack"}), False),
    OwnOptionSpec(frozenset({"--endpoint"}), True),
    OwnOptionSpec(frozenset({"--preset"}), True),
    OwnOptionSpec(frozenset({"--template"}), True),
    OwnOptionSpec(frozenset({"--no-sync", "--sync"}), False),
    OwnOptionSpec(frozenset({"--force-sync"}), False),
    OwnOptionSpec(frozenset({"--snapshot"}), False),
    OwnOptionSpec(frozenset({"--snapshot-rev"}), True),
    OwnOptionSpec(frozenset({"--verbose", "-v"}), False),
    OwnOptionSpec(frozenset({"--sbatch-arg"}), True),
    OwnOptionSpec(frozenset({"--script-arg"}), True),
    OwnOptionSpec(frozenset({"--help", "-h"}), False),
)


def _rejected_reason(head: str) -> str | None:
    """Return the rejected long name ``head`` matches (exact or true
    getopt_long-style prefix), or ``None``."""
    for rejected_long in REJECTED_SBATCH_OPTIONS:
        if rejected_long.startswith(head):
            return rejected_long
    return None


def _canonical_long(head: str) -> str | None:
    """Resolve a passthrough long name to its :data:`SBATCH_OPTIONS` key,
    accepting a unique ``getopt_long``-style abbreviation.

    Returns ``None`` when ``head`` matches no table entry, or when an
    abbreviation is ambiguous (real sbatch errors on those too, so leaving
    it unresolved and letting sbatch report it is the honest outcome).
    """
    if head in SBATCH_OPTIONS:
        return head
    matches = [long for long in SBATCH_OPTIONS if long.startswith(head)]
    return matches[0] if len(matches) == 1 else None


def _short_cluster_missing_value(body: str) -> str | None:
    """Return the letter of a value-taking short option left without a value.

    Scans a raw short-option cluster body (no leading ``-``) the way
    getopt does: letter by letter until the first option that takes a
    mandatory value, at which point the remainder of the cluster *is*
    that value. Returns the offending letter only when that option ends
    the cluster (``-a``, ``-vt``), and ``None`` otherwise — including
    when a value is attached (``-a1-10``, ``-Ateam``).
    """
    for pos, c in enumerate(body):
        if ALL_SHORT_TAKES_VALUE.get(c, False):
            return c if pos + 1 == len(body) else None
    return None


def _short_cluster_rejected_letter(body: str) -> str | None:
    """Scan a raw short-option cluster body (no leading ``-``) letter by
    letter, stopping at the first value-taking option (the remainder is
    that option's attached value, not further option letters). Returns the
    first rejected letter found, or ``None``."""
    for c in body:
        if c in _REJECTED_SHORT_LETTERS:
            return c
        if ALL_SHORT_TAKES_VALUE.get(c, False):
            break
    return None


def validate_passthrough_args(
    tokens: Sequence[str],
    own: Sequence[OwnOptionSpec] = OWN_OPTION_SPECS,
) -> list[str]:
    """Validate ``--sbatch-arg`` values: format (R2.6) then reject list (R2.5).

    ``own`` defaults to :data:`OWN_OPTION_SPECS`, the options srunx models
    itself. The CLI passes its own specs, derived from the live Typer options,
    so a test can compare them with this table; a caller that passes a partial
    sequence would skip the omitted srunx-own options.

    Called once, against the final ``--sbatch-arg`` list. Raises
    :class:`~srunx.runtime.sbatch.errors.SbatchUsageError` (with the option
    name as ``param_hint``) on the first violation found.
    """
    for tok in tokens:
        if tok in ("-", "--") or not tok.startswith("-"):
            raise SbatchUsageError(
                f"--sbatch-arg value must be a single sbatch option token "
                f"starting with '-' (got {tok!r}).",
                param_hint=SBATCH_ARG_OPT,
            )

        head = tok.split("=", 1)[0]
        if head.startswith("--"):
            rejected = _rejected_reason(head)
            if rejected is not None:
                raise SbatchUsageError(
                    f"sbatch option {head!r} is not allowed via --sbatch-arg "
                    f"(resolves to rejected option {rejected!r}).",
                    param_hint=SBATCH_ARG_OPT,
                )
            # A value-taking option left bare must be rejected HERE, before
            # any transport or sync work. Passing it on is not a harmless
            # "sbatch will complain" case: sbatch consumes the following
            # script path as the option's value, is left with no batch
            # script, and falls back to reading one from stdin — which
            # hangs an interactive shell or submits whatever is piped in.
            #
            # Resolve abbreviations first (``--arr`` -> ``--array``): the
            # module docstring advertises ``--sbatch-arg=--arr=1-10`` as the
            # supported way to opt into an abbreviation, so a bare ``--arr``
            # is an expected input, not an exotic one.
            canonical = _canonical_long(head)
            own_long_takes_value = any(
                head in spec.spellings and spec.takes_value for spec in own
            )
            needs_value = (
                canonical is not None and SBATCH_OPTIONS[canonical][1]
            ) or own_long_takes_value
            if needs_value and "=" not in tok:
                raise SbatchUsageError(
                    f"sbatch option {head!r} requires a value (use {head}=<value>).",
                    param_hint=SBATCH_ARG_OPT,
                )
        else:
            rejected_letter = _short_cluster_rejected_letter(head[1:])
            if rejected_letter is not None:
                raise SbatchUsageError(
                    f"sbatch option {tok!r} is not allowed via --sbatch-arg "
                    f"(contains rejected short option '-{rejected_letter}').",
                    param_hint=SBATCH_ARG_OPT,
                )
            # Same stdin-fallback hazard via the short spelling. Scan from
            # the START and stop at the first value-taking letter: every
            # character after it is that option's attached value, not more
            # option letters. Looking at the LAST character instead would
            # reject ``-Ateam`` / ``-Jtrain`` / ``-olog.out``, whose values
            # merely happen to end in a letter that names a value-taking
            # option (``m``, ``n``, ``t``).
            missing_value_letter = _short_cluster_missing_value(head[1:])
            if missing_value_letter is not None and "=" not in tok:
                raise SbatchUsageError(
                    f"sbatch option '-{missing_value_letter}' requires a value "
                    f"(use -{missing_value_letter}<value>).",
                    param_hint=SBATCH_ARG_OPT,
                )

    return list(tokens)
