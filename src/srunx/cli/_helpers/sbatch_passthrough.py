"""sbatch(1) option table + argv rewrite for ``srunx sbatch``.

Reference: SLURM 24.11 ``sbatch(1)``.

Verified against a live ``sbatch`` (SLURM 23.11.6) by diffing this table
against ``sbatch --help``: zero mismatches on ``takes_value`` and zero on
short spellings — the two properties that would misparse an argument if
wrong. Nine entries are absent from that build's ``--help``; eight of them
(``--network``, ``--kill-on-invalid-dep``, ``--open-mode``,
``--acctg-freq``, ``--batch``, ``--extra-node-info``, ``--wait-all-nodes``,
``--prefer``) exist anyway and are merely omitted from its condensed help
text. ``--export-file`` is genuinely unknown to 23.11.6 and is kept here
for newer builds: an older sbatch answers "unrecognized option" and stops,
which is a clean failure, not a silent misparse.

Known limitation (not fixed here): array job IDs (``123_4``) are parsed
with ``int()`` in ``srunx.slurm.clients._ssh_queries`` — ``int("123_4")``
is 1234 (Python's numeric-literal digit separator), so array jobs are
mis-tracked by ``squeue``/``history`` once ``--array`` is submitted
through this passthrough. Accepting ``--array`` here does not fix that
downstream bug; it is tracked separately.

Design (see plan.md for the full rationale):

* :data:`SBATCH_OPTIONS` — sbatch options srunx does not model itself,
  accepted verbatim. ``srunx`` options always win (see
  :func:`rewrite_sbatch_argv`), so this table is disjoint from srunx's own
  spellings by construction (tested in
  ``tests/runtime/sbatch/test_options.py``).
* :data:`REJECTED_SBATCH_OPTIONS` — sbatch options rejected outright
  because they would break srunx's reading of the submission result. The
  per-option reason is recorded in a comment directly above the table.
* :func:`rewrite_sbatch_argv` — pure ``argv -> argv`` rewrite run *before*
  Click parses ``sbatch``'s arguments (:class:`SbatchCommand`). Recognized
  sbatch spellings are normalized into ``--sbatch-arg=<token>``; srunx's
  own spellings and anything unrecognized pass through untouched.
* ``validate_passthrough_args`` (now in :mod:`srunx.runtime.sbatch.options`)
  — enforces the token-format rule (R2.6) and the reject list (R2.5)
  against the final ``--sbatch-arg`` list, whether those tokens came from
  the rewrite above or were typed by hand.

Long-option abbreviations (``getopt_long`` style, e.g. ``--arr=1-10`` for
``--array=1-10``) are intentionally **not** accepted by
:func:`rewrite_sbatch_argv` — an abbreviated spelling that doesn't match
any entry in :data:`SBATCH_OPTIONS` / :data:`REJECTED_SBATCH_OPTIONS`
falls through untouched and Click reports "No such option" (simple and
safe; use ``--sbatch-arg=--arr=1-10`` to opt in to an abbreviation
explicitly). :func:`validate_passthrough_args` *does* resolve abbreviations
for the tokens it is handed, in two places: the reject list (real sbatch
would resolve a rejected option's abbreviation the same way, so refusing to
recognize it here would let a rejected option slip through under a shortened
spelling) and the "value-taking option left bare" check (since the
``--sbatch-arg=--arr=1-10`` form above is the advertised way to use an
abbreviation, a bare ``--arr`` is an expected input).

Table scope (R3.1b) — explicitly excluded:

* ``--overlap`` — ``srun``-only; ``sbatch`` has no such option.
* ``--container`` — srunx already uses this spelling for its own container
  configuration (``--container=<image or key=value list>``); accepting
  the sbatch spelling too would collide.
* ``-W`` / ``--wait`` — srunx's own ``--wait`` blocks the CLI on job
  completion; sbatch's ``-W``/``--wait`` has the scheduler itself block
  until the job completes. Different meanings, so the sbatch spelling is
  not exposed (a bare ``-W`` on the srunx CLI is just unknown -> exit 2).
  (Note: ``--wait-all-nodes`` is a *different* sbatch option — it delays
  job start until all allocated nodes are booted — and **is** in the
  table; only ``-W``/``--wait`` itself is excluded.)
* ``-v`` / ``--verbose`` is srunx's own verbose flag (own always wins —
  see :func:`rewrite_sbatch_argv`), so ``srunx sbatch -v`` controls
  srunx's own output, not sbatch's ``-v``/``--verbose``.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any, cast

import typer

from srunx.cli._helpers.click_compat import OptionLike, is_option
from srunx.common.sbatch_options import REJECTED_SBATCH_OPTIONS, SBATCH_OPTIONS
from srunx.runtime.sbatch.options import (
    SBATCH_ARG_OPT,
    SCRIPT_ARG_OPT,
    OwnOptionSpec,
)


def own_option_specs(params: Iterable[Any]) -> tuple[OwnOptionSpec, ...]:
    """Derive :class:`OwnOptionSpec` entries from a command's Click params.

    ``params`` is deliberately untyped: the concrete parameter class
    depends on which Click the installed typer builds its commands from
    (see :mod:`srunx.cli._helpers.click_compat`), so no single annotation
    is correct across supported typer versions.

    Only option parameters contribute (the positional ``script``
    argument is excluded — it's not a flag spelling to protect).
    ``takes_value`` mirrors Click's own notion of "does this option
    consume the next token": true unless the option is a flag or a
    counter.

    The option test goes through
    :func:`~srunx.cli._helpers.click_compat.is_option` rather than
    ``isinstance(param, click.Option)``: from typer 0.26 on, typer builds
    commands from its own vendored Click, and a bare ``click.Option``
    test matches none of them — leaving this function empty and handing
    every srunx-native flag to the sbatch passthrough rewrite.
    """
    specs: list[OwnOptionSpec] = []
    for param in params:
        if not is_option(param):
            continue
        option = cast(OptionLike, param)
        spellings = frozenset((*option.opts, *option.secondary_opts))
        takes_value = not option.is_flag and not getattr(option, "count", False)
        specs.append(OwnOptionSpec(spellings=spellings, takes_value=takes_value))
    return tuple(specs)


def _short_to_long_table() -> dict[str, tuple[str, bool]]:
    """``-x`` -> (long name, takes_value) for both tables (no collisions)."""
    mapping: dict[str, tuple[str, bool]] = {}
    for long, (short, takes_value) in SBATCH_OPTIONS.items():
        if short:
            mapping[short] = (long, takes_value)
    for long, short in REJECTED_SBATCH_OPTIONS.items():
        if short:
            mapping[short] = (long, False)
    return mapping


def rewrite_sbatch_argv(args: Sequence[str], own: Sequence[OwnOptionSpec]) -> list[str]:
    """Rewrite ``sbatch`` argv so recognized native options reach sbatch.

    Pure function: no side effects, no exceptions raised for unrecognized
    tokens (those are left untouched for Click to reject as usual). See
    the module docstring for the design and R3.2 for the token
    classification rules this implements.
    """
    own_lookup: dict[str, bool] = {}
    for spec in own:
        for spelling in spec.spellings:
            own_lookup[spelling] = spec.takes_value

    short_to_long = _short_to_long_table()

    out: list[str] = []
    i = 0
    n = len(args)
    seen_dashdash = False

    while i < n:
        tok = args[i]

        if seen_dashdash or (tok != "--" and not tok.startswith("-")) or tok == "-":
            # First bare positional is the script; like real sbatch, every
            # later token belongs to the script, not to srunx.
            script_args = [f"{SCRIPT_ARG_OPT}={a}" for a in args[i + 1 :]]
            tail = ["--", tok] if seen_dashdash else [tok]
            return [*out, *script_args, *tail]

        if tok == "--":
            seen_dashdash = True
            i += 1
            continue

        if tok.startswith("--"):
            head, _eq, inline_value = tok.partition("=")
            has_inline = "=" in tok

            if head in own_lookup:
                out.append(tok)
                i += 1
                if not has_inline and own_lookup[head] and i < n:
                    out.append(args[i])
                    i += 1
                continue

            in_table = head in SBATCH_OPTIONS
            in_rejected = head in REJECTED_SBATCH_OPTIONS
            if in_table or in_rejected:
                takes_value = SBATCH_OPTIONS[head][1] if in_table else False
                if has_inline:
                    out.append(f"{SBATCH_ARG_OPT}={head}={inline_value}")
                    i += 1
                elif takes_value:
                    if i + 1 < n:
                        out.append(f"{SBATCH_ARG_OPT}={head}={args[i + 1]}")
                        i += 2
                    else:
                        # Trailing value-less occurrence: leave it bare so
                        # downstream validation / sbatch itself reports the
                        # missing-value error (I4-2).
                        out.append(f"{SBATCH_ARG_OPT}={head}")
                        i += 1
                else:
                    out.append(f"{SBATCH_ARG_OPT}={head}")
                    i += 1
                continue

            out.append(tok)
            i += 1
            continue

        if tok.startswith("-") and tok not in ("-", "--"):
            body = tok[1:]
            pos = 0
            body_len = len(body)
            consumed_next = False
            while pos < body_len:
                c = body[pos]
                short = f"-{c}"
                if short in own_lookup:
                    takes_value = own_lookup[short]
                    out.append(short)
                    pos += 1
                    if takes_value:
                        if pos < body_len:
                            out.append(body[pos:])
                            pos = body_len
                        elif i + 1 < n:
                            out.append(args[i + 1])
                            consumed_next = True
                        break
                    continue

                long_name, takes_value = short_to_long.get(short, (None, False))
                if long_name is None:
                    # Unknown short char: leave the remainder untouched
                    # for Click to reject.
                    out.append(f"-{body[pos:]}")
                    pos = body_len
                    break
                if not takes_value:
                    # A valueless flag does NOT swallow the rest of the
                    # cluster: getopt_long keeps scanning, so ``-HO`` is
                    # ``--hold --overcommit``, not ``--hold=O``.
                    out.append(f"{SBATCH_ARG_OPT}={long_name}")
                    pos += 1
                    continue
                if pos + 1 < body_len:
                    out.append(f"{SBATCH_ARG_OPT}={long_name}={body[pos + 1 :]}")
                elif i + 1 < n:
                    out.append(f"{SBATCH_ARG_OPT}={long_name}={args[i + 1]}")
                    consumed_next = True
                else:
                    out.append(f"{SBATCH_ARG_OPT}={long_name}")
                pos = body_len
                break

            i += 2 if consumed_next else 1
            continue

    if seen_dashdash:
        out.append("--")
    return out


class SbatchCommand(typer.core.TyperCommand):
    """``sbatch`` Click command with the native-option-passthrough rewrite.

    Overrides :meth:`parse_args` — the earliest Click hook that sees the
    raw argv — to rewrite recognized sbatch spellings into
    ``--sbatch-arg=<token>`` *before* Click's own parser runs. This keeps
    ``main()`` and ``CliRunner.invoke`` on the exact same code path (R3.4).
    """

    def parse_args(self, ctx: Any, args: list[str]) -> list[str]:  # noqa: ANN401 — ctx's class tracks the installed typer's Click (see click_compat)
        own = own_option_specs(self.get_params(ctx))
        return super().parse_args(ctx, rewrite_sbatch_argv(args, own))
