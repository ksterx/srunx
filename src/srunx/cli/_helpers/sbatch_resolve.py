"""Merge config defaults with a script's ``#SBATCH`` directives (design §6).

``srunx sbatch script.sh`` must not override what the script itself
declares. Values from config layers 2–6 (system / user / cluster /
project defaults) are forwarded to ``sbatch`` only for options the script
does not set and the user did not type; built-in defaults (layer 1) are
never forwarded — Slurm already has its own.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from srunx.cli._helpers.sbatch_helpers import last_option_value, script_sbatch_tokens
from srunx.common.sbatch_options import (
    CPU_OPTIONS,
    GPU_OPTIONS,
    MEM_OPTIONS,
    option_group,
)

# The #SBATCH options srunx understands: canonical long name → short form.
DIRECTIVES: dict[str, str | None] = {
    "--nodes": "-N",
    "--ntasks": "-n",
    "--ntasks-per-node": None,
    "--cpus-per-task": "-c",
    "--gpus-per-node": None,
    "--gres": None,
    "--mem": None,
    "--time": "-t",
    "--partition": "-p",
    "--account": "-A",
    "--qos": "-q",
    "--job-name": "-J",
    "--output": "-o",
    "--error": "-e",
    "--chdir": "-D",
    "--nodelist": "-w",
    "--clusters": "-M",
    # Alternative spellings of resources srunx configures; recognised so an
    # inherited default never contradicts them.
    "--mem-per-cpu": None,
    "--mem-per-gpu": None,
    "--cpus-per-gpu": None,
    "--gpus": "-G",
    "--gpus-per-task": None,
    "--gpus-per-socket": None,
}

# Config key (dotted, as in SrunxConfig.sources) → sbatch option.
CONFIG_OPTIONS: dict[str, str] = {
    "resources.nodes": "--nodes",
    "resources.gpus_per_node": "--gpus-per-node",
    "resources.ntasks_per_node": "--ntasks-per-node",
    "resources.cpus_per_task": "--cpus-per-task",
    "resources.memory_per_node": "--mem",
    "resources.time_limit": "--time",
    "resources.nodelist": "--nodelist",
    "resources.partition": "--partition",
    "work_dir": "--chdir",
}

# A script option that already covers a config key even though the option
# differs (``--gres=gpu:4`` decides GPUs just like ``--gpus-per-node``).
_COVERED_BY: dict[str, tuple[str, ...]] = {
    "--gpus-per-node": GPU_OPTIONS,
    "--mem": MEM_OPTIONS,
    "--cpus-per-task": CPU_OPTIONS,
}


# Real sbatch long options srunx's tables leave out. Known here only so that
# abbreviation expansion treats them as taken: ``--export`` must not be read
# as an abbreviation of ``--export-file``, nor ``--wait`` of
# ``--wait-all-nodes``.
_UNTABLED_SBATCH_OPTIONS = frozenset(
    {
        "--export",
        "--wait",
        "--gres-flags",
        "--profile",
        "--bb",
        "--bbf",
        "--mcs-label",
        "--container",
        "--container-id",
        "--segment",
        "--verbose",
    }
)


def _known_long_options() -> frozenset[str]:
    from srunx.cli._helpers.sbatch_passthrough import (
        REJECTED_SBATCH_OPTIONS,
        SBATCH_OPTIONS,
    )

    return (
        frozenset(DIRECTIVES)
        | frozenset(SBATCH_OPTIONS)
        | frozenset(REJECTED_SBATCH_OPTIONS)
        | _UNTABLED_SBATCH_OPTIONS
    )


def canonical_option(name: str) -> str:
    """Expand an unambiguous sbatch long-option abbreviation (``--part`` →
    ``--partition``), like sbatch's ``getopt_long``. Others are returned as-is.
    """
    if not name.startswith("--"):
        return name
    known = _known_long_options()
    if name in known:
        return name
    matches = [o for o in known if o.startswith(name)]
    return matches[0] if len(matches) == 1 else name


def _expand_short_bundle(tok: str) -> list[str]:
    """``-vp gpu`` → ``-v -p`` (+ value token kept by the caller);
    ``-vpgpu`` → ``-v -p gpu``. Mirrors getopt's short-option bundling."""
    from srunx.cli._helpers.sbatch_passthrough import _ALL_SHORT_TAKES_VALUE

    out: list[str] = []
    body = tok[1:]
    for i, letter in enumerate(body):
        out.append(f"-{letter}")
        if _ALL_SHORT_TAKES_VALUE.get(letter, False):
            rest = body[i + 1 :]
            if rest:
                out.append(rest)
            break
    return out


def canonicalize_tokens(tokens: Sequence[str]) -> list[str]:
    """Expand long abbreviations and short-option bundles."""
    out: list[str] = []
    for tok in tokens:
        if tok.startswith("--"):
            head, sep, rest = tok.partition("=")
            out.append(canonical_option(head) + sep + rest)
        elif tok.startswith("-") and len(tok) > 2:
            out.extend(_expand_short_bundle(tok))
        else:
            out.append(tok)
    return out


def translate_local_paths(args: Sequence[str], mounts: Sequence[Any]) -> list[str]:
    """Rewrite absolute local paths under a mount to their remote location.

    Applied to config-derived ``--chdir`` / ``--output`` / ``--error``
    values before they are sent to a remote ``sbatch``.
    """
    from pathlib import Path

    out: list[str] = []
    for arg in args:
        head, sep, value = arg.partition("=")
        if sep and head in ("--chdir", "--output", "--error") and value.startswith("/"):
            local = Path(value)
            best = None
            for m in mounts:
                root = Path(m.local)
                if local == root or root in local.parents:
                    if best is None or len(str(root)) > len(str(best[0])):
                        best = (root, m.remote)
            if best is not None:
                rel = local.relative_to(best[0])
                remote = best[1].rstrip("/")
                value = remote if str(rel) == "." else f"{remote}/{rel}"
        out.append(head + sep + value)
    return out


def parse_directives(script_text: str) -> dict[str, str]:
    """Return ``{canonical option: value}`` for the understood ``#SBATCH`` options.

    The last occurrence wins, like Slurm. Unambiguous long-option
    abbreviations are expanded first. Unknown options are ignored here and
    left for sbatch to interpret.
    """
    tokens = canonicalize_tokens(
        [t for line in script_sbatch_tokens(script_text) for t in line]
    )
    found: dict[str, str] = {}
    for long, short in DIRECTIVES.items():
        value = last_option_value(tokens, short or "\0", long)
        if value is not None:
            found[long] = value
    return found


def _takes_value(long: str) -> bool:
    from srunx.cli._helpers.sbatch_passthrough import SBATCH_OPTIONS

    if long in SBATCH_OPTIONS:
        return SBATCH_OPTIONS[long][1]
    return long in DIRECTIVES


def _short_to_long() -> dict[str, str]:
    from srunx.cli._helpers.sbatch_passthrough import SBATCH_OPTIONS

    mapping = {short: long for long, short in DIRECTIVES.items() if short}
    for long, (short, _takes) in SBATCH_OPTIONS.items():
        if short:
            mapping.setdefault(short, long)
    return mapping


def option_names(tokens: Sequence[str]) -> dict[str, str]:
    """``{canonical long option: value}`` for every known option in *tokens*.

    Walks the tokens the way sbatch's ``getopt_long`` does, consuming each
    option's value before looking for the next option (so the value of
    ``--comment --exclusive`` is not read as an option). Accepts
    ``--opt=v``, ``--opt v``, ``-x v``, ``-xv``, short bundles and
    unambiguous long abbreviations. Flags map to ``""``. The last occurrence
    wins; unknown options are skipped.
    """
    from srunx.cli._helpers.sbatch_passthrough import _ALL_SHORT_TAKES_VALUE

    shorts = _short_to_long()
    found: dict[str, str] = {}
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        i += 1
        if tok.startswith("--") and tok != "--":
            head, sep, value = tok.partition("=")
            long = canonical_option(head)
            if not sep and _takes_value(long) and i < len(tokens):
                value = tokens[i]
                i += 1
            found[long] = value
        elif tok.startswith("-") and len(tok) > 1:
            body = tok[1:]
            for pos, letter in enumerate(body):
                takes = _ALL_SHORT_TAKES_VALUE.get(letter, False)
                long = shorts.get(f"-{letter}", "")
                value = ""
                if takes:
                    value = body[pos + 1 :]
                    if not value and i < len(tokens):
                        value = tokens[i]
                        i += 1
                if long:
                    found[long] = value
                if takes:
                    break
    return found


def script_options(script_text: str) -> dict[str, str]:
    """:func:`option_names` over a script's ``#SBATCH`` lines."""
    return option_names([t for line in script_sbatch_tokens(script_text) for t in line])


def has_clusters_option(tokens: Sequence[str]) -> bool:
    """True when *tokens* carry sbatch ``-M`` / ``--clusters`` in any spelling.

    Deliberately broad: any long prefix of ``--clusters`` from ``--cl`` on
    (even if sbatch might call it ambiguous), and ``M`` anywhere in a short
    option bundle before the first value-taking letter (``-vMother``).
    """
    from srunx.cli._helpers.sbatch_passthrough import _ALL_SHORT_TAKES_VALUE

    for tok in tokens:
        if tok.startswith("--"):
            name = tok.split("=", 1)[0]
            if len(name) >= 4 and "--clusters".startswith(name):
                return True
            continue
        if tok.startswith("-") and len(tok) > 1:
            for letter in tok[1:]:
                if letter == "M":
                    return True
                if _ALL_SHORT_TAKES_VALUE.get(letter, False):
                    break
    return False


@dataclass
class ScriptMerge:
    """Result of combining config defaults with a script's directives."""

    args: list[str] = field(default_factory=list)
    # ``defaults.sbatch`` options to forward (kept apart from ``args``: they
    # are not paths, and a ``--wrap`` job forwards only these).
    sbatch_args: list[str] = field(default_factory=list)
    forwarded: dict[str, tuple[str, str]] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)


def _config_value(config: object, dotted: str) -> object:
    node = config
    for part in dotted.split("."):
        node = getattr(node, part)
    return node


def merge_script_defaults(
    config: object,
    directives: dict[str, str],
    *,
    explicit_options: set[str],
    script_opts: dict[str, str] | None = None,
) -> ScriptMerge:
    """Forward config values the script and the command line leave unset.

    Args:
        config: The effective :class:`~srunx.common.config.SrunxConfig`
            (its ``sources`` tell built-in values apart from configured ones).
        directives: Output of :func:`parse_directives`.
        explicit_options: sbatch options the user typed (they always win).
        script_opts: Output of :func:`script_options` (every known
            ``#SBATCH`` option, flags included); defaults to *directives*.

    Raises:
        ConfigError: two configured values decide the same thing (e.g.
            ``resources.memory_per_node`` and ``sbatch.mem-per-cpu``).
    """
    sources: dict[str, str] = getattr(config, "sources", {})
    explicit_options = {canonical_option(o) for o in explicit_options}
    result = ScriptMerge()
    for key, option in CONFIG_OPTIONS.items():
        source = sources.get(key)
        if source is None:
            continue  # built-in default: never forwarded
        value = _config_value(config, key)
        if value is None or value == "":
            continue
        covering = _COVERED_BY.get(option, (option,))
        script_value = next((directives[o] for o in covering if o in directives), None)
        if script_value is not None:
            if "[clusters." in source and str(value) != script_value:
                result.warnings.append(
                    f"script sets {option}={script_value} but {source} "
                    f"sets {key} = {value!r}; the script wins"
                )
            continue
        if any(o in explicit_options for o in covering):
            continue
        result.args.append(f"{option}={value}")
        result.forwarded[option] = (str(value), source)

    log_source = sources.get("log_dir")
    if (
        log_source is not None
        and "--output" not in directives
        and "--error" not in directives
        and "--output" not in explicit_options
    ):
        log_dir = getattr(config, "log_dir", None)
        if log_dir:
            pattern = f"{log_dir}/%x_%j.log"
            result.args += [f"--output={pattern}", f"--error={pattern}"]
            result.forwarded["--output"] = (pattern, log_source)

    _merge_sbatch_table(
        config,
        result,
        script_opts if script_opts is not None else directives,
        explicit_options,
    )
    return result


def _merge_sbatch_table(
    config: object,
    result: ScriptMerge,
    script_opts: dict[str, str],
    explicit_options: set[str],
) -> None:
    """Forward ``defaults.sbatch`` entries no script or CLI option covers."""
    from srunx.common.config import ConfigError
    from srunx.common.sbatch_options import config_option_token

    sources: dict[str, str] = getattr(config, "sources", {})
    table: dict[str, str | int | bool] = getattr(config, "sbatch", {}) or {}
    for key, value in table.items():
        option = f"--{key}"
        source = sources.get(f"sbatch.{key}", "config")
        token = config_option_token(key, value)
        shown = "" if value is True else str(value)
        group = option_group(option)
        in_script = [o for o in group if o in script_opts]
        if in_script:
            other = in_script[0]
            if "[clusters." in source and (other, script_opts[other]) != (
                option,
                shown,
            ):
                theirs = other + (
                    f"={script_opts[other]}" if script_opts[other] else ""
                )
                result.warnings.append(
                    f"script sets {theirs} but {source} sets "
                    f"sbatch.{key} = {value!r}; the script wins"
                )
            continue
        if any(o in explicit_options for o in group):
            continue
        clash = next((o for o in group if o != option and o in result.forwarded), None)
        if clash is not None:
            clash_value, clash_source = result.forwarded[clash]
            clash_shown = clash + (f"={clash_value}" if clash_value else "")
            raise ConfigError(
                f"{token} ({source}) conflicts with {clash_shown} "
                f"({clash_source}); unset one of them"
            )
        result.sbatch_args.append(token)
        result.forwarded[option] = (shown, source)


CODE_DIR_ENV = "SRUNX_CODE_DIR"


def code_dir_for(cluster: str, script: Any | None) -> str | None:
    """Where the project's code lives on *cluster* for this submission.

    Exported to the job as ``$SRUNX_CODE_DIR`` so scripts can refer to their
    code the same way whether they run from a synced mount or from a commit
    snapshot (which sets the variable to the snapshot path itself):

    * SSH cluster: the remote root of the mount holding the script, else of
      the project's primary mount;
    * local cluster: the project root;
    * ``None`` when there is no project / mount to point at.
    """
    from pathlib import Path

    from srunx.common.config import load_settings

    settings = load_settings()
    if settings.cluster(cluster).transport == "local":
        return str(settings.project_root) if settings.project_root else None

    from srunx.runtime.submission_plan import resolve_mount_among
    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(cluster)
    if profile is None or not profile.mounts:
        return None
    if script is not None:
        mount = resolve_mount_among(Path(script).expanduser().resolve(), profile.mounts)
        if mount is not None:
            return mount.remote
    primary = next(
        (
            m
            for m in profile.mounts
            if settings.project is not None and m.name == settings.project.name
        ),
        None,
    )
    return primary.remote if primary is not None else None
