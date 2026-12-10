"""sbatch(1) option tables shared by the CLI passthrough and config validation.

Reference: SLURM 24.11 ``sbatch(1)``. See
:mod:`srunx.cli._helpers.sbatch_passthrough` for how the CLI uses them and
for the verification notes. They live in ``common`` so that
:mod:`srunx.common.config` can validate ``defaults.sbatch`` tables against
the same list the command line accepts.
"""

from __future__ import annotations

# long -> (short | None, takes_value)
#
# ``takes_value`` is True only for options sbatch requires a mandatory
# argument for. Options with an *optional* argument (``--exclusive[=...]``,
# ``--nice[=...]``, ``--propagate[=...]``, ``--get-user-env[=...]``,
# ``--no-kill[=...]``) are recorded as False: their value can only be
# supplied via the ``--opt=value`` form, matching getopt_long's
# optional-argument behaviour and preventing e.g. ``--exclusive script.sh``
# from swallowing the script path as its value.
SBATCH_OPTIONS: dict[str, tuple[str | None, bool]] = {
    "--array": ("-a", True),
    "--account": ("-A", True),
    "--dependency": ("-d", True),
    "--qos": ("-q", True),
    "--output": ("-o", True),
    "--error": ("-e", True),
    "--exclusive": (None, False),
    "--begin": ("-b", True),
    "--deadline": (None, True),
    "--mail-type": (None, True),
    "--mail-user": (None, True),
    "--ntasks": ("-n", True),
    "--mem-per-cpu": (None, True),
    "--mem-per-gpu": (None, True),
    "--constraint": ("-C", True),
    "--exclude": ("-x", True),
    "--reservation": (None, True),
    "--comment": (None, True),
    "--requeue": (None, False),
    "--no-requeue": (None, False),
    "--hold": ("-H", False),
    "--nice": (None, False),
    "--priority": (None, True),
    "--signal": (None, True),
    "--switches": (None, True),
    "--distribution": ("-m", True),
    "--overcommit": ("-O", False),
    "--oversubscribe": ("-s", False),
    "--contiguous": (None, False),
    "--threads-per-core": (None, True),
    "--sockets-per-node": (None, True),
    "--cores-per-socket": (None, True),
    "--ntasks-per-core": (None, True),
    "--ntasks-per-socket": (None, True),
    "--gpus": ("-G", True),
    "--gpus-per-task": (None, True),
    "--gpu-bind": (None, True),
    "--gpu-freq": (None, True),
    "--cpus-per-gpu": (None, True),
    "--mincpus": (None, True),
    "--tmp": (None, True),
    "--clusters": ("-M", True),
    "--licenses": ("-L", True),
    "--network": (None, True),
    "--propagate": (None, False),
    "--kill-on-invalid-dep": (None, True),
    "--open-mode": (None, True),
    "--wckey": (None, True),
    "--uid": (None, True),
    "--gid": (None, True),
    "--acctg-freq": (None, True),
    "--batch": (None, True),
    "--delay-boot": (None, True),
    "--extra-node-info": ("-B", True),
    "--get-user-env": (None, False),
    "--ignore-pbs": (None, False),
    "--no-kill": ("-k", False),
    "--power": (None, True),
    "--spread-job": (None, False),
    "--thread-spec": (None, True),
    "--use-min-nodes": (None, False),
    "--wait-all-nodes": (None, True),
    "--input": ("-i", True),
    "--core-spec": ("-S", True),
    "--nodefile": ("-F", True),
    "--time-min": (None, True),
    "--hint": (None, True),
    "--mem-bind": (None, True),
    "--cpu-freq": (None, True),
    "--export-file": (None, True),
    "--prefer": (None, True),
    "--reboot": (None, False),
    "--tres-per-task": (None, True),
    "--tres-bind": (None, True),
}

# long -> short | None. Rejected outright by validate_passthrough_args (R2.5).
#
# Every entry breaks srunx's reading of the submission result. That matters
# more than it sounds: the local path parses the job ID from a whole
# ``--parsable`` line (``_parsable_job_ids`` in ``srunx.slurm.clients.local``)
# and the SSH paths from a whole ``Submitted batch job N`` line
# (``_submitted_job_id`` in ``srunx.ssh.core.slurm``). When either finds no
# ID, srunx cannot name the job it submitted (or tell that nothing was
# submitted, as with ``--test-only``) and reports an unknown outcome instead.
#
#   --parsable   srunx already passes it on the local path; a second one is
#                harmless to sbatch but makes the intent ambiguous, and the
#                SSH paths parse the *human* "Submitted batch job N" line,
#                which --parsable replaces with a bare ID.
#   --test-only  exits 0 without submitting and prints no job ID.
#   --quiet/-Q   suppresses the job-ID output entirely.
#   --wrap       srunx has its own --wrap; a second one bypasses the
#                script/--wrap mutual-exclusion check.
#   --help/-h    prints help instead of submitting.
#   --usage      same.
#   --version/-V same.
REJECTED_SBATCH_OPTIONS: dict[str, str | None] = {
    "--parsable": None,
    "--test-only": None,
    "--quiet": "-Q",
    "--wrap": None,
    "--help": "-h",
    "--usage": None,
    "--version": "-V",
}

# Options whose argument is optional (``--exclusive[=user]``): a value can
# only be attached with ``=``. Every other ``takes_value=False`` entry in
# SBATCH_OPTIONS is a pure flag.
OPTIONAL_VALUE_OPTIONS: frozenset[str] = frozenset(
    {"--exclusive", "--nice", "--propagate", "--get-user-env", "--no-kill"}
)

# Options that decide the same thing. When the script or the command line
# sets any member, a configured default for another member is not forwarded
# (sbatch would reject the pair, or the command-line default would silently
# beat the script). A higher config layer setting one member also replaces a
# lower layer's other members.
GPU_OPTIONS = (
    "--gpus-per-node",
    "--gres",
    "--gpus",
    "--gpus-per-task",
    "--gpus-per-socket",
)
MEM_OPTIONS = ("--mem", "--mem-per-cpu", "--mem-per-gpu")
CPU_OPTIONS = ("--cpus-per-task", "--cpus-per-gpu")
EQUIVALENT_GROUPS: tuple[frozenset[str], ...] = (
    frozenset(GPU_OPTIONS),
    frozenset(MEM_OPTIONS),
    frozenset(CPU_OPTIONS),
    frozenset({"--requeue", "--no-requeue"}),
    frozenset({"--exclusive", "--oversubscribe"}),
)


def option_group(option: str) -> frozenset[str]:
    """Every option equivalent to *option* (itself included)."""
    for group in EQUIVALENT_GROUPS:
        if option in group:
            return group
    return frozenset({option})


# Table options that cannot be configured as ``defaults.sbatch`` entries,
# with the reason shown in the validation error.
NOT_CONFIGURABLE: dict[str, str] = {
    "--clusters": "choose the target cluster with --cluster / the cluster's own table",
    "--output": "use log_dir",
    "--error": "use log_dir",
}


def config_option_error(key: object, value: object) -> str | None:
    """Why ``defaults.sbatch.<key> = <value>`` is invalid, or ``None``.

    Keys are sbatch long option names without the leading ``--``
    (``exclude``, ``account``, ``requeue``). Values: a string or integer for
    value-taking options, ``true`` for flags, either for optional-argument
    options. ``false`` is rejected because it cannot mean "pass the opposite"
    in general; drop an inherited option with ``unset`` instead.
    """
    if not isinstance(key, str) or not key or key.startswith("-"):
        return f"sbatch.{key}: write the option name without leading dashes"
    option = f"--{key}"
    if option in REJECTED_SBATCH_OPTIONS:
        return f"sbatch.{key}: --{key} is never allowed (it breaks job-ID parsing)"
    if option not in SBATCH_OPTIONS:
        return (
            f"sbatch.{key}: unknown or srunx-managed option --{key} "
            "(use the full sbatch long name; resources such as partition, "
            "time or mem belong under resources.*)"
        )
    if option in NOT_CONFIGURABLE:
        return f"sbatch.{key}: not configurable here; {NOT_CONFIGURABLE[option]}"
    takes_value = SBATCH_OPTIONS[option][1]
    if value is False:
        return (
            f"sbatch.{key} = false is not supported; remove it with unset "
            "(or set the opposite option, e.g. no-requeue = true)"
        )
    if value is True:
        if takes_value:
            return f"sbatch.{key} requires a value, not true"
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return f"sbatch.{key} must be a string, an integer or true"
    if isinstance(value, str) and (value == "" or "\n" in value or "\0" in value):
        return f"sbatch.{key} must be a non-empty single-line string"
    if not takes_value and option not in OPTIONAL_VALUE_OPTIONS:
        return f"sbatch.{key} is a flag; set it to true"
    return None


def config_option_token(key: str, value: str | int | bool) -> str:
    """The sbatch argument for a validated ``defaults.sbatch`` entry."""
    return f"--{key}" if value is True else f"--{key}={value}"
