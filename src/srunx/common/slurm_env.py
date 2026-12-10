"""Environment of srunx's own ``squeue`` / ``sacct`` state queries.

In the common layer so both the SLURM clients (``srunx.slurm``) and the SSH
integration (``srunx.ssh``) can use it. Re-exported by
:mod:`srunx.slurm.parsing`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

# Without it a long array task expression no longer parses: sacct cuts it at
# 64 bytes and marks the cut with ``...``, squeue's ``%i`` is cut at 31 bytes
# and loses its ``]``. Only 0 prints it in full: a positive N still cuts it at
# N bytes (any value lifts squeue's 31-byte ``%i`` limit).
FULL_ARRAY_ENV: Mapping[str, str] = {"SLURM_BITSTR_LEN": "0"}
# Variables squeue / sacct read as default options (squeue: SQUEUE_STATES,
# SQUEUE_USERS, SQUEUE_ARRAY, SQUEUE_PARTITION, SQUEUE_FORMAT, ...; sacct:
# SACCT_FEDERATION, SACCT_LOCAL). A login profile setting one would filter or
# reshape the rows of srunx's own queries (``SQUEUE_STATES=PENDING`` hides a
# running task, so its array looks pending; ``SQUEUE_PARTITION`` hides a job
# that uses a snapshot from prune), so they are removed for those queries:
# the state queries, snapshot prune / list / lease and the log lookup.
QUERY_ENV_PREFIXES: tuple[str, ...] = ("SQUEUE_", "SACCT_")


def without_env_prefixes(
    environ: Mapping[str, str], prefixes: Sequence[str]
) -> dict[str, str]:
    """*environ* without the variables whose name starts with one of *prefixes*."""
    drop = tuple(prefixes)
    return {k: v for k, v in environ.items() if not k.startswith(drop)}


def query_env(environ: Mapping[str, str]) -> dict[str, str]:
    """*environ* for srunx's own squeue / sacct state queries: without
    :data:`QUERY_ENV_PREFIXES` variables, plus :data:`FULL_ARRAY_ENV`."""
    return {**without_env_prefixes(environ, QUERY_ENV_PREFIXES), **FULL_ARRAY_ENV}


__all__ = [
    "FULL_ARRAY_ENV",
    "QUERY_ENV_PREFIXES",
    "query_env",
    "without_env_prefixes",
]
