"""Tests for srunx.common.slurm_env."""

from __future__ import annotations

from srunx.common.slurm_env import (
    FULL_ARRAY_ENV,
    QUERY_ENV_PREFIXES,
    query_env,
    without_env_prefixes,
)


def test_full_array_env_prints_whole_task_expressions() -> None:
    assert dict(FULL_ARRAY_ENV) == {"SLURM_BITSTR_LEN": "0"}


def test_query_env_prefixes_cover_squeue_and_sacct_defaults() -> None:
    assert QUERY_ENV_PREFIXES == ("SQUEUE_", "SACCT_")


class TestQueryEnv:
    def test_drops_squeue_and_sacct_variables(self) -> None:
        env = query_env(
            {
                "SQUEUE_STATES": "PENDING",
                "SQUEUE_ARRAY": "1",
                "SACCT_FEDERATION": "1",
                "SACCT_LOCAL": "1",
            }
        )
        assert not [k for k in env if k.startswith(("SQUEUE_", "SACCT_"))]

    def test_keeps_other_variables_and_adds_full_array_env(self) -> None:
        env = query_env({"PATH": "/usr/bin", "SLURM_CONF": "/etc/slurm.conf"})
        assert env == {
            "PATH": "/usr/bin",
            "SLURM_CONF": "/etc/slurm.conf",
            "SLURM_BITSTR_LEN": "0",
        }

    def test_full_array_env_wins_over_an_inherited_value(self) -> None:
        assert query_env({"SLURM_BITSTR_LEN": "64"})["SLURM_BITSTR_LEN"] == "0"

    def test_names_that_only_contain_a_prefix_are_kept(self) -> None:
        env = query_env({"SQUEUEX": "1", "MY_SQUEUE_STATES": "1"})
        assert {"SQUEUEX", "MY_SQUEUE_STATES"} <= set(env)

    def test_does_not_modify_its_argument(self) -> None:
        environ = {"SQUEUE_STATES": "PENDING"}
        query_env(environ)
        assert environ == {"SQUEUE_STATES": "PENDING"}


class TestWithoutEnvPrefixes:
    def test_drops_only_the_named_prefixes(self) -> None:
        env = without_env_prefixes(
            {"SQUEUE_PARTITION": "cpu", "SACCT_LOCAL": "1", "SQUEUEX": "1", "A": "b"},
            ("SQUEUE_", "SACCT_"),
        )
        assert env == {"SQUEUEX": "1", "A": "b"}

    def test_no_prefixes_keeps_everything(self) -> None:
        assert without_env_prefixes({"SQUEUE_STATES": "R"}, ()) == {
            "SQUEUE_STATES": "R"
        }
