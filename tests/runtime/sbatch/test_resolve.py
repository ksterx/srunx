"""Tests for ``srunx.runtime.sbatch.resolve``: defaults.sbatch forwarding,
``#SBATCH`` scanning and offline job-name resolution."""

from __future__ import annotations

from pathlib import Path

import pytest

from srunx.common.config import ConfigError, SrunxConfig
from srunx.runtime.sbatch.resolve import (
    last_option_value,
    merge_script_defaults,
    option_names,
    resolve_job_name,
    script_job_name,
    script_job_name_from_text,
    script_options,
    script_sbatch_tokens,
)

CLUSTER = "/u/config.toml [clusters.c]"


def _config(sbatch: dict, sources: dict[str, str] | None = None, **values):
    cfg = SrunxConfig.model_validate({"sbatch": sbatch, **values})
    cfg.sources = sources or {f"sbatch.{k}": CLUSTER for k in sbatch}
    return cfg


class TestOptionNames:
    @pytest.mark.parametrize(
        "tokens",
        [
            ["--exclude=n1"],
            ["--exclude", "n1"],
            ["-x", "n1"],
            ["-xn1"],
            ["--exclud=n1"],
            ["-Hxn1"],
        ],
    )
    def test_spellings(self, tokens):
        assert option_names(tokens)["--exclude"] == "n1"

    def test_values_are_consumed_before_next_option(self):
        found = option_names(["--comment", "--exclusive", "-J", "-x"])
        assert found == {"--comment": "--exclusive", "--job-name": "-x"}

    def test_flags(self):
        assert option_names(["--requeue", "-H"]) == {"--requeue": "", "--hold": ""}

    def test_script(self):
        text = "#!/bin/bash\n#SBATCH --no-requeue\n#SBATCH -A team\necho\n"
        assert script_options(text) == {"--no-requeue": "", "--account": "team"}


class TestMergeSbatchTable:
    def test_forwarded_with_source(self):
        cfg = _config({"exclude": "n[1-4]", "requeue": True})
        merge = merge_script_defaults(cfg, {}, explicit_options=set())
        assert merge.sbatch_args == ["--exclude=n[1-4]", "--requeue"]
        assert merge.forwarded["--exclude"] == ("n[1-4]", CLUSTER)
        assert merge.forwarded["--requeue"] == ("", CLUSTER)

    def test_script_equivalent_wins_with_warning(self):
        cfg = _config({"requeue": True, "account": "a"})
        merge = merge_script_defaults(
            cfg,
            {},
            explicit_options=set(),
            script_opts={"--no-requeue": "", "--account": "a"},
        )
        assert merge.sbatch_args == []
        # only the contradicting option warns
        assert len(merge.warnings) == 1 and "--no-requeue" in merge.warnings[0]

    def test_no_warning_for_non_cluster_source(self):
        cfg = _config({"requeue": True}, {"sbatch.requeue": "/u/config.toml"})
        merge = merge_script_defaults(
            cfg, {}, explicit_options=set(), script_opts={"--no-requeue": ""}
        )
        assert merge.warnings == []

    def test_cli_equivalent_wins(self):
        cfg = _config({"mem-per-cpu": "4G", "exclude": "n1"})
        merge = merge_script_defaults(cfg, {}, explicit_options={"--mem", "--exclude"})
        assert merge.sbatch_args == []

    def test_script_mem_covers_mem_per_cpu(self):
        cfg = _config({"mem-per-cpu": "4G"})
        merge = merge_script_defaults(cfg, {"--mem": "8G"}, explicit_options=set())
        assert merge.sbatch_args == []

    def test_conflict_with_configured_resource(self):
        cfg = _config(
            {"mem-per-cpu": "4G"},
            {"sbatch.mem-per-cpu": CLUSTER, "resources.memory_per_node": "/u"},
            resources={"memory_per_node": "8G"},
        )
        with pytest.raises(ConfigError, match="mem-per-cpu"):
            merge_script_defaults(cfg, {}, explicit_options=set())

    def test_no_conflict_when_script_covers_resource_group(self):
        cfg = _config(
            {"mem-per-cpu": "4G"},
            {"sbatch.mem-per-cpu": CLUSTER, "resources.memory_per_node": "/u"},
            resources={"memory_per_node": "8G"},
        )
        merge = merge_script_defaults(cfg, {"--mem": "1G"}, explicit_options=set())
        assert merge.sbatch_args == [] and "--mem" not in merge.forwarded


class TestReviewRegressions:
    def test_untabled_options_are_not_read_as_abbreviations(self):
        assert option_names(["--export=NONE"]) == {"--export": "NONE"}
        assert option_names(["--wait"]) == {"--wait": ""}
        assert script_options("#SBATCH --export=NONE\n") == {"--export": "NONE"}

    def test_script_export_does_not_hide_export_file_default(self):
        cfg = _config({"export-file": "/site/env"})
        merge = merge_script_defaults(
            cfg, {}, explicit_options=set(), script_opts={"--export": "NONE"}
        )
        assert merge.sbatch_args == ["--export-file=/site/env"]

    def test_conflict_message_for_flags_has_no_stray_equals(self):
        cfg = _config(
            {"mem-per-cpu": "4G"},
            {"sbatch.mem-per-cpu": CLUSTER, "resources.memory_per_node": "/u"},
            resources={"memory_per_node": "8G"},
        )
        with pytest.raises(ConfigError, match=r"conflicts with --mem=8G \(/u\)"):
            merge_script_defaults(cfg, {}, explicit_options=set())


def _write(tmp_path: Path, body: str, name: str = "job.sbatch") -> Path:
    p = tmp_path / name
    p.write_text(body)
    return p


def testscript_job_name_equals_form(tmp_path: Path) -> None:
    script = _write(tmp_path, "#!/bin/bash\n#SBATCH --job-name=g4_26b\necho hi\n")
    assert script_job_name(script) == "g4_26b"


def testscript_job_name_space_form(tmp_path: Path) -> None:
    script = _write(tmp_path, "#!/bin/bash\n#SBATCH --job-name my_job\necho hi\n")
    assert script_job_name(script) == "my_job"


def testscript_job_name_short_flag_forms(tmp_path: Path) -> None:
    assert script_job_name(_write(tmp_path, "#SBATCH -J short1\n")) == "short1"
    assert script_job_name(_write(tmp_path, "#SBATCH -Jshort2\n")) == "short2"


def testscript_job_name_last_directive_wins(tmp_path: Path) -> None:
    script = _write(
        tmp_path,
        "#!/bin/bash\n#SBATCH --job-name=first\n#SBATCH --job-name=second\necho hi\n",
    )
    assert script_job_name(script) == "second"


def testscript_job_name_stops_at_first_command(tmp_path: Path) -> None:
    # A ``--job-name`` appearing AFTER the first executable line is not a
    # directive SLURM would honour, so we must not pick it up.
    script = _write(
        tmp_path,
        "#!/bin/bash\necho start\n#SBATCH --job-name=too_late\n",
    )
    assert script_job_name(script) is None


def testscript_job_name_none_when_absent(tmp_path: Path) -> None:
    script = _write(tmp_path, "#!/bin/bash\n#SBATCH --nodes=2\necho hi\n")
    assert script_job_name(script) is None


def testscript_job_name_unreadable_returns_none(tmp_path: Path) -> None:
    assert script_job_name(tmp_path / "does-not-exist.sbatch") is None


# ── Unit: name resolution + injection decision ────────────────────────


def testscript_job_name_from_text_directive() -> None:
    text = "#!/bin/bash\n#SBATCH -J first\n#SBATCH --job-name=second\necho hi\n"
    assert script_job_name_from_text(text) == "second"


def testscript_job_name_from_text_stops_at_first_command() -> None:
    text = "#!/bin/bash\necho hi\n#SBATCH --job-name=late\n"
    assert script_job_name_from_text(text) is None


def test_script_sbatch_tokens_text_lines() -> None:
    text = "#!/bin/sh\n\n#SBATCH -D /w -o 'a b'\n# note\n#SBATCH --error=e\nrun\n"
    assert script_sbatch_tokens(text) == [
        ["-D", "/w", "-o", "a b"],
        ["--error=e"],
    ]


def test_script_sbatch_tokens_text_skips_unsplittable_line() -> None:
    assert script_sbatch_tokens("#SBATCH --x='oops\n#SBATCH -J ok\n") == [["-J", "ok"]]


def testresolve_job_name_script_text_ignores_local_file(tmp_path: Path) -> None:
    missing = tmp_path / "absent.sbatch"
    assert resolve_job_name(
        missing,
        "job",
        cli_name_explicit=False,
        script_text="#SBATCH --job-name=fromcommit\n",
    ) == ("fromcommit", False)
    # no directive in the text: basename fallback, injected
    assert resolve_job_name(
        missing, "job", cli_name_explicit=False, script_text="echo\n"
    ) == ("absent.sbatch", True)


def test_resolve_explicit_wins_and_injects(tmp_path: Path) -> None:
    # Explicit -J overrides even a script directive, and is injected.
    script = _write(tmp_path, "#SBATCH --job-name=from_script\n")
    assert resolve_job_name(script, "cli_name", cli_name_explicit=True) == (
        "cli_name",
        True,
    )


def test_resolve_from_directive_suppresses_injection(tmp_path: Path) -> None:
    # Script declares its own name and no -J → use it AND don't inject
    # (let the directive win on the scheduler).
    script = _write(tmp_path, "#!/bin/bash\n#SBATCH --job-name=from_script\necho hi\n")
    assert resolve_job_name(script, "job", cli_name_explicit=False) == (
        "from_script",
        False,
    )


def test_resolve_basename_fallback_injects(tmp_path: Path) -> None:
    # No directive, no -J → basename, and DO inject it so the scheduler
    # agrees with srunx (the temp-upload path would otherwise name the job
    # after a random job_<uuid>.sh).
    script = _write(tmp_path, "#!/bin/bash\necho hi\n", name="train.sbatch")
    assert resolve_job_name(script, "job", cli_name_explicit=False) == (
        "train.sbatch",
        True,
    )


def test_last_option_value_spellings_and_last_wins() -> None:
    assert last_option_value(["-D", "/a", "--chdir=/b"], "-D", "--chdir") == "/b"
    assert last_option_value(["--chdir", "/a", "-D/c"], "-D", "--chdir") == "/c"
    assert last_option_value(["--chdir"], "-D", "--chdir") is None
    assert last_option_value(["-N", "2"], "-D", "--chdir") is None
