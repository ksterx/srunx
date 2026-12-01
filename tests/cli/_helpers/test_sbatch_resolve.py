"""Tests for srunx.cli._helpers.sbatch_resolve: defaults.sbatch forwarding."""

from __future__ import annotations

import pytest

from srunx.cli._helpers.sbatch_resolve import (
    merge_script_defaults,
    option_names,
    script_options,
)
from srunx.common.config import ConfigError, SrunxConfig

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
