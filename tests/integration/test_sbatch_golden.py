"""Golden tests pinning the behavior of ``srunx sbatch``.

Written before the submission pipeline was extracted into
``srunx.runtime.sbatch`` and kept unchanged through the extraction: if one of
these fails after a refactor, the refactor changed what the CLI does.

Every case drives the real CLI through ``CliRunner``. Only the edges are
faked, and only at symbols that do not belong to the code being moved:

* ``srunx.slurm.local.Slurm`` (local submission),
* ``srunx.transport.registry._build_ssh_handle`` + ``ConfigManager.get_profile``
  (SSH adapter and profile),
* ``srunx.sync.service.sync_mount_by_name`` / ``srunx.sync.mount_helpers`` (rsync),
* ``SnapshotService.leased_snapshot`` (snapshot preparation on the cluster).

What is pinned: the dry-run lines (values and their sources), the final
``sbatch`` token list and job model handed to the adapter, the submit route
(local / temp upload / in place / snapshot), the job name, the environment,
and the exit code and message of rejected inputs and of sync / sbatch failures.
"""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner, Result

from srunx.cli.main import app
from srunx.common import paths
from srunx.domain import JobStatus
from srunx.ssh.core.config import MountConfig, ServerProfile
from tests.conftest import append_user_config
from tests.integration._local_shell import REAL_RUN

SSH = "gold"


@pytest.fixture(autouse=True)
def _env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    add_clusters: Callable[..., None],
    request: pytest.FixtureRequest,
) -> None:
    monkeypatch.setenv("COLUMNS", "1000")
    monkeypatch.chdir(tmp_path)
    add_clusters(SSH)
    append_user_config("[sync]\nowner_check = false")
    # Every sync target counts as approved unless a test says otherwise.
    if not request.node.get_closest_marker("real_approval"):
        monkeypatch.setattr("srunx.sync.approval.is_approved", lambda *_a: True)


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


def _invoke(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


# Rich styles the error box (bold / dim) when it thinks it writes to a
# terminal, e.g. under GitHub Actions; NO_COLOR removes colours only.
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _normalize(text: str, tmp_path: Path) -> str:
    text = _ANSI.sub("", text)
    cfg = str(paths.user_config_path())
    text = text.replace(cfg, "<USER_CONFIG>")
    text = text.replace(str(tmp_path.resolve()), "<TMP>").replace(
        str(tmp_path), "<TMP>"
    )
    return text


def _dry(tmp_path: Path, *args: str) -> list[str]:
    """Dry-run output lines, with machine-specific paths replaced."""
    # Before the script: tokens after it belong to the script.
    result = _invoke(args[0], "--dry-run", *args[1:])
    assert result.exit_code == 0, result.output
    out = [_normalize(line, tmp_path) for line in result.output.splitlines()]
    return [line for line in out if line.strip()]


def _error(result: Result, tmp_path: Path) -> str:
    """The message inside Typer's error box (or the plain output)."""
    text = _normalize(result.output, tmp_path)
    return re.sub(r"[│╭╰╮╯─]", " ", text).replace("\n", " ")


def _script(tmp_path: Path, body: str = "echo hi\n", *, name: str = "run.sh") -> Path:
    script = tmp_path / name
    script.write_text("#!/bin/bash\n" + body)
    return script


class FakeSlurm:
    """Stands in for ``srunx.slurm.local.Slurm``."""

    instances: list[FakeSlurm] = []
    submits: list[dict[str, Any]] = []

    def __init__(self, callbacks: Any = None, **_kw: Any) -> None:
        self.callbacks = callbacks
        FakeSlurm.instances.append(self)

    def submit(self, job: Any, **kwargs: Any) -> Any:
        FakeSlurm.submits.append({"job": job, **kwargs})
        job.job_id = "777"
        return job

    def monitor(self, job: Any) -> Any:
        job._status = JobStatus.COMPLETED
        return job


@pytest.fixture
def local_slurm(monkeypatch: pytest.MonkeyPatch) -> type[FakeSlurm]:
    FakeSlurm.instances = []
    FakeSlurm.submits = []
    monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
    return FakeSlurm


def _profile(tmp_path: Path, mount_local: Path, remote: str) -> ServerProfile:
    key = tmp_path / "id_rsa"
    key.write_text("dummy")
    return ServerProfile(
        hostname="h",
        username="u",
        key_filename=str(key),
        mounts=(MountConfig(name="ml", local=str(mount_local), remote=remote),),
    )


@pytest.fixture
def ssh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """SSH transport with a mock adapter; returns ``job_ops``.

    The mount ``ml`` is ``<tmp>/proj`` -> ``/r/proj``.
    """
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.ssh.core.config import ConfigManager
    from srunx.transport.registry import TransportHandle

    mount_local = tmp_path / "proj"
    mount_local.mkdir()
    profile = _profile(tmp_path, mount_local, "/r/proj")

    job_ops = MagicMock(name="JobOperations")

    def _submit(job: Any, **_kw: Any) -> Any:
        job.job_id = "99"
        return job

    def _remote(remote_path: str, *, callbacks_job: Any, **_kw: Any) -> Any:
        callbacks_job.job_id = "42"
        callbacks_job.status = JobStatus.PENDING
        if hasattr(callbacks_job, "script_path"):
            callbacks_job.script_path = remote_path
        return callbacks_job

    job_ops.submit.side_effect = _submit
    job_ops.submit_remote_sbatch.side_effect = _remote
    handle = TransportHandle(
        scheduler_key=f"ssh:{SSH}",
        profile_name=SSH,
        transport_type="ssh",
        job_ops=job_ops,
        queue_client=job_ops,
        executor_factory=None,
        submission_context=SubmissionRenderContext(
            mount_name=None, mounts=tuple(profile.mounts), default_work_dir=None
        ),
    )
    monkeypatch.setattr(
        "srunx.transport.registry._build_ssh_handle",
        lambda *_a, **_k: (handle, MagicMock(name="pool")),
    )
    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)
    return job_ops


@pytest.fixture
def rsync(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Any, ...]]:
    calls: list[tuple[Any, ...]] = []

    def _record(prof, name, *, delete=False, verbose=False, record_manifest=True):  # type: ignore[no-untyped-def]
        calls.append((name, delete, verbose))

    monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", _record)
    return calls


def _set_sync_option(line: str) -> None:
    """Add a key to the ``[sync]`` table the autouse fixture already wrote."""
    import srunx.common.config as cfg

    path = paths.user_config_path()
    path.write_text(
        path.read_text().replace("owner_check = false", f"owner_check = false\n{line}")
    )
    cfg.clear_settings_cache()


def _mount_script(tmp_path: Path, body: str = "echo hi\n") -> Path:
    return _script(tmp_path / "proj", body, name="train.sbatch")


# --------------------------------------------------------------------------
# Dry run: values, sources and the final token list (local cluster)
# --------------------------------------------------------------------------

CONFIG_LAYERS = """
[defaults.resources]
partition = "gpu"
nodes = 2

[defaults.sbatch]
exclude = "n[1-4]"

[clusters.local.defaults.resources]
time_limit = "1:00:00"
"""


class TestDryRunWrap:
    def test_plain(self, tmp_path: Path) -> None:
        assert _dry(tmp_path, "sbatch", "--cluster", "local", "--wrap", "echo hi") == [
            "🔍 Dry run mode - would submit job:",
            "  Cluster: local  (--cluster)",
            "  Name: job",
            "  Command: bash -c echo hi",
            "  nodes: 1",
            "  gpus_per_node: 0",
            "  ntasks_per_node: 1",
            "  cpus_per_task: 1",
        ]

    def test_config_values_with_sources_and_passthrough_last(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        assert _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "echo hi",
            "--qos",
            "high",
            "--array=1-3",
        ) == [
            "🔍 Dry run mode - would submit job:",
            "  Cluster: local  (--cluster)",
            "  Name: job",
            "  Command: bash -c echo hi",
            "  nodes: 2  (<USER_CONFIG>)",
            "  gpus_per_node: 0",
            "  ntasks_per_node: 1",
            "  cpus_per_task: 1",
            "  time_limit: 1:00:00  (<USER_CONFIG> [clusters.local])",
            "  partition: gpu  (<USER_CONFIG>)",
            "  --exclude=n[1-4]  (<USER_CONFIG>)",
            "  sbatch arguments: --exclude=n[1-4] --qos=high --array=1-3",
        ]

    def test_typed_flags_are_sourced_from_the_command_line(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "-N",
            "5",
            "-p",
            "cpu",
            "-J",
            "named",
        )
        assert "  Name: named" in lines
        assert "  nodes: 5  (command line)" in lines
        assert "  partition: cpu  (command line)" in lines
        # wrap mode renders the resources itself: typed flags are not sbatch tokens
        assert "  sbatch arguments: --exclude=n[1-4]" in lines

    def test_gres_comes_first_and_zeroes_gpus_per_node(self, tmp_path: Path) -> None:
        append_user_config(CONFIG_LAYERS)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--gres",
            "gpu:2",
            "--qos",
            "q",
        )
        assert "  gpus_per_node: 0" in lines
        assert lines[-1] == "  sbatch arguments: --gres=gpu:2 --exclude=n[1-4] --qos=q"

    def test_passthrough_option_suppresses_the_same_configured_option(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--exclude=mine",
        )
        assert lines[-1] == "  sbatch arguments: --exclude=mine"
        assert not any("n[1-4]" in line for line in lines)

    def test_custom_template_directive_suppresses_configured_option(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        template = tmp_path / "t.jinja"
        template.write_text(
            "#!/bin/bash\n#SBATCH --exclude=fromtemplate\nsrun {{ command }}\n"
        )
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--template",
            str(template),
        )
        assert not any(line.startswith("  sbatch arguments") for line in lines)
        assert not any("n[1-4]" in line for line in lines)

    def test_builtin_template_does_not_suppress(self, tmp_path: Path) -> None:
        append_user_config(CONFIG_LAYERS)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--template",
            "base",
        )
        assert lines[-1] == "  sbatch arguments: --exclude=n[1-4]"

    def test_unset_drops_inherited_defaults(self, tmp_path: Path) -> None:
        append_user_config(CONFIG_LAYERS)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--unset",
            "partition",
            "--unset",
            "sbatch.exclude",
        )
        assert not any("partition" in line for line in lines)
        assert not any(line.startswith("  sbatch arguments") for line in lines)

    def test_project_config_and_code_dir(self, tmp_path: Path) -> None:
        proj = tmp_path / "proj"
        (proj / ".srunx").mkdir(parents=True)
        (proj / ".srunx" / "config.toml").write_text(
            'name = "gold"\n[defaults.resources]\npartition = "projpart"\n'
        )
        os.chdir(proj)
        lines = _dry(tmp_path, "sbatch", "--cluster", "local", "--wrap", "x")
        assert "  Project: <TMP>/proj" in lines
        assert "  SRUNX_CODE_DIR: <TMP>/proj" in lines
        assert any(
            line.startswith("  partition: projpart  (<TMP>/proj/.srunx/config.toml")
            for line in lines
        )


class TestDryRunScript:
    def test_directive_beats_config_and_typed_beats_both(self, tmp_path: Path) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path, "#SBATCH --partition=cpu\necho hi\n")
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "-N",
            "3",
            str(script),
            "a",
            "b",
            "--array=1-3",
        )
        assert lines == [
            "🔍 Dry run mode - would submit job:",
            "  Cluster: local  (--cluster)",
            "  Name: run.sh",
            "  Script: <TMP>/run.sh",
            "  Script arguments: a b --array=1-3",
            "  --partition=cpu  (#SBATCH)",
            "  --time=1:00:00  (<USER_CONFIG> [clusters.local])",
            "  --exclude=n[1-4]  (<USER_CONFIG>)",
            "  sbatch arguments: --time=1:00:00 --exclude=n[1-4] --nodes=3",
        ]

    def test_config_value_forwarded_only_when_script_and_cli_are_silent(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path)
        lines = _dry(tmp_path, "sbatch", "--cluster", "local", str(script))
        assert lines[-1] == (
            "  sbatch arguments: --nodes=2 --time=1:00:00 --partition=gpu "
            "--exclude=n[1-4]"
        )
        lines = _dry(tmp_path, "sbatch", "--cluster", "local", "-p", "x", str(script))
        assert lines[-1] == (
            "  sbatch arguments: --nodes=2 --time=1:00:00 --exclude=n[1-4] "
            "--partition=x"
        )

    def test_token_order_inherited_table_typed_passthrough(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "-p",
            "x",
            "--gres",
            "gpu:1",
            "--qos",
            "q",
            "--array=1-2",
            str(script),
        )
        assert lines[-1] == (
            "  sbatch arguments: --nodes=2 --time=1:00:00 --exclude=n[1-4] "
            "--partition=x --gres=gpu:1 --qos=q --array=1-2"
        )

    def test_script_directive_suppresses_configured_sbatch_option(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path, "#SBATCH --exclude=mine\necho hi\n")
        lines = _dry(tmp_path, "sbatch", "--cluster", "local", str(script))
        assert not any("n[1-4]" in line for line in lines)
        assert "  sbatch arguments: --nodes=2 --time=1:00:00 --partition=gpu" in lines

    def test_passthrough_suppresses_configured_sbatch_option(
        self, tmp_path: Path
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path)
        lines = _dry(
            tmp_path, "sbatch", "--cluster", "local", "--exclude=cli", str(script)
        )
        assert lines[-1].endswith("--time=1:00:00 --partition=gpu --exclude=cli")

    def test_log_dir_default_and_output_passthrough_order(self, tmp_path: Path) -> None:
        append_user_config('[defaults]\nlog_dir = "/logs"\n')
        script = _script(tmp_path)
        assert _dry(tmp_path, "sbatch", "--cluster", "local", str(script))[-1] == (
            "  sbatch arguments: --output=/logs/%x_%j.log --error=/logs/%x_%j.log"
        )
        # --log-dir typed, then --output passthrough: --output last, --error kept
        assert _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            "local",
            "--log-dir",
            "/typed",
            "--output",
            "/o.log",
            str(script),
        )[-1] == (
            "  sbatch arguments: --output=/typed/%x_%j.log --error=/typed/%x_%j.log "
            "--output=/o.log"
        )

    def test_cluster_specific_default_contradicting_script_warns(
        self, tmp_path: Path
    ) -> None:
        append_user_config(
            '[clusters.local.defaults.resources]\npartition = "gpu"\n'
            '[clusters.local.defaults.sbatch]\nexclude = "n1"\n'
        )
        script = _script(
            tmp_path, "#SBATCH --partition=cpu\n#SBATCH --exclude=other\necho hi\n"
        )
        lines = _dry(tmp_path, "sbatch", "--cluster", "local", str(script))
        warnings = [line for line in lines if "warning:" in line]
        assert warnings == [
            "  warning: script sets --partition=cpu but <USER_CONFIG> "
            "[clusters.local] sets resources.partition = 'gpu'; the script wins",
            "  warning: script sets --exclude=other but <USER_CONFIG> "
            "[clusters.local] sets sbatch.exclude = 'n1'; the script wins",
        ]

    def test_name_resolution(self, tmp_path: Path) -> None:
        plain = _script(tmp_path, name="plain.sh")
        named = _script(tmp_path, "#SBATCH --job-name=fromscript\necho\n", name="n.sh")
        assert "  Name: plain.sh" in _dry(
            tmp_path, "sbatch", "--cluster", "local", str(plain)
        )
        assert "  Name: fromscript" in _dry(
            tmp_path, "sbatch", "--cluster", "local", str(named)
        )
        assert "  Name: typed" in _dry(
            tmp_path, "sbatch", "--cluster", "local", "-J", "typed", str(named)
        )

    def test_conflicting_configured_resource_and_sbatch_option_is_an_error(
        self, tmp_path: Path
    ) -> None:
        append_user_config(
            '[defaults.resources]\nmemory_per_node = "8GB"\n'
            '[defaults.sbatch]\nmem-per-cpu = "1G"\n'
        )
        script = _script(tmp_path)
        result = _invoke("sbatch", "--cluster", "local", "--dry-run", str(script))
        assert result.exit_code == 2
        assert "conflicts with --mem=8GB" in _error(result, tmp_path)


class TestDryRunSsh:
    def test_in_place_candidate_shows_mount_and_rsync_preview(
        self, tmp_path: Path, ssh: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "srunx.sync.mount_helpers.sync_mount_by_name",
            lambda *a, **k: ">f+++++++++ train.sbatch\n",
        )
        script = _mount_script(tmp_path)
        lines = _dry(tmp_path, "sbatch", "--cluster", SSH, "-t", "5:00", str(script))
        assert lines == [
            "🔍 Dry run mode - would submit job:",
            f"  Cluster: {SSH}  (--cluster)",
            "  SRUNX_CODE_DIR: /r/proj",
            "  Name: train.sbatch",
            "  Script: <TMP>/proj/train.sbatch",
            "  sbatch arguments: --time=5:00",
            "  Mount: ml  <TMP>/proj → /r/proj",
            "  Sync preview for mount ml:",
            "    >f+++++++++ train.sbatch",
        ]
        ssh.submit.assert_not_called()
        ssh.submit_remote_sbatch.assert_not_called()

    def test_no_sync_is_reported(self, tmp_path: Path, ssh: MagicMock) -> None:
        script = _mount_script(tmp_path)
        lines = _dry(tmp_path, "sbatch", "--cluster", SSH, "--no-sync", str(script))
        assert lines[-2:] == [
            "  Mount: ml  <TMP>/proj → /r/proj",
            "  Sync: skipped (--no-sync) for mount 'ml'",
        ]

    def test_config_log_dir_under_a_mount_is_translated_to_the_remote(
        self, tmp_path: Path, ssh: MagicMock
    ) -> None:
        append_user_config(f'[defaults]\nlog_dir = "{tmp_path}/proj/logs"\n')
        script = _mount_script(tmp_path)
        lines = _dry(tmp_path, "sbatch", "--cluster", SSH, "--no-sync", str(script))
        assert (
            "  sbatch arguments: --output=/r/proj/logs/%x_%j.log "
            "--error=/r/proj/logs/%x_%j.log"
        ) in lines


# --------------------------------------------------------------------------
# Rejected input: exit code and message
# --------------------------------------------------------------------------


class TestRejectedInput:
    @pytest.mark.parametrize(
        ("args", "message"),
        [
            (
                ["--wrap", "x", "RUN"],
                "Positional script and --wrap are mutually exclusive.",
            ),
            ([], "Missing job source. Provide a script path or use --wrap <command>."),
            (
                ["--wrap", "x", "--script-arg", "a"],
                "Script arguments require a script; --wrap takes no arguments.",
            ),
            (
                ["--wrap", "x", "--clusters=foo"],
                "--clusters/-M is not supported: choose the target with --cluster.",
            ),
            (
                ["--wrap", "x", "-M", "foo"],
                "--clusters/-M is not supported: choose the target with --cluster.",
            ),
            (
                ["--wrap", "x", "--sbatch-arg=--clusters=foo"],
                "--clusters/-M is not supported: choose the target with --cluster.",
            ),
            (
                ["--wrap", "x", "--sbatch-arg=--parsable"],
                "sbatch option '--parsable' is not allowed via --sbatch-arg "
                "(resolves to rejected option '--parsable').",
            ),
            (
                ["--wrap", "x", "--sbatch-arg=--pars"],
                "sbatch option '--pars' is not allowed via --sbatch-arg "
                "(resolves to rejected option '--parsable').",
            ),
            (
                ["--wrap", "x", "--sbatch-arg=--test-only"],
                "sbatch option '--test-only' is not allowed via --sbatch-arg "
                "(resolves to rejected option '--test-only').",
            ),
            (
                ["--wrap", "x", "--sbatch-arg=notanoption"],
                "Invalid value for --sbatch-arg",
            ),
            (
                ["--snapshot", "--wrap", "x", "RUN"],
                "Positional script and --wrap are mutually exclusive.",
            ),
            (
                ["--wrap", "x", "--snapshot"],
                "--snapshot cannot be combined with --wrap.",
            ),
            (
                ["--snapshot", "--template", "base", "RUN"],
                "--snapshot cannot be combined with --template.",
            ),
            (
                ["--snapshot", "--sync", "RUN"],
                "--snapshot cannot be combined with --sync.",
            ),
            (
                ["--snapshot", "--force-sync", "RUN"],
                "--snapshot cannot be combined with --force-sync.",
            ),
            (
                ["--snapshot", "--sbatch-arg=--clusters=foo", "RUN"],
                "--snapshot cannot be combined with --clusters/-M "
                "(the lease would be attributed to the wrong cluster).",
            ),
            (
                ["--snapshot-rev", " ", "RUN"],
                "--snapshot-rev must not be empty.",
            ),
        ],
    )
    def test_usage_errors_exit_2(
        self, tmp_path: Path, args: list[str], message: str
    ) -> None:
        script = _script(tmp_path)
        # Options go before the script: tokens after it belong to the script.
        opts = [a for a in args if a != "RUN"]
        tail = [str(script)] if "RUN" in args else []
        result = _invoke("sbatch", "--cluster", SSH, "--dry-run", *opts, *tail)
        assert result.exit_code == 2, result.output
        assert message in _error(result, tmp_path), result.output

    def test_snapshot_without_a_script(self, tmp_path: Path) -> None:
        result = _invoke("sbatch", "--cluster", SSH, "--snapshot-rev", "HEAD")
        assert result.exit_code == 2
        assert "Missing job source" in _error(result, tmp_path)

    def test_snapshot_on_a_local_cluster(self, tmp_path: Path) -> None:
        script = _script(tmp_path)
        result = _invoke("sbatch", "--cluster", "local", "--snapshot", str(script))
        assert result.exit_code == 2
        assert "--snapshot requires an SSH cluster (use --cluster <name>)." in _error(
            result, tmp_path
        )

    def test_script_directive_clusters_is_rejected(self, tmp_path: Path) -> None:
        script = _script(tmp_path, "#SBATCH --clusters=other\necho\n")
        result = _invoke("sbatch", "--cluster", "local", "--dry-run", str(script))
        assert result.exit_code == 2
        assert (
            "The script's #SBATCH --clusters/-M is not supported: choose the "
            "target with --cluster." in _error(result, tmp_path)
        )

    def test_script_directive_short_m_is_rejected(self, tmp_path: Path) -> None:
        script = _script(tmp_path, "#SBATCH -M other\necho\n")
        result = _invoke("sbatch", "--cluster", "local", "--dry-run", str(script))
        assert result.exit_code == 2

    def test_unknown_cluster(self, tmp_path: Path) -> None:
        result = _invoke("sbatch", "--cluster", "nope", "--wrap", "x")
        assert result.exit_code == 2

    def test_bad_env_format_is_a_value_error(self, tmp_path: Path) -> None:
        result = _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--env", "NOEQ")
        assert result.exit_code == 1
        assert isinstance(result.exception, ValueError)
        assert "Invalid environment variable format: NOEQ" in str(result.exception)

    def test_slack_without_webhook_url(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
        result = _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--slack")
        assert result.exit_code == 1
        assert "SLACK_WEBHOOK_URL is not set" in str(result.exception)

    @pytest.mark.parametrize("flag", ["--parsable", "--test-only"])
    def test_rejected_spellings_typed_directly(self, tmp_path: Path, flag: str) -> None:
        result = _invoke("sbatch", "--cluster", "local", "--wrap", "x", flag)
        assert result.exit_code == 2


# --------------------------------------------------------------------------
# Local submission: what reaches Slurm.submit
# --------------------------------------------------------------------------


class TestLocalSubmit:
    def test_wrap_job_model_and_output(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        result = _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "echo hi && echo bye",
            "-J",
            "w",
            "--log-dir",
            "/l",
            "-D",
            "/wd",
            "--qos",
            "q",
            "--template",
            "base",
        )
        assert result.exit_code == 0, result.output
        (call,) = local_slurm.submits
        job = call["job"]
        assert job.name == "w"
        assert job.command == ["bash", "-c", "echo hi && echo bye"]
        assert job.log_dir == "/l"
        assert job.work_dir == "/wd"
        assert job.resources.nodes == 2
        assert job.resources.partition == "gpu"
        assert call["template_path"] == "base"
        assert call["verbose"] is False
        assert call["extra_sbatch_args"] == ["--exclude=n[1-4]", "--qos=q"]
        out = result.output
        assert "✅ Job submitted successfully: 777" in out
        assert "   Job name: w" in out
        assert "   Command: bash -c echo hi && echo bye" in out

    def test_gres_wrap(self, tmp_path: Path, local_slurm: type[FakeSlurm]) -> None:
        result = _invoke(
            "sbatch", "--cluster", "local", "--wrap", "x", "--gres", "gpu:2"
        )
        assert result.exit_code == 0, result.output
        (call,) = local_slurm.submits
        assert call["extra_sbatch_args"] == ["--gres=gpu:2"]
        assert call["job"].resources.gpus_per_node == 0

    def test_no_extra_args_is_none(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        _invoke("sbatch", "--cluster", "local", "--wrap", "x", "-v")
        (call,) = local_slurm.submits
        assert call["extra_sbatch_args"] is None
        assert call["template_path"] is None
        assert call["verbose"] is True

    def test_script_job_model(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _script(tmp_path)
        result = _invoke(
            "sbatch",
            "--cluster",
            "local",
            "-N",
            "4",
            "--exclude=cli",
            str(script),
            "arg1",
            "--flag",
        )
        assert result.exit_code == 0, result.output
        (call,) = local_slurm.submits
        job = call["job"]
        assert type(job).__name__ == "ShellJob"
        assert job.name == "run.sh"
        assert job.script_path == str(script)
        assert job.script_args == ["arg1", "--flag"]
        assert call["extra_sbatch_args"] == [
            "--time=1:00:00",
            "--partition=gpu",
            "--nodes=4",
            "--exclude=cli",
        ]
        assert f"   Script: {script}" in result.output

    def test_environment(self, tmp_path: Path, local_slurm: type[FakeSlurm]) -> None:
        append_user_config('[defaults.environment.env_vars]\nCFG = "1"\nBOTH = "cfg"\n')
        proj = tmp_path / "proj"
        (proj / ".srunx").mkdir(parents=True)
        (proj / ".srunx" / "config.toml").write_text('name = "gold"\n')
        os.chdir(proj)
        result = _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--env",
            "BOTH=cli",
            "--env",
            "SRUNX_CODE_DIR=user",
            "--conda",
            "myenv",
        )
        assert result.exit_code == 0, result.output
        env = local_slurm.submits[0]["job"].environment
        assert env.env_vars == {
            "CFG": "1",
            "BOTH": "cli",
            "SRUNX_CODE_DIR": str(proj.resolve()),
        }
        assert env.conda == "myenv"

    def test_env_vars_untouched_without_env_flag_or_project(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--venv", "/v")
        env = local_slurm.submits[0]["job"].environment
        assert env.env_vars == {}
        assert env.venv == "/v"

    def test_container_resolution(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        append_user_config(
            '[defaults.environment.container]\nimage = "cfg.sqsh"\nruntime = "apptainer"\n'
        )
        _invoke(
            "sbatch", "--cluster", "local", "--wrap", "x", "--container", "img.sqsh"
        )
        # runtime not given: pyxis parse falls back to the configured runtime
        c: Any = local_slurm.submits[-1]["job"].environment.container
        assert (c.image, c.runtime) == ("img.sqsh", "apptainer")

        _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--container",
            "img.sqsh",
            "--container-runtime",
            "pyxis",
        )
        c = local_slurm.submits[-1]["job"].environment.container
        assert (c.image, c.runtime) == ("img.sqsh", "pyxis")

        _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--container",
            "image=a.sif,runtime=singularity,nv=true,mounts=/a:/a;/b:/b",
        )
        c = local_slurm.submits[-1]["job"].environment.container
        assert (c.image, c.runtime, c.nv, c.mounts) == (
            "a.sif",
            "singularity",
            True,
            ["/a:/a", "/b:/b"],
        )

        _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--no-container")
        assert local_slurm.submits[-1]["job"].environment.container is None

        _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--container-runtime",
            "singularity",
        )
        c = local_slurm.submits[-1]["job"].environment.container
        assert (c.image, c.runtime) == ("cfg.sqsh", "singularity")

        _invoke("sbatch", "--cluster", "local", "--wrap", "x")
        c = local_slurm.submits[-1]["job"].environment.container
        assert (c.image, c.runtime) == ("cfg.sqsh", "apptainer")

    def test_wait_local_completed(
        self, tmp_path: Path, local_slurm: type[FakeSlurm]
    ) -> None:
        result = _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--wait")
        assert result.exit_code == 0, result.output
        assert "✅ Job completed successfully" in result.output

    def test_endpoint_attaches_a_watch(
        self,
        tmp_path: Path,
        local_slurm: type[FakeSlurm],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        seen: list[dict[str, Any]] = []
        monkeypatch.setattr(
            "srunx.cli._helpers.notification_setup.attach_notification_watch",
            lambda **kw: seen.append(kw),
        )
        result = _invoke(
            "sbatch",
            "--cluster",
            "local",
            "--wrap",
            "x",
            "--endpoint",
            "ep",
            "--preset",
            "all",
        )
        assert result.exit_code == 0, result.output
        assert seen == [
            {
                "job_id": "777",
                "endpoint_name": "ep",
                "preset": "all",
                "scheduler_key": "local",
            }
        ]

    def test_slack_callback_reaches_slurm(
        self,
        tmp_path: Path,
        local_slurm: type[FakeSlurm],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(
            "SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/a/b/c"
        )
        result = _invoke("sbatch", "--cluster", "local", "--wrap", "x", "--slack")
        assert result.exit_code == 0, result.output
        assert [type(c).__name__ for c in local_slurm.instances[0].callbacks] == [
            "SlackCallback"
        ]


# --------------------------------------------------------------------------
# SSH submission: the four routes
# --------------------------------------------------------------------------


class TestSshTempUpload:
    def test_script_outside_a_mount(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        script = _script(tmp_path, name="outside.sh")
        result = _invoke("sbatch", "--cluster", SSH, "-t", "5:00", str(script))
        assert result.exit_code == 0, result.output
        ssh.submit_remote_sbatch.assert_not_called()
        assert rsync == []
        (call,) = ssh.submit.call_args_list
        assert call.args[0].name == "outside.sh"
        assert call.kwargs["inject_job_name"] is True
        assert call.kwargs["extra_sbatch_args"] == ["--time=5:00"]
        assert "✅ Job submitted successfully: 99" in result.output

    def test_script_with_own_job_name_is_not_injected(
        self, tmp_path: Path, ssh: MagicMock
    ) -> None:
        script = _script(tmp_path, "#SBATCH --job-name=mine\necho\n", name="o.sh")
        _invoke("sbatch", "--cluster", SSH, str(script))
        (call,) = ssh.submit.call_args_list
        assert call.args[0].name == "mine"
        assert call.kwargs["inject_job_name"] is False
        assert call.kwargs["extra_sbatch_args"] is None

    def test_wrap_always_injects_the_name(self, tmp_path: Path, ssh: MagicMock) -> None:
        _invoke("sbatch", "--cluster", SSH, "--wrap", "x", "-J", "w", "--gres=gpu:1")
        (call,) = ssh.submit.call_args_list
        assert call.args[0].name == "w"
        assert call.kwargs["inject_job_name"] is True
        assert call.kwargs["extra_sbatch_args"] == ["--gres=gpu:1"]

    def test_template_forces_temp_upload_even_under_a_mount(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, "--template", "base", str(script))
        assert result.exit_code == 0, result.output
        ssh.submit_remote_sbatch.assert_not_called()
        assert len(ssh.submit.call_args_list) == 1
        assert rsync == []

    def test_wait_over_ssh_is_a_noop_with_a_warning(
        self, tmp_path: Path, ssh: MagicMock
    ) -> None:
        result = _invoke("sbatch", "--cluster", SSH, "--wrap", "x", "--wait")
        assert result.exit_code == 0
        assert "--wait is not yet supported for SSH transports" in result.output


class TestSshInPlace:
    def test_sync_then_remote_submit(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        append_user_config(CONFIG_LAYERS)
        script = _mount_script(tmp_path, "#SBATCH --job-name=train\necho hi\n")
        result = _invoke(
            "sbatch", "--cluster", SSH, "--qos", "q", "-v", "--env", "A=1", str(script)
        )
        assert result.exit_code == 0, result.output
        assert rsync == [("ml", False, True)]
        ssh.submit.assert_not_called()
        (call,) = ssh.submit_remote_sbatch.call_args_list
        assert call.args[0] == "/r/proj/train.sbatch"
        assert call.kwargs["submit_cwd"] == "/r/proj"
        assert call.kwargs["job_name"] is None
        assert call.kwargs["extra_sbatch_args"] == [
            "--nodes=2",
            "--partition=gpu",
            "--exclude=n[1-4]",
            "--qos=q",
        ]
        job = call.kwargs["callbacks_job"]
        assert job.name == "train"
        assert job.environment.env_vars == {"A": "1", "SRUNX_CODE_DIR": "/r/proj"}
        assert "✅ Job submitted successfully: 42" in result.output
        assert "Synced mount ml" in result.output
        assert "   Script: /r/proj/train.sbatch" in result.output

    def test_typed_name_is_injected(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        script = _mount_script(tmp_path, "#SBATCH --job-name=train\necho\n")
        _invoke("sbatch", "--cluster", SSH, "-J", "typed", str(script))
        (call,) = ssh.submit_remote_sbatch.call_args_list
        assert call.kwargs["job_name"] == "typed"

    def test_no_sync(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, "--no-sync", str(script))
        assert result.exit_code == 0, result.output
        assert rsync == []
        assert len(ssh.submit_remote_sbatch.call_args_list) == 1
        assert "Synced mount" not in result.output

    def test_sync_flag_overrides_config_auto_false(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        _set_sync_option("auto = false")
        script = _mount_script(tmp_path)
        _invoke("sbatch", "--cluster", SSH, str(script))
        assert rsync == []
        _invoke("sbatch", "--cluster", SSH, "--sync", str(script))
        assert rsync == [("ml", False, False)]

    def test_lock_is_held_across_sync_and_sbatch_and_released_after(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        from srunx.sync.lock import SyncLockTimeoutError, acquire_sync_lock

        held: dict[str, bool] = {}

        def _probe(remote_path: str, *, callbacks_job: Any, **_kw: Any) -> Any:
            try:
                with acquire_sync_lock(SSH, "ml", timeout=0.2):
                    held["during"] = False
            except SyncLockTimeoutError:
                held["during"] = True
            callbacks_job.job_id = "5"
            return callbacks_job

        ssh.submit_remote_sbatch.side_effect = _probe
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 0, result.output
        assert held == {"during": True}
        with acquire_sync_lock(SSH, "ml", timeout=0.2):
            pass

    def test_lock_is_released_when_sbatch_fails(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        from srunx.sync.lock import acquire_sync_lock

        ssh.submit_remote_sbatch.side_effect = RuntimeError("boom")
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 2
        with acquire_sync_lock(SSH, "ml", timeout=0.2):
            pass


class TestSshInPlaceFailures:
    """Every failure of the in-place route exits 2 today."""

    def test_rsync_failure(
        self, tmp_path: Path, ssh: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _boom(*_a: Any, **_k: Any) -> None:
            raise RuntimeError("rsync exited 23: permission denied")

        monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", _boom)
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 2
        assert "rsync failed: rsync exited 23: permission denied" in _error(
            result, tmp_path
        )
        ssh.submit_remote_sbatch.assert_not_called()

    def test_sbatch_failure(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        ssh.submit_remote_sbatch.side_effect = RuntimeError("remote sbatch exploded")
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 2
        text = _error(result, tmp_path)
        assert "sbatch failed: remote sbatch exploded" in text
        assert "rsync failed" not in text

    @pytest.mark.real_approval
    def test_unapproved_target_without_yes(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        script = _mount_script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 2, result.output
        assert (
            f"First sync to {SSH}:/r/proj needs approval. "
            "Re-run interactively or pass --yes." in _error(result, tmp_path)
        )

    def test_lock_timeout(
        self, tmp_path: Path, ssh: MagicMock, rsync: list[tuple[Any, ...]]
    ) -> None:
        from srunx.sync.lock import acquire_sync_lock

        _set_sync_option("lock_timeout_seconds = 1")
        script = _mount_script(tmp_path)
        with acquire_sync_lock(SSH, "ml", timeout=1):
            result = _invoke("sbatch", "--cluster", SSH, str(script))
        assert result.exit_code == 2
        text = _error(result, tmp_path)
        assert "Could not acquire sync lock" in text
        assert "within 1.0s" in text
        assert rsync == []
        ssh.submit_remote_sbatch.assert_not_called()


# --------------------------------------------------------------------------
# Snapshot route
# --------------------------------------------------------------------------


def _git(repo: Path, *args: str) -> None:
    # tests/conftest.py stubs ``subprocess.run`` per test; use the real one.
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.com",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.com",
    }
    REAL_RUN(["git", *args], cwd=repo, check=True, capture_output=True, env=env)


@pytest.fixture
def git_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(subprocess, "run", REAL_RUN)  # conftest stubs it per test
    top = tmp_path / "repo"
    (top / "jobs").mkdir(parents=True)
    _git(top, "init", "-q", "-b", "main")
    (top / "jobs" / "train.sbatch").write_text(
        "#!/bin/bash\n#SBATCH --job-name=snapjob\necho hi\n"
    )
    _git(top, "add", "-A")
    _git(top, "commit", "-q", "-m", "c")
    return top


@pytest.fixture
def leased(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the cluster side of ``SnapshotService.leased_snapshot``."""
    from srunx.snapshot.service import PreparedSnapshot, SnapshotService

    seen: dict[str, Any] = {"bound": [], "plans": []}

    @contextmanager
    def _leased(self: Any, plan: Any) -> Iterator[Any]:
        seen["plans"].append(plan)
        seen["profile_name"] = self._profile_name
        prepared = MagicMock(spec=PreparedSnapshot)
        prepared.status = "created"
        prepared.path = "/snap/tree"
        prepared.script_path = "/snap/tree/jobs/train.sbatch"
        prepared.submit_cwd = "/snap/tree/jobs"
        prepared.env_vars.return_value = {
            "SRUNX_CODE_DIR": "/snap/tree",
            "SRUNX_SNAPSHOT_SHA": plan.sha,
        }
        handle = MagicMock()
        handle.prepared = prepared
        handle.metadata.return_value = {"snapshot": {"sha": plan.sha}}
        handle.bind.side_effect = lambda job_id: seen["bound"].append(job_id)
        yield handle

    monkeypatch.setattr(SnapshotService, "leased_snapshot", _leased)
    return seen


class TestSnapshot:
    def test_dry_run_plan(self, tmp_path: Path, ssh: MagicMock, git_repo: Path) -> None:
        os.chdir(git_repo / "jobs")
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            "--output",
            "/abs/%j.log",
            "-D",
            "/abs",
            str(git_repo / "jobs" / "train.sbatch"),
        )
        sha = REAL_RUN(
            ["git", "rev-parse", "HEAD"],
            cwd=git_repo,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        repo_id = lines[-5].removeprefix("    Repo id: ")
        assert re.fullmatch(r"repo-[0-9a-f]{12}", repo_id)
        root = "~/.local/share/srunx/snapshots"
        assert lines == [
            "🔍 Dry run mode - would submit job:",
            f"  Cluster: {SSH}  (--cluster)",
            "  Name: snapjob",
            "  Script: <TMP>/repo/jobs/train.sbatch",
            "  --job-name=snapjob  (#SBATCH)",
            "  sbatch arguments: --chdir=/abs --output=/abs/%j.log",
            "  Snapshot mode (no remote call in dry run):",
            f"    Commit: {sha}",
            f"    Repo id: {repo_id}",
            f"    Snapshot root: {root} (default)",
            f"    Snapshot path: {root}/{repo_id}/trees/{sha}",
            "    Script (in commit): jobs/train.sbatch",
            "    Job cwd (in snapshot): jobs",
        ]
        ssh.submit.assert_not_called()
        ssh.submit_remote_sbatch.assert_not_called()

    def test_dry_run_warns_when_the_job_would_write_into_the_snapshot(
        self, tmp_path: Path, ssh: MagicMock, git_repo: Path
    ) -> None:
        os.chdir(git_repo)
        lines = _dry(
            tmp_path,
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            str(git_repo / "jobs" / "train.sbatch"),
        )
        assert any(
            "warning: The job's working directory is the read-only snapshot" in line
            for line in lines
        )

    def test_submit(
        self,
        tmp_path: Path,
        ssh: MagicMock,
        git_repo: Path,
        leased: dict[str, Any],
    ) -> None:
        os.chdir(git_repo / "jobs")
        result = _invoke(
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            "--output=/abs/%j.log",
            "-D",
            "/abs",
            "--env",
            "SRUNX_CODE_DIR=user",
            "-N",
            "2",
            str(git_repo / "jobs" / "train.sbatch"),
        )
        assert result.exit_code == 0, result.output
        ssh.submit.assert_not_called()
        (call,) = ssh.submit_remote_sbatch.call_args_list
        assert call.args[0] == "/snap/tree/jobs/train.sbatch"
        assert call.kwargs["submit_cwd"] == "/snap/tree/jobs"
        assert call.kwargs["job_name"] is None  # the commit's directive names it
        assert call.kwargs["extra_sbatch_args"] == [
            "--nodes=2",
            "--chdir=/abs",
            "--output=/abs/%j.log",
        ]
        sha = leased["plans"][0].sha
        assert call.kwargs["metadata"] == {"snapshot": {"sha": sha}}
        job = call.kwargs["callbacks_job"]
        assert job.name == "snapjob"
        # snapshot variables win over --env; code dir is not the mount's
        assert job.environment.env_vars == {
            "SRUNX_CODE_DIR": "/snap/tree",
            "SRUNX_SNAPSHOT_SHA": sha,
        }
        assert leased["bound"] == ["42"]
        assert leased["profile_name"] == SSH
        assert f"Snapshot {sha[:12]} created: /snap/tree" in result.output
        assert "✅ Job submitted successfully: 42" in result.output
        assert "   Script: /snap/tree/jobs/train.sbatch" in result.output

    def test_typed_name_is_injected(
        self,
        tmp_path: Path,
        ssh: MagicMock,
        git_repo: Path,
        leased: dict[str, Any],
    ) -> None:
        os.chdir(git_repo)
        result = _invoke(
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            "-J",
            "typed",
            str(git_repo / "jobs" / "train.sbatch"),
        )
        assert result.exit_code == 0, result.output
        (call,) = ssh.submit_remote_sbatch.call_args_list
        assert call.kwargs["job_name"] == "typed"

    def test_not_a_git_repo_exits_2(
        self, tmp_path: Path, ssh: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(subprocess, "run", REAL_RUN)
        script = _script(tmp_path)
        result = _invoke("sbatch", "--cluster", SSH, "--snapshot", str(script))
        assert result.exit_code == 2
        ssh.submit_remote_sbatch.assert_not_called()

    def test_script_directive_clusters_exits_2(
        self, tmp_path: Path, ssh: MagicMock, git_repo: Path
    ) -> None:
        (git_repo / "jobs" / "m.sbatch").write_text("#!/bin/bash\n#SBATCH -M other\n")
        _git(git_repo, "add", "-A")
        _git(git_repo, "commit", "-q", "-m", "m")
        os.chdir(git_repo)
        result = _invoke(
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            str(git_repo / "jobs" / "m.sbatch"),
        )
        assert result.exit_code == 2
        assert (
            "--snapshot cannot be combined with a #SBATCH --clusters/-M directive "
            "in the script: the snapshot lease is attributed to the cluster of "
            "the submission host." in _error(result, tmp_path)
        )

    def test_snapshot_error_exits_1(
        self,
        tmp_path: Path,
        ssh: MagicMock,
        git_repo: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from srunx.snapshot import SnapshotError
        from srunx.snapshot.service import SnapshotService

        @contextmanager
        def _fail(self: Any, plan: Any) -> Iterator[Any]:
            raise SnapshotError("remote exploded")
            yield

        monkeypatch.setattr(SnapshotService, "leased_snapshot", _fail)
        os.chdir(git_repo)
        result = _invoke(
            "sbatch",
            "--cluster",
            SSH,
            "--snapshot",
            str(git_repo / "jobs" / "train.sbatch"),
        )
        assert result.exit_code == 1
        assert "Error: remote exploded" in result.output
