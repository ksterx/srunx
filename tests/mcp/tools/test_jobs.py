"""Tests for srunx.mcp.tools.jobs.

Every cluster-acting tool routes through ``srunx.mcp.transport.mcp_transport``
(see :mod:`srunx.mcp.transport`). Rather than reproducing the
``resolve_transport`` ladder, these tests patch ``mcp_transport`` at the tool
module's lookup site with a contextmanager that yields a controllable ``rt``
(a stand-in :class:`~srunx.transport.ResolvedTransport`). Local vs SSH is just
``rt.transport_type``; both share the single ``rt.job_ops`` path.
"""

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from srunx.mcp.tools.jobs import (
    cancel_job,
    get_job_logs,
    get_job_status,
    list_jobs,
    submit_job,
)
from srunx.runtime.rendering import SubmissionRenderContext


def _fake_transport(rt):
    """Build a patch target for ``mcp_transport`` yielding *rt*."""

    @contextmanager
    def _cm(cluster, **kwargs):
        yield rt

    return _cm


def _make_rt(transport_type="local"):
    """A minimal ResolvedTransport double.

    ``job_ops`` is a MagicMock exposing submit / queue / status / cancel /
    get_job_output_detailed; ``submission_context`` defaults to None (local).
    """
    rt = MagicMock()
    rt.transport_type = transport_type
    rt.submission_context = None
    return rt


class FakeSlurm:
    """Stand-in for ``srunx.slurm.local.Slurm`` capturing what ``submit_sbatch`` hands over."""

    instances: list["FakeSlurm"] = []

    def __init__(self, callbacks=None):
        self.calls: list[tuple] = []
        FakeSlurm.instances.append(self)

    def submit(self, job, **kw):
        self.calls.append((job, kw))
        job.job_id = "5"
        return job


@pytest.fixture
def fake_slurm(monkeypatch):
    FakeSlurm.instances = []
    monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)
    return FakeSlurm


def _scoped_transport(rt):
    """Like ``_fake_transport`` but honours ``project`` the way ``mcp_transport`` does."""
    from srunx.common.config import project_scope

    @contextmanager
    def _cm(cluster, *, project=None, **kwargs):
        with project_scope(project):
            yield rt

    return _cm


def _local_rt():
    rt = _make_rt("local")
    rt.scheduler_key = "local"
    rt.profile_name = None
    return rt


def _submitted(fake_slurm):
    (inst,) = fake_slurm.instances
    ((job, kw),) = inst.calls
    return job, kw


def _call(rt, **kwargs):
    kwargs.setdefault("cluster", "local")
    with patch("srunx.mcp.tools.jobs.mcp_transport", _scoped_transport(rt)):
        return submit_job(**kwargs)


def _project(tmp_path, body=""):
    root = tmp_path / "proj"
    (root / ".srunx").mkdir(parents=True)
    (root / ".srunx" / "config.toml").write_text('name = "p"\n' + body)
    return root


class TestSubmitJobParity:
    """``submit_job`` hands the scheduler what ``srunx sbatch`` would."""

    def test_name_defaults_to_none(self):
        import inspect

        assert inspect.signature(submit_job).parameters["name"].default is None

    def test_wrap_runs_under_bash(self, fake_slurm):
        result = _call(_local_rt(), command="a && b")
        job, _ = _submitted(fake_slurm)
        assert result["success"] is True
        assert job.command == ["bash", "-c", "a && b"]
        assert result["job_id"] == "5"
        assert result["name"] == "job"
        assert result["status"] == "PENDING"

    def test_name_is_used(self, fake_slurm):
        result = _call(_local_rt(), command="x", name="train")
        job, _ = _submitted(fake_slurm)
        assert job.name == "train"
        assert result["name"] == "train"

    def test_env_vars_merge_over_config_and_code_dir(self, fake_slurm, tmp_path):
        from tests.conftest import append_user_config

        append_user_config('[defaults.environment.env_vars]\nA = "1"\nB = "cfg"\n')
        root = _project(tmp_path)
        _call(
            _local_rt(),
            command="x",
            env_vars={"B": "2", "C": "3"},
            project=str(root),
        )
        job, _ = _submitted(fake_slurm)
        assert job.environment.env_vars == {
            "A": "1",
            "B": "2",
            "C": "3",
            "SRUNX_CODE_DIR": str(root.resolve()),
        }

    def test_env_values_never_returned(self, fake_slurm):
        result = _call(_local_rt(), command="x", env_vars={"TOKEN": "sekret-value"})
        assert result["success"] is True
        assert "sekret-value" not in repr(result)

    def test_invalid_env_var_name_is_usage_error(self, fake_slurm):
        result = _call(_local_rt(), command="x", env_vars={"A=B": "1"})
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_defaults_sbatch_forwarded(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.sbatch]\nexclude = "n1"\n')
        _call(_local_rt(), command="x")
        _, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--exclude=n1"]

    def test_caller_sbatch_args_suppress_configured_option(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.sbatch]\nexclude = "n1"\n')
        _call(_local_rt(), command="x", sbatch_args=["--exclude=n2"])
        _, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--exclude=n2"]

    def test_configured_resources_apply_and_unset_drops_them(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.resources]\npartition = "gpu"\n')
        _call(_local_rt(), command="x")
        job, _ = _submitted(fake_slurm)
        assert job.resources.partition == "gpu"

        fake_slurm.instances = []
        _call(_local_rt(), command="x", unset=["partition"])
        job, _ = _submitted(fake_slurm)
        assert job.resources.partition is None

    def test_gres_is_forwarded_first(self, fake_slurm):
        _call(_local_rt(), command="x", gres="gpu:2", sbatch_args=["--qos=q"])
        job, kw = _submitted(fake_slurm)
        assert kw["extra_sbatch_args"] == ["--gres=gpu:2", "--qos=q"]
        assert job.resources.gpus_per_node == 0

    def test_resource_arguments(self, fake_slurm):
        _call(
            _local_rt(),
            command="x",
            nodes=2,
            gpus_per_node=1,
            ntasks_per_node=4,
            cpus_per_task=3,
            memory_per_node="8GB",
            time_limit="1:00:00",
            partition="p",
            nodelist="n1",
            conda="env",
            log_dir="/logs",
        )
        job, _ = _submitted(fake_slurm)
        r = job.resources
        assert (r.nodes, r.gpus_per_node, r.ntasks_per_node, r.cpus_per_task) == (
            2,
            1,
            4,
            3,
        )
        assert (r.memory_per_node, r.time_limit, r.partition, r.nodelist) == (
            "8GB",
            "1:00:00",
            "p",
            "n1",
        )
        assert job.environment.conda == "env"
        assert job.log_dir == "/logs"

    def test_container_options(self, fake_slurm):
        _call(
            _local_rt(),
            command="x",
            container="/img.sif",
            container_runtime="apptainer",
        )
        job, _ = _submitted(fake_slurm)
        assert job.environment.container.image == "/img.sif"
        assert job.environment.container.runtime == "apptainer"

    def test_no_container_suppresses_configured_container(self, fake_slurm):
        from tests.conftest import append_user_config

        append_user_config('[defaults.environment.container]\nimage = "/cfg.sif"\n')
        _call(_local_rt(), command="x")
        job, _ = _submitted(fake_slurm)
        assert job.environment.container.image == "/cfg.sif"

        fake_slurm.instances = []
        _call(_local_rt(), command="x", no_container=True)
        job, _ = _submitted(fake_slurm)
        assert job.environment.container is None

    def test_template_is_handed_to_the_client(self, fake_slurm):
        _call(_local_rt(), command="x", template="base")
        _, kw = _submitted(fake_slurm)
        assert kw["template_path"] == "base"

    @pytest.mark.parametrize(
        "tokens", [["--parsable"], ["--wrap=x"], ["-M", "x"], ["--clusters=x"]]
    )
    def test_rejected_sbatch_args_submit_nothing(self, fake_slurm, tokens):
        result = _call(_local_rt(), command="x", sbatch_args=tokens)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert fake_slurm.instances == []

    def test_cluster_is_never_implicit(self, monkeypatch):
        monkeypatch.setenv("SRUNX_CLUSTER", "local")
        result = submit_job(command="x")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_ssh_uses_configured_work_dir(self, add_clusters, monkeypatch):
        from tests.conftest import append_user_config

        add_clusters("gold")
        append_user_config('[defaults]\nwork_dir = "/cfg/work"\n')
        rt = _ssh_rt()
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is True, result
        job = rt.job_ops.submit.call_args.args[0]
        assert job.work_dir == "/cfg/work"

    def test_ssh_explicit_work_dir_wins(self, add_clusters):
        from tests.conftest import append_user_config

        add_clusters("gold")
        append_user_config('[defaults]\nwork_dir = "/cfg/work"\n')
        rt = _ssh_rt()
        _call(rt, command="x", cluster="gold", work_dir="/mine")
        assert rt.job_ops.submit.call_args.args[0].work_dir == "/mine"

    def test_ssh_without_any_work_dir_is_an_error(self, add_clusters):
        add_clusters("gold")
        rt = _ssh_rt()
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert "work_dir is required" in result["error"]
        rt.job_ops.submit.assert_not_called()

    def test_ssh_mount_default_work_dir_satisfies_the_requirement(self, add_clusters):
        add_clusters("gold")
        rt = _ssh_rt()
        rt.submission_context = SubmissionRenderContext(default_work_dir="/mount/root")
        result = _call(rt, command="x", cluster="gold")
        assert result["success"] is True, result

    def test_submission_failure_is_reported(self, monkeypatch):
        class Boom(FakeSlurm):
            def submit(self, job, **kw):
                raise RuntimeError("slurm not available")

        monkeypatch.setattr("srunx.slurm.local.Slurm", Boom)
        result = _call(_local_rt(), command="echo hi")
        assert result["success"] is False
        assert "slurm not available" in result["error"]
        assert result["error_code"] == "internal_error"


def _ssh_rt():

    rt = _make_rt("ssh")
    rt.scheduler_key = "ssh:gold"
    rt.profile_name = "gold"
    rt.submission_context = SubmissionRenderContext()

    def _submit(job, **kw):
        job.job_id = "77"
        return job

    rt.job_ops.submit.side_effect = _submit
    return rt


@pytest.fixture(autouse=True)
def _ssh_profile(monkeypatch, tmp_path):
    from srunx.ssh.core.config import ConfigManager, ServerProfile

    key = tmp_path / "id_rsa"
    key.write_text("dummy")
    profile = ServerProfile(hostname="h", username="u", key_filename=str(key))
    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)


class TestListJobs:
    """Test list_jobs tool."""

    def test_list_local(self):
        rt = _make_rt("local")
        job1 = MagicMock()
        job1.name = "job1"
        job1.job_id = "1"
        job1._status.value = "RUNNING"
        job1.command = "echo"
        job1.partition = None
        job1.user = None
        job1.elapsed_time = None
        job1.nodes = None
        job1.nodelist = None
        job1.cpus = None
        job1.gpus = None
        del job1.script_path
        rt.job_ops.queue.return_value = [job1]

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs()
        assert result["success"] is True
        assert result["count"] == 1
        assert result["jobs"][0]["name"] == "job1"

    def test_list_ssh(self):
        rt = _make_rt("ssh")
        job1 = MagicMock()
        job1.name = "train"
        job1.job_id = "12345"
        job1._status.value = "RUNNING"
        job1.command = "echo"
        job1.partition = "gpu"
        job1.user = "user1"
        job1.elapsed_time = "0:05:00"
        job1.nodes = 1
        job1.nodelist = "node001"
        job1.cpus = None
        job1.gpus = 1
        del job1.script_path
        rt.job_ops.queue.return_value = [job1]

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs(cluster="prod")
        assert result["success"] is True
        assert result["count"] == 1
        assert result["jobs"][0]["job_id"] == "12345"
        assert result["jobs"][0]["status"] == "RUNNING"

    def test_list_catches_exception(self):
        rt = _make_rt("local")
        rt.job_ops.queue.side_effect = RuntimeError("no slurm")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = list_jobs()
        assert result["success"] is False


class TestGetJobStatus:
    """Test get_job_status tool."""

    def test_invalid_job_id(self):
        result = get_job_status(job_id="abc")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_local_calls_status(self):
        """Local get_job_status calls job_ops.status with int job_id."""
        rt = _make_rt("local")
        rt.job_ops.status.side_effect = ValueError("test")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345")
        rt.job_ops.status.assert_called_once_with("12345")
        assert result["success"] is False

    def test_ssh_success(self):
        rt = _make_rt("ssh")
        job = MagicMock()
        job.name = "j"
        job.job_id = "12345"
        job._status.value = "COMPLETED"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        rt.job_ops.status.return_value = job

        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345", cluster="prod")
        assert result["success"] is True
        assert result["status"] == "COMPLETED"
        rt.job_ops.status.assert_called_once_with("12345")

    def test_injection_attempt(self):
        result = get_job_status(job_id="123; rm -rf /")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]


class TestCancelJob:
    """Test cancel_job tool."""

    def test_invalid_job_id(self):
        result = cancel_job(job_id="not_a_number")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_local_cancel(self):
        rt = _make_rt("local")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345")
        assert result["success"] is True
        assert result["message"] == "Job cancelled"
        rt.job_ops.cancel.assert_called_once_with("12345")

    def test_ssh_cancel(self):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345", cluster="prod")
        assert result["success"] is True
        assert result["message"] == "Job cancelled"
        rt.job_ops.cancel.assert_called_once_with("12345")

    def test_cancel_fails(self):
        rt = _make_rt("ssh")
        rt.job_ops.cancel.side_effect = RuntimeError("permission denied")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345", cluster="prod")
        assert result["success"] is False
        assert "permission denied" in result["error"]


class TestGetJobLogs:
    """Test get_job_logs tool."""

    def test_invalid_job_id(self):
        result = get_job_logs(job_id="bad_id")
        assert result["success"] is False
        assert "Invalid job ID" in result["error"]

    def test_local_logs(self):
        rt = _make_rt("local")
        rt.job_ops.get_job_output_detailed.return_value = {
            "output": "training started\n",
            "error": "",
            "found_files": ["logs/job-12345.out"],
        }
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_logs(job_id="12345")
        assert result["success"] is True
        assert result["stdout"] == "training started\n"
        assert result["log_files"] == ["logs/job-12345.out"]

    def test_ssh_logs(self):
        rt = _make_rt("ssh")
        rt.job_ops.get_job_output_detailed.return_value = {
            "output": "stdout content",
            "error": "stderr content",
            "found_files": ["a.out", "a.err"],
        }
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_logs(job_id="12345", cluster="prod")
        assert result["success"] is True
        assert result["stdout"] == "stdout content"
        assert result["stderr"] == "stderr content"
        assert result["log_files"] == ["a.out", "a.err"]

    def test_logs_empty(self):
        rt = _make_rt("local")
        rt.job_ops.get_job_output_detailed.return_value = {
            "output": "",
            "error": "",
            "found_files": [],
        }
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_logs(job_id="12345")
        assert result["success"] is True
        assert result["stdout"] == ""
        assert result["log_files"] == []


class TestArrayJobIds:
    """Array task IDs (e.g. '12345_7') are passed through verbatim as strings
    (REQ-F4): the ops receive ``"12345_7"``, never a mangled ``123457``."""

    @staticmethod
    def _job() -> MagicMock:
        job = MagicMock()
        job.name = "j"
        job.job_id = "12345_7"
        job._status.value = "RUNNING"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        return job

    def test_status_passes_array_id_as_string(self):
        rt = _make_rt("ssh")
        rt.job_ops.status.return_value = self._job()
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="12345_7", cluster="prod")
        assert result["success"] is True
        rt.job_ops.status.assert_called_once_with("12345_7")

    def test_cancel_passes_array_id_as_string(self):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = cancel_job(job_id="12345_7", cluster="prod")
        assert result["success"] is True
        assert result["job_id"] == "12345_7"
        rt.job_ops.cancel.assert_called_once_with("12345_7")

    def test_logs_pass_array_id(self):
        rt = _make_rt("local")
        rt.job_ops.get_job_output_detailed.return_value = {
            "output": "",
            "error": "",
            "found_files": [],
        }
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_logs(job_id="12345_7")
        assert result["success"] is True
        assert rt.job_ops.get_job_output_detailed.call_args.args[0] == "12345_7"

    @pytest.mark.parametrize("bad", ["123+0", "12a", "1__2"])
    def test_malformed_and_hetjob_ids_rejected_without_calling_ops(self, bad):
        rt = _make_rt("ssh")
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            assert get_job_status(job_id=bad, cluster="prod")["success"] is False
            assert cancel_job(job_id=bad, cluster="prod")["success"] is False
        rt.job_ops.status.assert_not_called()
        rt.job_ops.cancel.assert_not_called()

    def test_status_accepts_plain_numeric_id(self):
        rt = _make_rt("local")
        job = MagicMock()
        job.name = "j"
        job.job_id = "100"
        job._status.value = "RUNNING"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        rt.job_ops.status.return_value = job
        with patch("srunx.mcp.tools.jobs.mcp_transport", _fake_transport(rt)):
            result = get_job_status(job_id="100")
        assert result["success"] is True
        rt.job_ops.status.assert_called_once_with("100")


class TestExplicitCluster:
    """MCP tools never fall back to ``default_cluster`` / $SRUNX_CLUSTER."""

    def test_list_jobs_without_cluster_fails(self, monkeypatch):
        monkeypatch.setenv("SRUNX_CLUSTER", "local")
        result = list_jobs()
        assert result["success"] is False
        assert "cluster" in result["error"].lower()

    def test_submit_without_cluster_fails(self):
        result = submit_job(command="echo hi")
        assert result["success"] is False

    def test_unknown_cluster_fails(self):
        result = cancel_job(job_id="1", cluster="nope")
        assert result["success"] is False


class TestSubmitDefaultsFromConfig:
    def test_omitted_resources_come_from_project_defaults(self, tmp_path):
        from srunx.common.config import clear_settings_cache

        root = tmp_path / "proj"
        (root / ".srunx").mkdir(parents=True)
        (root / ".srunx" / "config.toml").write_text(
            'name = "proj"\n\n'
            "[defaults.resources]\n"
            "nodes = 3\n\n"
            "[clusters.local.defaults.resources]\n"
            'partition = "gpu"\n'
        )
        clear_settings_cache()
        captured = {}

        def fake_submit(job, **kwargs):
            captured["job"] = job
            job.job_id = 1
            return job

        with patch(
            "srunx.slurm.local.Slurm.submit", side_effect=fake_submit, autospec=False
        ):
            result = submit_job(
                command="echo hi",
                cluster="local",
                project=str(root),
                gpus_per_node=2,
            )
        assert result["success"] is True, result
        job = captured["job"]
        assert job.resources.nodes == 3
        assert job.resources.partition == "gpu"
        assert job.resources.gpus_per_node == 2
