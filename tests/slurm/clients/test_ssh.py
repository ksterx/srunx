"""Tests for SlurmSSHClient connection resolution (srunx.slurm.clients.ssh)."""

from __future__ import annotations

import pytest

from srunx.slurm.clients import ssh as ssh_mod
from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.ssh.core import ssh_config
from srunx.ssh.core.config import ServerProfile
from srunx.ssh.core.ssh_config import SSHHost

IAP = "gcloud compute start-iap-tunnel %h %p --listen-on-stdin --zone=z"


class _CM:
    def __init__(self, profile: ServerProfile) -> None:
        self._profile = profile

    def get_profile(self, name: str, *, with_mounts: bool = True):
        return self._profile


@pytest.fixture
def iap_host() -> SSHHost:
    return SSHHost(
        hostname="instance-1", user="me", identity_files=("/k",), proxy_command=IAP
    )


def _patch(monkeypatch, profile: ServerProfile, hosts: dict[str, SSHHost]) -> None:
    monkeypatch.setattr(ssh_mod, "ConfigManager", lambda: _CM(profile))
    monkeypatch.setattr(
        ssh_config,
        "resolve_ssh_host",
        lambda name, **_kw: hosts.get(name) or SSHHost(hostname=name),
    )


def test_ssh_host_profile_carries_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": iap_host})

    client = SlurmSSHClient(profile_name="gcp")

    assert client._client.connection.proxy_command == IAP
    assert client._client.connection.proxy_jump is None
    spec = client.connection_spec
    assert spec.proxy_command == IAP
    rsync = client._client._rsync_client
    assert rsync is not None and rsync.proxy_command == IAP


def test_direct_profile_picks_up_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="iap", username="me", key_filename="/k")
    _patch(monkeypatch, profile, {"iap": iap_host})

    client = SlurmSSHClient(profile_name="gcp")

    assert client.connection_spec.proxy_command == IAP
    assert client._client.files._rsync_client is not None
    assert client._client.files._rsync_client.proxy_command == IAP


def test_from_spec_preserves_proxy_command(monkeypatch, iap_host):
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": iap_host})

    clone = SlurmSSHClient.from_spec(SlurmSSHClient(profile_name="gcp").connection_spec)

    assert clone._client.connection.proxy_command == IAP
    assert clone.connection_spec.proxy_command == IAP


def test_proxy_jump_profile_unchanged(monkeypatch):
    host = SSHHost(
        hostname="dgx", user="me", identity_files=("/k",), proxy_jump="bastion"
    )
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="dgx")
    _patch(monkeypatch, profile, {"dgx": host})

    spec = SlurmSSHClient(profile_name="dgx").connection_spec

    assert spec.proxy_jump == "bastion"
    assert spec.proxy_command is None


def test_failed_proxy_error_reaches_caller(monkeypatch):
    monkeypatch.setenv("SHELL", "/bin/sh")
    client = SlurmSSHClient(
        hostname="srunx-proxy-target.invalid",
        username="me",
        key_filename="/nonexistent/key",
        proxy_command="sh -c 'echo \"ERROR: (gcloud) IAP denied\" >&2; exit 1'",
    )

    with pytest.raises(RuntimeError, match="IAP denied"):
        client._ensure_connected()


def test_userless_host_resolves_local_user_and_clones(monkeypatch):
    import getpass

    host = SSHHost(
        hostname="instance-1", user="", identity_files=("/k",), proxy_command=IAP
    )
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="iap")
    _patch(monkeypatch, profile, {"iap": host})

    spec = SlurmSSHClient(profile_name="gcp").connection_spec
    assert spec.username == getpass.getuser()

    clone = SlurmSSHClient.from_spec(spec)  # used to raise: empty username
    assert clone.connection_spec.proxy_command == IAP


def test_explicit_cluster_port_survives_userless_block(monkeypatch):
    host = SSHHost(hostname="h.example.org", user="", identity_files=("/k",))
    profile = ServerProfile(
        hostname="h.example.org", username="me", key_filename="/k", port=2222
    )
    _patch(monkeypatch, profile, {"h.example.org": host})

    assert SlurmSSHClient(profile_name="c").connection_spec.port == 2222


def test_alias_with_several_identity_files_keeps_all(monkeypatch):
    host = SSHHost(hostname="h.example.org", user="me", identity_files=("/a", "/b"))
    profile = ServerProfile(hostname="", username="", key_filename="", ssh_host="h")
    _patch(monkeypatch, profile, {"h": host})

    client = SlurmSSHClient(profile_name="c")

    assert client.connection_spec.key_filename == ("/a", "/b")
    assert client._client.connection.key_filename == ("/a", "/b")
    clone = SlurmSSHClient.from_spec(client.connection_spec)
    assert clone.connection_spec.key_filename == ("/a", "/b")


def _unreachable_client(monkeypatch):
    client = SlurmSSHClient(
        hostname="unreachable.invalid", username="me", key_filename="/nonexistent/key"
    )
    attempts: list[int] = []

    def connect() -> bool:
        attempts.append(1)
        return False

    monkeypatch.setattr(client._client, "connect", connect)
    return client, attempts


def test_connect_failure_is_a_typed_runtime_error(monkeypatch):
    from srunx.common.exceptions import SSHConnectError, TransportConnectionError

    client, _ = _unreachable_client(monkeypatch)
    with pytest.raises(SSHConnectError) as info:
        client._ensure_connected()
    # Old ``except RuntimeError`` handlers still catch it.
    assert isinstance(info.value, RuntimeError)
    assert isinstance(info.value, TransportConnectionError)


def test_typed_cancel_reports_a_connect_failure_as_connection_error(monkeypatch):
    from srunx.common.exceptions import RemoteCommandError, TransportConnectionError

    client, _ = _unreachable_client(monkeypatch)
    with pytest.raises(TransportConnectionError) as info:
        client.cancel("123")
    assert not isinstance(info.value, RemoteCommandError)


def test_cancel_service_tries_an_unreachable_cluster_once(monkeypatch):
    """The real adapter's connect failure makes the cancel service skip the
    rest of that cluster's jobs instead of reconnecting for each one."""
    from srunx.runtime.workflow.cancel import _cancel_jobs

    client, attempts = _unreachable_client(monkeypatch)
    cancelled, warnings = _cancel_jobs(
        [("1", "a", "ssh:dead"), ("2", "b", "ssh:dead")],
        lambda _j: None,
        cancel_for=lambda _key: client.cancel_job,
    )
    assert cancelled == []
    assert len(attempts) == 1
    assert "skipped" in warnings[1]


from srunx.slurm.scancel import UID_COMMAND, remote_scancel_command  # noqa: E402

EXIT_0 = "srunx-scancel-exit=0\n"


READ_ONLY = "srunx-unset-failed=SCANCEL_STATE\n"


class TestCancelMany:
    @staticmethod
    def _adapter(*answers, options: list[dict] | None = None):
        """An adapter whose ``run_slurm_command`` gives *answers* in turn
        (the keyword arguments of each call go to *options*)."""
        commands: list[str] = []
        queue = list(answers)
        adapter = object.__new__(SlurmSSHClient)

        def run(cmd: str, **kwargs):
            commands.append(cmd)
            if options is not None:
                options.append(kwargs)
            answer = queue.pop(0)
            if isinstance(answer, BaseException):
                raise answer
            return answer

        adapter.run_slurm_command = run  # type: ignore[method-assign]
        return adapter, commands

    def test_one_quoted_verbose_scancel_for_every_id(self):
        from srunx.slurm.scancel import CancelOutcome

        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: Terminating job 3_[1-3]\n"
            "scancel: error: Kill job error on job id 2: "
            "Job/step already completing or completed\n"
        )
        adapter, commands = self._adapter((EXIT_0, stderr, 0))
        result = adapter.cancel_many(["1", "2", "3_[1-3]"])
        assert commands == [
            remote_scancel_command(["scancel", "-v", "1", "2", "3_[1-3]"])
        ]
        assert result.outcomes == [
            CancelOutcome("1", "cancelled"),
            CancelOutcome("2", "refused", "Job/step already completing or completed"),
            CancelOutcome("3_[1-3]", "cancelled"),
        ]

    def test_filters_are_limited_to_the_remote_uid(self):
        # A login profile may print to stdout around the marker line.
        options: list[dict] = []
        adapter, commands = self._adapter(
            ("Welcome\nsrunx-uid=1001\n", "", 0), (EXIT_0, "", 0), options=options
        )
        adapter.cancel_many([], name="my job", state="R")
        assert commands == [
            UID_COMMAND,
            remote_scancel_command(
                ["scancel", "-v", "--name=my job", "--state=R", "--user=1001"]
            ),
        ]
        # Only scancel needs its own variables removed.
        assert options == [{}, {"unset_env_prefixes": ("SCANCEL_",)}]

    def test_scancel_runs_after_the_shared_unset_loop(self):
        """#300: SCANCEL_* go through the same fail-closed loop as srunx's
        own queries (joined to the setup and to scancel with ``&&``)."""
        options: list[dict] = []
        adapter, _ = self._adapter((EXIT_0, "", 0), options=options)
        adapter.cancel_many(["1"])
        assert options == [{"unset_env_prefixes": ("SCANCEL_",)}]

    def test_read_only_variable_leaves_every_id_unconfirmed(self):
        """#300: the loop stopped the shell before scancel; nothing is
        confirmed and the variable is named."""
        adapter, _ = self._adapter(("", READ_ONLY, 1))
        result = adapter.cancel_many(["1", "2_[1-3]"])
        assert result.completed is False
        assert [o.status for o in result.outcomes] == ["unknown", "unknown"]
        for outcome in result.outcomes:
            assert "scancel did not run" in outcome.detail
            assert "SCANCEL_STATE is read-only" in outcome.detail
        assert result.not_run == result.outcomes[0].detail

    def test_read_only_variable_stops_a_filter_cancel(self):
        adapter, commands = self._adapter(
            ("srunx-uid=1001\n", "", 0), ("", READ_ONLY, 1)
        )
        result = adapter.cancel_many([], name="train")
        assert len(commands) == 2
        assert result.outcomes == []
        assert result.completed is False
        assert result.not_run is not None and "SCANCEL_STATE" in result.not_run

    def test_failed_setup_confirms_nothing(self):
        """A setup step failed: the shell printed neither marker."""
        adapter, _ = self._adapter(("", "", 1))
        result = adapter.cancel_many(["1"])
        assert result.completed is False
        assert result.not_run is None
        assert [o.status for o in result.outcomes] == ["unknown"]

    def test_errno_exit_keeps_confirmed_ids(self):
        from srunx.slurm.scancel import CancelOutcome

        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: error: Kill job error on job id 2: Access/permission denied\n"
        )
        adapter, _ = self._adapter(("srunx-scancel-exit=210\n", stderr, 210))
        result = adapter.cancel_many(["1", "2"])
        assert result.completed is True
        assert result.returncode == 210
        assert result.outcomes == [
            CancelOutcome("1", "cancelled"),
            CancelOutcome("2", "refused", "Access/permission denied"),
        ]

    def test_missing_marker_confirms_nothing(self):
        # The remote shell died (or was killed) before scancel finished.
        stderr = "scancel: Terminating job 1\n"
        adapter, _ = self._adapter(("", stderr, 255))
        result = adapter.cancel_many(["1"])
        assert result.completed is False
        assert [o.status for o in result.outcomes] == ["unknown"]

    @pytest.mark.parametrize(
        "answer", [("", "id: boom\n", 1), ("srunx-uid=me\n", "", 0), ("1001\n", "", 0)]
    )
    def test_unreadable_uid_cancels_nothing(self, answer):
        from srunx.common.exceptions import RemoteCommandError

        adapter, commands = self._adapter(answer)
        with pytest.raises(RemoteCommandError):
            adapter.cancel_many([], name="train")
        assert commands == [UID_COMMAND]

    def test_several_remote_clusters_are_refused(self):
        """The remote shell found SLURM_CLUSTERS listing several clusters (after
        the login profile) and stopped before scancel."""
        from srunx.common.exceptions import AmbiguousClustersError

        adapter, commands = self._adapter(
            ("srunx-scancel-refused=SLURM_CLUSTERS\n", "", 0)
        )
        with pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"):
            adapter.cancel_many(["1", "2"])
        assert commands == [remote_scancel_command(["scancel", "-v", "1", "2"])]

    def test_ssh_failure_is_a_transport_error(self):
        import paramiko

        from srunx.common.exceptions import TransportConnectionError

        adapter, _ = self._adapter(paramiko.SSHException("reset"))
        with pytest.raises(TransportConnectionError):
            adapter.cancel_many(["1"])

    def test_connect_failure_stays_a_connection_error(self, monkeypatch):
        from srunx.common.exceptions import TransportConnectionError

        client, _ = _unreachable_client(monkeypatch)
        with pytest.raises(TransportConnectionError):
            client.cancel_many(["1", "2"])


def test_cluster_timeouts_reach_the_connection_and_pooled_clones(monkeypatch):
    """#282: the cluster's timeouts apply to the adapter and every sweep clone."""
    host = SSHHost(hostname="dgx", user="me", identity_files=("/k",))
    profile = ServerProfile(
        hostname="",
        username="",
        key_filename="",
        ssh_host="dgx",
        connect_timeout=4,
        command_timeout=200,
    )
    _patch(monkeypatch, profile, {"dgx": host})

    client = SlurmSSHClient(profile_name="dgx")
    clone = SlurmSSHClient.from_spec(client.connection_spec)

    for adapter in (client, clone):
        assert adapter._client.connection.connect_timeout == 4
        assert adapter._client.connection.command_timeout == 200
    assert clone.connection_spec == client.connection_spec


def test_direct_hostname_client_accepts_timeouts():
    client = SlurmSSHClient(
        hostname="h", username="me", connect_timeout=2.5, command_timeout=30
    )
    assert client._client.connection.connect_timeout == 2.5
    assert client._client.connection.command_timeout == 30
    assert client.connection_spec.connect_timeout == 2.5


class TestSingleCancel:
    """#283: ``cancel`` / ``cancel_job`` run the same ``scancel -v`` as
    ``cancel_many`` and raise unless scancel confirmed the cancel."""

    @staticmethod
    def _adapter(stdout: str, stderr: str, code: int = 0):
        """A real adapter whose remote SLURM shell gives one fixed answer."""
        import threading
        from types import SimpleNamespace

        commands: list[str] = []

        def execute(cmd: str, *_a, **_k):
            commands.append(cmd)
            return stdout, stderr, code

        adapter = object.__new__(SlurmSSHClient)
        adapter._io_lock = threading.RLock()
        adapter._profile_name = "dgx"
        adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
        adapter._client = SimpleNamespace(  # type: ignore[assignment]
            slurm=SimpleNamespace(slurm_path=None, execute_slurm_command=execute)
        )
        return adapter, commands

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    def test_confirmed_cancel_uses_the_cleaned_verbose_command(self, method):
        adapter, commands = self._adapter(EXIT_0, "scancel: Terminating job 123_4\n")
        getattr(adapter, method)("123_4")
        assert commands == [remote_scancel_command(["scancel", "-v", "123_4"])]

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    @pytest.mark.parametrize(
        ("reason", "exit_code", "error"),
        [
            ("Invalid job id specified", 0, "JobNotFoundError"),
            ("Job/step already completing or completed", 0, "JobAlreadyTerminalError"),
            ("Access/permission denied", 210, "JobCancelRefusedError"),
        ],
    )
    def test_scancel_refusals_raise(self, method, reason, exit_code, error):
        from srunx.common import exceptions

        stderr = (
            "scancel: Terminating job 5\n"
            f"scancel: error: Kill job error on job id 5: {reason}\n"
        )
        adapter, _ = self._adapter(f"srunx-scancel-exit={exit_code}\n", stderr)
        with pytest.raises(getattr(exceptions, error)):
            getattr(adapter, method)("5")

    @pytest.mark.parametrize(
        ("stdout", "stderr", "code"),
        [
            ("", "scancel: Terminating job 5\n", 255),  # shell died: no marker
            (EXIT_0, "", 0),  # scancel said nothing about the id
        ],
    )
    def test_unconfirmed_cancel_is_not_success(self, stdout, stderr, code):
        from srunx.common.exceptions import SchedulerUnavailableError

        adapter, _ = self._adapter(stdout, stderr, code)
        with pytest.raises(SchedulerUnavailableError):
            adapter.cancel("5")

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    def test_read_only_scancel_variable_is_unavailable(self, method):
        """#300: scancel did not run, as for any unconfirmed cancel."""
        from srunx.common.exceptions import SchedulerUnavailableError

        adapter, commands = self._adapter("", READ_ONLY, 1)
        with pytest.raises(SchedulerUnavailableError) as info:
            getattr(adapter, method)("5")
        assert "Job 5 may not be cancelled" in str(info.value)
        assert "SCANCEL_STATE" in str(info.value)
        assert len(commands) == 1

    @pytest.mark.parametrize("method", ["cancel", "cancel_job"])
    def test_several_remote_clusters_are_a_refusal(self, method):
        from srunx.common.exceptions import AmbiguousClustersError

        adapter, _ = self._adapter("srunx-scancel-refused=SLURM_CLUSTERS\n", "")
        with pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"):
            getattr(adapter, method)("5")

    @pytest.mark.parametrize("bad", ["0", "4294967294", "5_[3-1]"])
    def test_ids_scancel_cannot_take_are_rejected_before_any_command(self, bad):
        adapter, commands = self._adapter(EXIT_0, "")
        with pytest.raises(ValueError):
            adapter.cancel(bad)
        assert commands == []


# --- job logs (#272) ------------------------------------------------------

_SLURM = {"scontrol", "squeue", "sacct"}


class _Cluster:
    """Stands in for ``run_slurm_command``.

    SLURM commands get the answer of ``slurm(argv)`` (``None``: the command
    fails); file commands (the search, ``$HOME`` and read scripts) really run
    here with ``HOME`` set to *home*, after the same ``shlex`` round trip as
    over SSH. *banner* is put in front of every stdout, as a login shell that
    prints on stdout does.
    """

    def __init__(
        self, slurm=None, *, home: str = "/nonexistent-home", banner: str = ""
    ) -> None:
        self.slurm = slurm or (lambda argv: None)
        self.home = home
        self.banner = banner
        self.calls: list[tuple[list[str], float | None]] = []
        self.unset: list[tuple[list[str], tuple[str, ...]]] = []

    def __call__(
        self,
        cmd: str,
        *,
        timeout: float | None = None,
        unset_env_prefixes: tuple[str, ...] = (),
    ):
        import os
        import shlex
        import subprocess

        argv = shlex.split(cmd)
        self.calls.append((argv, timeout))
        self.unset.append((argv, tuple(unset_env_prefixes)))
        if argv[0] in _SLURM:
            out, err, rc = self.slurm(argv) or ("", "", 1)
        else:
            p = subprocess.Popen(
                argv,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={**os.environ, "HOME": self.home},
            )
            out, err = p.communicate()
            rc = p.returncode
        return self.banner + out, err, rc

    @staticmethod
    def kind(argv: list[str]) -> str:
        """``find`` / ``home`` / ``read`` for srunx's scripts, else the binary."""
        from srunx.slurm.logs import _FIND_SCRIPT, _HOME_SCRIPT, _READ_SCRIPT

        scripts = {_FIND_SCRIPT: "find", _HOME_SCRIPT: "home", _READ_SCRIPT: "read"}
        if argv[:2] == ["sh", "-c"]:
            return scripts.get(argv[2], "sh")
        return argv[0]

    def ran(self, name: str) -> list[list[str]]:
        return [argv for argv, _ in self.calls if self.kind(argv) == name]


def _scontrol(stdout: str, stderr: str | None = None, *, extra: str = ""):
    text = (
        f"JobId=55 JobName=train{extra}\n   UserId=alice(1000) GroupId=g(1)\n"
        f"   WorkDir=/w\n   StdErr={stderr or stdout}\n   StdOut={stdout}\n"
    )
    return lambda argv: (text, "", 0) if argv[0] == "scontrol" else None


def _log_adapter(monkeypatch, cluster: _Cluster) -> SlurmSSHClient:
    client = SlurmSSHClient(hostname="h", username="me")
    monkeypatch.setattr(client, "run_slurm_command", cluster)
    return client


class TestJobLogs:
    def test_scontrol_paths_then_only_new_bytes(self, monkeypatch, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("epoch 1\n")
        err.write_text("warn\n")
        client = _log_adapter(monkeypatch, _Cluster(_scontrol(str(out), str(err))))
        assert client.get_job_output("55") == ("epoch 1\n", "warn\n", 8, 5)
        with out.open("a") as f:
            f.write("epoch 2\n")
        assert client.get_job_output("55", stdout_offset=8, stderr_offset=5) == (
            "epoch 2\n",
            "",
            16,
            5,
        )

    def test_array_task_log_with_a_and_a_pattern(self, monkeypatch, tmp_path):
        (tmp_path / "slurm-123_4.out").write_text("task four\n")

        def slurm(argv):
            if argv[0] == "scontrol":
                assert argv[-1] == "123_4"
                return (
                    "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=arr\n"
                    f"   WorkDir={tmp_path}\n"
                    f"   StdErr={tmp_path}/slurm-%A_%a.out\n"
                    f"   StdOut={tmp_path}/slurm-%A_%a.out\n",
                    "",
                    0,
                )
            return None

        client = _log_adapter(monkeypatch, _Cluster(slurm))
        chunk = client.tail_log_incremental("123_4", last_n=10)
        assert (chunk.stdout, chunk.stderr) == ("task four\n", "")
        assert chunk.stdout_offset == len("task four\n")

    def test_finished_job_from_sacct(self, monkeypatch, tmp_path):
        (tmp_path / "logs").mkdir()
        (tmp_path / "logs" / "train_77.out").write_text("done\n")

        def slurm(argv):
            if argv[0] == "sacct" and "StdOut" in argv[-1]:
                return f"77|77|logs/%x_%j.out||{tmp_path}|train|alice\n", "", 0
            return None

        client = _log_adapter(monkeypatch, _Cluster(slurm))
        assert client.get_job_output("77") == ("done\n", "", 5, 0)

    def test_workdir_search_uses_the_long_timeout(self, monkeypatch, tmp_path):
        (tmp_path / "logs").mkdir()
        (tmp_path / "logs" / "trial_51053.log").write_text("hello\n")

        def slurm(argv):
            if argv[0] == "sacct" and "StdOut" not in argv[-1]:
                return f"51053|51053|{tmp_path}|trial|alice\n", "", 0
            return None

        cluster = _Cluster(slurm)
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("51053")[0] == "hello\n"
        timeouts = {cluster.kind(argv): t for argv, t in cluster.calls}
        assert timeouts["find"] == client.long_command_timeout
        assert timeouts["scontrol"] is None
        assert timeouts["sacct"] is None

    def test_scheduler_lookups_drop_inherited_query_variables(
        self, monkeypatch, tmp_path
    ):
        """A login profile's ``SQUEUE_*`` / ``SACCT_*`` filters could hide the
        job's record (#296); the file search and reads are left as they were."""
        from srunx.common.slurm_env import QUERY_ENV_PREFIXES

        (tmp_path / "logs").mkdir()
        (tmp_path / "logs" / "trial_51053.log").write_text("hello\n")

        def slurm(argv):
            if argv[0] == "sacct" and "StdOut" not in argv[-1]:
                return f"51053|51053|{tmp_path}|trial|alice\n", "", 0
            return None

        cluster = _Cluster(slurm)
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("51053")[0] == "hello\n"
        unset = {cluster.kind(argv): p for argv, p in cluster.unset}
        assert unset["scontrol"] == QUERY_ENV_PREFIXES
        assert unset["squeue"] == QUERY_ENV_PREFIXES
        assert unset["sacct"] == QUERY_ENV_PREFIXES
        assert unset["find"] == ()
        assert unset["read"] == ()

    def test_empty_file_is_empty_without_a_search(self, monkeypatch, tmp_path):
        log = tmp_path / "job.log"
        log.write_text("")
        cluster = _Cluster(_scontrol(str(log)))
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("55", last_n=10) == ("", "", 0, 0)
        assert cluster.ran("find") == []

    def test_no_log_raises_not_found_after_searching_home(self, monkeypatch, tmp_path):
        from srunx.slurm.logs import LogNotFoundError

        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        cluster = _Cluster(home=str(tmp_path))
        client = _log_adapter(monkeypatch, cluster)
        with pytest.raises(LogNotFoundError) as info:
            client.get_job_output("55")
        assert info.value.tried[-1] == f"pattern: no match in {tmp_path}"
        assert [a[5:8] for a in cluster.ran("find")] == [
            [str(tmp_path), "-maxdepth", "3"]
        ]

    def test_login_shell_output_is_not_log_content(self, monkeypatch, tmp_path):
        """A profile printing on stdout must not break reads or lookups (#272)."""
        out = tmp_path / "o.out"
        out.write_text("epoch 1\n")
        banner = "Last login: today\nsrunx-log-0 5 0 5 0\n/etc/hosts\n"
        cluster = _Cluster(_scontrol(str(out)), home=str(tmp_path), banner=banner)
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("55") == ("epoch 1\n", "", 8, 0)
        assert client.get_job_output("55", last_n=1) == ("epoch 1\n", "", 8, 0)
        with out.open("a") as f:
            f.write("epoch 2\n")
        assert client.get_job_output("55", stdout_offset=8)[:3] == ("epoch 2\n", "", 16)
        # One command per read: measuring and reading are one script.
        assert len(cluster.ran("read")) == 3

        (tmp_path / "x_77.log").write_text("found\n")
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        cluster = _Cluster(home=str(tmp_path), banner=banner)
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("77")[0] == "found\n"

    def test_rewritten_log_is_read_from_the_start(self, monkeypatch, tmp_path):
        out = tmp_path / "o.out"
        out.write_text("A" * 100)
        client = _log_adapter(monkeypatch, _Cluster(_scontrol(str(out))))
        out.write_text("again\n")
        chunk = client.tail_log_incremental("55", 100, 0)
        assert (chunk.stdout, chunk.stdout_offset, chunk.restarted) == (
            "again\n",
            6,
            True,
        )

    def test_home_search_finds_the_newest_match(self, monkeypatch, tmp_path):
        import os

        (tmp_path / "a").mkdir()
        old, new = tmp_path / "a" / "x_55.log", tmp_path / "y_55.log"
        old.write_text("old\n")
        new.write_text("new\n")
        os.utime(old, (1, 1))
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        client = _log_adapter(monkeypatch, _Cluster(home=str(tmp_path)))
        assert client.get_job_output("55")[0] == "new\n"

    def test_known_path_that_cannot_be_read_raises(self, monkeypatch, tmp_path):
        from srunx.slurm.logs import LogUnreadableError

        cluster = _Cluster(_scontrol(str(tmp_path / "pending.out")))
        client = _log_adapter(monkeypatch, cluster)
        with pytest.raises(LogUnreadableError):
            client.get_job_output("55")

    @pytest.mark.parametrize(
        "raised, expected",
        [
            ("ssh", "TransportConnectionError"),
            ("timeout", "TransportTimeoutError"),
            ("auth", "TransportAuthError"),
        ],
    )
    def test_ssh_failure_is_a_transport_error_not_a_missing_log(
        self, monkeypatch, raised, expected
    ):
        import paramiko

        from srunx.common import exceptions

        errors = {
            "ssh": paramiko.SSHException("session not active"),
            "timeout": TimeoutError("no output"),
            "auth": paramiko.AuthenticationException("denied"),
        }
        calls: list[str] = []

        def down(cmd: str, *, timeout: float | None = None, unset_env_prefixes=()):
            calls.append(cmd)
            raise errors[raised]

        client = SlurmSSHClient(hostname="h", username="me")
        monkeypatch.setattr(client, "run_slurm_command", down)
        with pytest.raises(getattr(exceptions, expected)):
            client.get_job_output("55")
        assert len(calls) == 1

    def test_unreachable_cluster_is_tried_once(self, monkeypatch):
        from srunx.common.exceptions import TransportConnectionError

        client, attempts = _unreachable_client(monkeypatch)
        with pytest.raises(TransportConnectionError):
            client.tail_log_incremental("55")
        assert len(attempts) == 1

    def test_location_cached_only_for_offsets_above_zero(self, monkeypatch, tmp_path):
        out = tmp_path / "o.out"
        out.write_text("abc\n")
        cluster = _Cluster(_scontrol(str(out)))
        client = _log_adapter(monkeypatch, cluster)
        client.get_job_output("55")
        client.get_job_output("55", stdout_offset=4)
        assert len(cluster.ran("scontrol")) == 1
        client.get_job_output("55")
        assert len(cluster.ran("scontrol")) == 2

    def test_cached_location_refreshed_after_unreadable_read(
        self, monkeypatch, tmp_path
    ):
        first, moved = tmp_path / "a.out", tmp_path / "b.out"
        first.write_text("1234")
        answer = {"path": str(first)}
        cluster = _Cluster(lambda argv: _scontrol(answer["path"])(argv))
        client = _log_adapter(monkeypatch, cluster)
        assert client.get_job_output("55")[2] == 4
        first.unlink()
        moved.write_text("1234more")
        answer["path"] = str(moved)
        assert client.get_job_output("55", stdout_offset=4)[:3] == ("more", "", 8)
        assert len(cluster.ran("scontrol")) == 2

    def test_tail_passes_the_job_name_to_the_search(self, monkeypatch, tmp_path):
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        (tmp_path / "train_55.log").write_text("named\n")
        cluster = _Cluster(home=str(tmp_path))
        client = _log_adapter(monkeypatch, cluster)
        chunk = client.tail_log_incremental("55", job_name="train")
        assert chunk.stdout == "named\n"
        (find,) = cluster.ran("find")
        assert "train_55.log" in find

    def test_detailed_output_for_the_workflow_runner(self, monkeypatch, tmp_path):
        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("out\n")
        err.write_text("err\n")
        client = _log_adapter(monkeypatch, _Cluster(_scontrol(str(out), str(err))))
        info = client.get_job_output_detailed("55", "train")
        assert info["found_files"] == [str(out), str(err)]
        assert info["primary_log"] == str(out)
        assert (info["output"], info["error"]) == ("out\n", "err\n")
        skipped = client.get_job_output_detailed("55", skip_content=True)
        assert (skipped["output"], skipped["error"]) == ("", "")

    def test_detailed_output_lists_what_was_tried(self, monkeypatch, tmp_path):
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        client = _log_adapter(monkeypatch, _Cluster(home=str(tmp_path)))
        info = client.get_job_output_detailed("55")
        assert info["found_files"] == []
        assert info["primary_log"] is None
        searched = info["searched_dirs"]
        assert isinstance(searched, list)
        assert searched[-1] == f"pattern: no match in {tmp_path}"
        assert not any("/tmp " in s or s.endswith("/tmp") for s in searched)
