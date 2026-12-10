"""srunx's own scheduler queries over SSH ignore the login profile's
``SQUEUE_*`` / ``SACCT_*`` variables (#296).

The "cluster" is a local bash: the SSH adapter's whole command (environment
setup with the login files, the unset loop, the query) runs as the remote
login shell would run it, with a ``HOME`` whose ``.bashrc`` exports the
variables and SLURM shims in the discovered SLURM directory. Job 7 runs in
partition ``gpu`` from a snapshot directory; like real ``squeue``, the shim
hides it when ``SQUEUE_PARTITION`` names another partition. Every shim
records the ``SQUEUE_*`` / ``SACCT_*`` variables it was started with.
"""

from __future__ import annotations

import shlex
import shutil
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.snapshot.gc import job_report, slurm_runner
from srunx.snapshot.job_states import lookup_lease_job, query_job_cluster
from srunx.snapshot.prune import decide, targets_for
from srunx.ssh.core.client import SSHSlurmClient
from tests.integration._local_shell import REAL_RUN
from tests.slurm.clients.test_ssh_run import _bare_adapter
from tests.snapshot.test_prune import (
    POLICY,
    REPO,
    SHA,
    SHA2,
    inv,
    lrec,
    make_lease,
    repo,
    snap,
)

SNAPSHOT_DIR = f"/r/snap/{REPO}/trees/{SHA}"
LOG = "/w/train-7.out"
PARTITION_PROFILE = "export SQUEUE_PARTITION=cpu\nexport SACCT_LOCAL=1\n"

_SQUEUE = rf"""
case ",${{SQUEUE_PARTITION:-gpu}}," in *,gpu,*) ;; *) exit 0 ;; esac
case "$*" in
  *"-O JobID"*)
    printf '7|srunx|7|srunx|N/A|srunx|R|srunx|alice|srunx|train|srunx|/w|srunx|{LOG}|srunx|{LOG}|srunx|\n' ;;
  *"-O ArrayJobID"*) echo "7 clusterA RUNNING alice" ;;
  *"-O Cluster"*) echo "clusterA" ;;
  *)
    US=$(printf '\037')
    printf '7%s7%sRUNNING%s{SNAPSHOT_DIR}%s{SNAPSHOT_DIR}/train.sbatch\n' \
      "$US" "$US" "$US" "$US" ;;
esac
"""
# Accounting has not recorded job 7 yet; lease job 10 has ended.
_SACCT = """
case "$*" in
  *"JobID,State,End,Cluster"*) echo "10|COMPLETED|1500|clusterA" ;;
esac
"""
_SCONTROL = """
case "$*" in
  "show config") echo "MinJobAge = 300 sec" ;;
  *) echo "scontrol: denied" >&2; exit 1 ;;
esac
"""


@dataclass
class Cluster:
    adapter: SlurmSSHClient
    sent: list[str]
    leaks: Path

    @property
    def rt(self) -> Any:
        return SimpleNamespace(job_ops=self.adapter)

    def leaked(self) -> list[str]:
        return self.leaks.read_text().splitlines() if self.leaks.exists() else []


def _shim(directory: Path, name: str, body: str, leaks: Path) -> None:
    path = directory / name
    path.write_text(
        "#!/bin/sh\n"
        f"env | grep -E '^(SQUEUE|SACCT)_' | sed 's/^/{name} /' >> '{leaks}'\n" + body
    )
    path.chmod(0o755)


@pytest.fixture
def cluster(tmp_path: Path, real_subprocess: None):
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash not installed")

    def make(profile: str) -> Cluster:
        home = tmp_path / "home"
        home.mkdir()
        (home / ".bashrc").write_text(profile)
        slurm_bin = tmp_path / "slurm-bin"
        slurm_bin.mkdir()
        leaks = tmp_path / "leaks.log"
        _shim(slurm_bin, "squeue", _SQUEUE, leaks)
        _shim(slurm_bin, "sacct", _SACCT, leaks)
        _shim(slurm_bin, "scontrol", _SCONTROL, leaks)

        facade: Any = SSHSlurmClient(hostname="h", username="u", key_filename="/k")
        facade.connection.ssh_client = MagicMock()
        facade.slurm._slurm_path = str(slurm_bin)
        sent: list[str] = []

        def execute(cmd: str, **_kw: Any) -> tuple[str, str, int]:
            sent.append(cmd)
            wrapper = shlex.split(cmd)
            assert wrapper[:3] == ["bash", "-l", "-c"]
            # Without ``-l``: the command sources the login files itself, and
            # HOME points at the test's own ``.bashrc``.
            proc = REAL_RUN(
                [bash, "-c", wrapper[3]],
                env={"PATH": "/usr/bin:/bin", "HOME": str(home)},
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            return proc.stdout, proc.stderr, proc.returncode

        facade.slurm._conn.execute_command = execute
        adapter = _bare_adapter()
        adapter._client = facade
        return Cluster(adapter, sent, leaks)

    return make


def _inventory():
    lease = make_lease(1, sha=SHA2, job_id=10)
    return inv(
        repo(
            [snap(SHA), snap(SHA2, lease_ids=(lease.lease_id,))],
            [lrec(lease)],
        )
    )


class TestPrune:
    def test_profile_filter_cannot_hide_a_job_using_a_snapshot(
        self, cluster: Any
    ) -> None:
        c = cluster(PARTITION_PROFILE)
        inventory = _inventory()

        jobs = job_report(c.rt, inventory)
        plan = decide(inventory, jobs, POLICY)

        assert jobs.error is None
        verdict = next(v for v in plan.verdicts if v.snapshot.sha == SHA)
        assert not verdict.remove
        assert verdict.reason == "referenced-by-job"
        assert verdict.referenced_by == (7,)
        assert c.leaked() == []

    def test_unset_runs_before_squeue_and_sacct(self, cluster: Any) -> None:
        c = cluster(PARTITION_PROFILE)
        job_report(c.rt, _inventory())

        inner = shlex.split(c.sent[0])[3]
        loop = inner.index("compgen -e")
        assert inner.index("source ~/.bashrc") < loop
        assert loop < inner.index("squeue -h -a -t all")
        assert loop < inner.index("sacct -n -P -X")

    def test_read_only_variable_deletes_nothing(self, cluster: Any) -> None:
        c = cluster("export SQUEUE_PARTITION=cpu\nreadonly SQUEUE_PARTITION\n")
        inventory = _inventory()

        jobs = job_report(c.rt, inventory)
        plan = decide(inventory, jobs, POLICY)

        assert jobs.error is not None
        assert not any(v.remove for v in plan.verdicts)
        assert {v.reason for v in plan.verdicts} == {"scheduler-unavailable"}
        assert targets_for(plan) == {}
        assert c.leaked() == []  # squeue never ran with the variable set


class TestLeaseLookups:
    def test_snapshot_lease_finds_a_job_the_profile_would_hide(
        self, cluster: Any
    ) -> None:
        c = cluster(PARTITION_PROFILE)

        found = lookup_lease_job(7, slurm_runner(c.rt))

        assert (found.status, found.base_id, found.cluster) == (
            "found",
            7,
            "clusterA",
        )
        assert c.leaked() == []

    def test_bind_time_cluster_lookup_asks_slurmctld_without_the_filter(
        self, cluster: Any
    ) -> None:
        c = cluster(PARTITION_PROFILE)

        assert query_job_cluster(7, slurm_runner(c.rt, long_running=False)) == (
            "clusterA"
        )
        assert c.leaked() == []


class TestLogLookup:
    def test_squeue_lookup_finds_the_log_the_profile_would_hide(
        self, cluster: Any
    ) -> None:
        c = cluster(PARTITION_PROFILE)

        info = c.adapter.get_job_output_detailed("7", skip_content=True)

        assert info["primary_log"] == LOG
        assert c.leaked() == []
