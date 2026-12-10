"""Over SSH, scancel runs without the login profile's ``SCANCEL_*`` variables,
and only once srunx's environment setup has succeeded (#300).

The "cluster" is a local bash, as in ``test_inherited_query_filters.py``: the
SSH adapter's whole command (environment setup with the login files, the
shared unset loop, the ``SLURM_CLUSTERS`` check, scancel and its exit marker)
runs as the remote login shell would run it, with a ``HOME`` whose
``.bashrc`` is the test's login profile. A stand-in ``scancel``, found only
in the discovered SLURM directory, records each run with the ``SCANCEL_*``
variables it saw and confirms every id the way ``scancel -v`` does (a
``--name`` filter matches job 41).
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from srunx.common.exceptions import AmbiguousClustersError, SchedulerUnavailableError
from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.slurm.scancel import CancelOutcome, terminated_job_ids
from srunx.ssh.core.client import SSHSlurmClient
from tests.integration._local_shell import REAL_RUN
from tests.slurm.clients.test_ssh_run import _bare_adapter

FILTER_PROFILE = "export SCANCEL_STATE=PENDING\nexport SCANCEL_INTERACTIVE=1\n"
READ_ONLY_PROFILE = FILTER_PROFILE + "readonly SCANCEL_STATE\n"
TCSH = "/bin/tcsh"


@dataclass
class Cluster:
    adapter: SlurmSSHClient
    sent: list[str]
    log: Path

    def _lines(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []

    def runs(self) -> list[str]:
        """The argv of every scancel run."""
        return [line for line in self._lines() if line.startswith("run ")]

    def leaked(self) -> list[str]:
        """``SCANCEL_*`` variables a scancel run was started with."""
        return [line for line in self._lines() if line.startswith("SCANCEL_")]

    def scancel_command(self) -> str:
        """The one scancel command line, as the login shell received it."""
        (command,) = [c for c in self.sent if "scancel -v" in c]
        return command


def _scancel_shim(path: Path, log: Path) -> None:
    path.write_text(
        "#!/bin/sh\n"
        f"{{ echo \"run $*\"; env | grep '^SCANCEL_'; }} >> '{log}'\n"
        'for arg in "$@"; do\n'
        '  case "$arg" in\n'
        '    --name=*) echo "scancel: Terminating job 41" >&2 ;;\n'
        "    -*) ;;\n"
        '    *) echo "scancel: Terminating job $arg" >&2 ;;\n'
        "  esac\n"
        "done\n"
    )
    path.chmod(0o755)


@pytest.fixture
def cluster(tmp_path: Path, real_subprocess: None):
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash not installed")

    def make(
        profile: str,
        *,
        login: Sequence[str] = (),
        failing_setup: bool = False,
        bash_profile: str = "",
    ) -> Cluster:
        home = tmp_path / "home"
        home.mkdir()
        (home / ".bashrc").write_text(profile)
        if bash_profile:
            (home / ".bash_profile").write_text(bash_profile)
        slurm_bin = tmp_path / "slurm-bin"
        slurm_bin.mkdir()
        log = tmp_path / "scancel.log"
        _scancel_shim(slurm_bin / "scancel", log)

        facade: Any = SSHSlurmClient(hostname="h", username="u", key_filename="/k")
        facade.connection.ssh_client = MagicMock()
        facade.slurm._slurm_path = str(slurm_bin)
        if failing_setup:
            # Every step of today's setup ends in ``|| true``, so a step that
            # fails is added at its end.
            setup = facade.slurm._get_slurm_env_setup
            facade.slurm._get_slurm_env_setup = lambda *a, **kw: (
                setup(*a, **kw) + " && false"
            )
        sent: list[str] = []

        def execute(cmd: str, **_kw: Any) -> tuple[str, str, int]:
            sent.append(cmd)
            wrapper = shlex.split(cmd)
            assert wrapper[:3] == ["bash", "-l", "-c"]
            # With *login*, that shell gets the whole line, as sshd runs it.
            # Otherwise bash without ``-l``: the command sources the login
            # files itself, and HOME points at the test's own ``.bashrc``.
            argv = [*login, cmd] if login else [bash, "-c", wrapper[3]]
            proc = REAL_RUN(
                argv,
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
        return Cluster(adapter, sent, log)

    return make


class TestProfileVariables:
    def test_do_not_reach_scancel(self, cluster: Any) -> None:
        c = cluster(FILTER_PROFILE)

        result = c.adapter.cancel_many(["5", "6_[1-3]"])

        assert result.outcomes == [
            CancelOutcome("5", "cancelled"),
            CancelOutcome("6_[1-3]", "cancelled"),
        ]
        assert c.runs() == ["run -v 5 6_[1-3]"]
        assert c.leaked() == []

    def test_setup_loop_check_and_scancel_are_one_and_chain(self, cluster: Any) -> None:
        c = cluster(FILTER_PROFILE)
        c.adapter.cancel_many(["5"])

        sent = c.scancel_command()
        inner = shlex.split(sent)[3]
        profile = inner.index("source ~/.bashrc")
        loop = inner.index("SCANCEL_*) unset")
        check = inner.index('case "${SLURM_CLUSTERS-}"')
        scancel = inner.index("scancel -v 5")
        assert profile < loop < check < scancel
        assert "esac; done && { export PATH=" in inner
        assert ' || true; } && case "${SLURM_CLUSTERS-}"' in inner
        assert (
            "esac && { printf '\\n' >&2; scancel -v 5; "
            "printf '\\nsrunx-scancel-exit=%s\\n' \"$?\"; }"
        ) in inner
        # One line without a history event, for csh / tcsh login shells.
        assert "\n" not in sent
        assert re.search(r"!\S", sent) is None

    def test_filter_cancel_keeps_the_owner_limit(self, cluster: Any) -> None:
        c = cluster(FILTER_PROFILE)

        result = c.adapter.cancel_many([], name="train")

        assert result.completed is True
        assert terminated_job_ids(result.stderr) == ["41"]
        assert c.runs() == [f"run -v --name=train --user={os.getuid()}"]
        assert c.leaked() == []

    def test_several_slurm_clusters_are_still_refused(self, cluster: Any) -> None:
        c = cluster("export SLURM_CLUSTERS=a,b\n")

        with pytest.raises(AmbiguousClustersError):
            c.adapter.cancel_many(["5"])
        assert c.runs() == []


class TestProfileOutputWithoutNewline:
    """A login profile may leave its last line unfinished; srunx's markers and
    scancel's own lines still each start a line, so they are read."""

    def test_cancel_is_confirmed(self, cluster: Any) -> None:
        c = cluster("printf motd\n")

        result = c.adapter.cancel_many(["5"])

        assert result.outcomes == [CancelOutcome("5", "cancelled")]
        assert result.completed is True

    def test_unfinished_stderr_line_does_not_hide_scancel_lines(
        self, cluster: Any
    ) -> None:
        """``bash -l`` reads ``.bash_profile`` itself with stderr open (srunx's
        own ``source`` of the login files discards their stderr)."""
        c = cluster("", login=["/bin/bash", "-c"], bash_profile="printf warn >&2\n")

        result = c.adapter.cancel_many(["5"])

        assert result.outcomes == [CancelOutcome("5", "cancelled")]

    def test_filter_cancel_reads_the_uid(self, cluster: Any) -> None:
        c = cluster("printf motd\n")

        result = c.adapter.cancel_many([], name="train")

        assert terminated_job_ids(result.stderr) == ["41"]
        assert c.runs() == [f"run -v --name=train --user={os.getuid()}"]

    def test_several_slurm_clusters_are_refused(self, cluster: Any) -> None:
        c = cluster("printf motd\nexport SLURM_CLUSTERS=a,b\n")

        with pytest.raises(AmbiguousClustersError):
            c.adapter.cancel_many(["5"])
        assert c.runs() == []


class TestFailClosed:
    def test_read_only_variable_stops_scancel(self, cluster: Any) -> None:
        c = cluster(READ_ONLY_PROFILE)

        result = c.adapter.cancel_many(["5", "6"])

        assert c.runs() == []
        assert result.completed is False
        assert [o.status for o in result.outcomes] == ["unknown", "unknown"]
        assert "SCANCEL_STATE is read-only" in result.outcomes[0].detail
        with pytest.raises(SchedulerUnavailableError) as info:
            c.adapter.cancel("5")
        assert "Job 5 may not be cancelled" in str(info.value)
        assert "SCANCEL_STATE" in str(info.value)
        assert c.runs() == []

    def test_read_only_variable_stops_a_filter_cancel(self, cluster: Any) -> None:
        c = cluster(READ_ONLY_PROFILE)

        result = c.adapter.cancel_many([], name="train")

        assert c.runs() == []
        assert result.not_run is not None and "SCANCEL_STATE" in result.not_run

    def test_failed_setup_step_stops_scancel(self, cluster: Any) -> None:
        c = cluster(FILTER_PROFILE, failing_setup=True)

        result = c.adapter.cancel_many(["5"])

        assert c.runs() == []
        assert result.completed is False  # no exit marker was printed
        assert [o.status for o in result.outcomes] == ["unknown"]
        with pytest.raises(SchedulerUnavailableError, match="may not be cancelled"):
            c.adapter.cancel("5")
        assert c.runs() == []


@pytest.fixture
def csh_cluster(cluster: Any):
    if not os.path.exists(TCSH):
        pytest.skip(f"{TCSH} is not installed")
    return lambda profile: cluster(profile, login=[TCSH, "-f", "-c"])


class TestCshLoginShell:
    def test_cancel(self, csh_cluster: Any) -> None:
        c = csh_cluster(FILTER_PROFILE)

        result = c.adapter.cancel_many(["5"])

        assert result.outcomes == [CancelOutcome("5", "cancelled")]
        assert c.leaked() == []

    def test_read_only_variable_stops_scancel(self, csh_cluster: Any) -> None:
        c = csh_cluster(READ_ONLY_PROFILE)

        result = c.adapter.cancel_many(["5"])

        assert c.runs() == []
        assert "SCANCEL_STATE is read-only" in result.outcomes[0].detail
