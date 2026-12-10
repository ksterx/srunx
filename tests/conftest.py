"""Pytest configuration and fixtures."""

import os
import re
import subprocess
import tempfile
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest

from srunx.domain import Job, JobEnvironment, JobResource


@pytest.fixture(autouse=True)
def _isolate_srunx_dirs(tmp_path_factory, monkeypatch):
    """Point every srunx file location at a per-test tmp tree.

    * ``XDG_CONFIG_HOME`` / ``XDG_STATE_HOME`` → fresh dirs, so the
      developer's real config, DB, locks and caches never leak in or get
      written to.
    * The user config gets a single ``local`` cluster as
      ``default_cluster`` so commands that need a cluster behave like a
      plain head-node setup unless a test configures otherwise.
    * ``$SRUNX_CLUSTER`` is cleared and settings caches are reset.
    """
    import srunx.common.config as _cfg

    fake_xdg = tmp_path_factory.mktemp("xdg")
    fake_state = tmp_path_factory.mktemp("xdg_state")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(fake_xdg))
    monkeypatch.setenv("XDG_STATE_HOME", str(fake_state))
    monkeypatch.delenv("SRUNX_CLUSTER", raising=False)
    (fake_xdg / "srunx").mkdir()
    (fake_xdg / "srunx" / "config.toml").write_text(
        'default_cluster = "local"\n\n[clusters.local]\ntransport = "local"\n'
    )
    _cfg.clear_settings_cache()
    _cfg.set_active_config(None)
    yield
    _cfg.clear_settings_cache()
    _cfg.set_active_config(None)


@pytest.fixture(autouse=True)
def _stable_terminal_output(monkeypatch):
    """Stabilise Typer/Rich CLI output so substring assertions in
    help-text tests are deterministic regardless of host environment.

    Two coordinated env vars:

    - ``COLUMNS=200`` — wide enough that Rich does not wrap any
      single-line option description across multiple ``│``-separated
      table rows. Without this, CI runners (default ~75 cols) split
      ``"Start execution from this job"`` across lines and break a
      contiguous substring match.
    - ``NO_COLOR=1`` — disables Rich's syntax highlighting on option
      flags. Without this, Rich emits ``\\x1b[1;36m-\\x1b[0m\\x1b[1;36m-from\\x1b[0m``
      for ``--from``, splitting the token across reset+cyan ANSI
      sequences so even ``"--from" in result.stdout`` fails. The
      ``NO_COLOR`` convention (https://no-color.org) is honoured by
      Rich and Click.
    """
    monkeypatch.setenv("COLUMNS", "200")
    monkeypatch.setenv("NO_COLOR", "1")


@pytest.fixture
def temp_dir():
    """Create a temporary directory for tests."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        yield Path(tmp_dir)


@pytest.fixture
def tmp_srunx_db(tmp_path, monkeypatch):
    """Yield an isolated, file-backed srunx SQLite DB.

    Monkeypatches ``XDG_STATE_HOME`` so ``get_db_path()`` resolves under
    the per-test tmp dir, bootstraps the schema via ``init_db``, and
    yields an opened connection. **File-backed (NOT ``:memory:``)** so
    that multi-connection + WAL semantics work correctly for the outbox
    concurrency tests.
    """
    from srunx.observability.storage.connection import init_db, open_connection

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    db_path = init_db()
    conn = open_connection(db_path)
    try:
        yield conn, db_path
    finally:
        conn.close()


@pytest.fixture
def sample_job():
    """Create a sample job for testing."""
    return Job(
        name="test_job",
        command=["python", "test.py"],
        resources=JobResource(
            nodes=1,
            gpus_per_node=0,
            ntasks_per_node=1,
            cpus_per_task=1,
        ),
        environment=JobEnvironment(conda="test_env"),
        log_dir="logs",
        work_dir="/tmp",
    )


@pytest.fixture
def sample_job_resource():
    """Create a sample job resource for testing."""
    return JobResource(
        nodes=2,
        gpus_per_node=1,
        ntasks_per_node=4,
        cpus_per_task=2,
        memory_per_node="32GB",
        time_limit="2:00:00",
    )


@pytest.fixture
def sample_job_environment():
    """Create a sample job environment for testing."""
    return JobEnvironment(
        conda="ml_env",
        env_vars={"CUDA_VISIBLE_DEVICES": "0,1", "OMP_NUM_THREADS": "4"},
    )


@pytest.fixture
def mock_subprocess_run(monkeypatch):
    """Mock subprocess.run for testing."""
    import subprocess
    from unittest.mock import Mock

    mock_result = Mock()
    mock_result.stdout = "12345"
    mock_result.returncode = 0

    def mock_run(*args, **kwargs):
        return mock_result

    monkeypatch.setattr(subprocess, "run", mock_run)
    return mock_result


def _fake_ssh_g(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    """``ssh -G`` output for *cmd* against an empty config (no Host blocks)."""
    import getpass

    host = cmd[-1]
    user = cmd[cmd.index("-l") + 1] if "-l" in cmd else getpass.getuser()
    port = cmd[cmd.index("-p") + 1] if "-p" in cmd else "22"
    out = f"host {host}\nuser {user}\nhostname {host}\nport {port}\n"
    return subprocess.CompletedProcess(cmd, 0, out, "")


@pytest.fixture(autouse=True)
def reset_config():
    """Reset global configuration and ensure clean test environment."""
    import srunx.domain

    if hasattr(srunx.domain, "_cached_config"):
        srunx.domain._cached_config = None

    # Clear environment variables that might affect jobs
    env_vars = ["SLURM_LOG_DIR"]

    original_values = {}
    for var in env_vars:
        original_values[var] = os.environ.get(var)
        if var in os.environ:
            del os.environ[var]

    # Mock subprocess to prevent actual system calls during tests
    with patch("subprocess.run") as mock_run:

        def mock_subprocess(*args, **kwargs):
            # Mock sacct to return PENDING status
            if args and len(args[0]) > 0 and "sacct" in str(args[0]):
                from unittest.mock import Mock

                result = Mock()
                result.stdout = "12345|PENDING\n"
                result.returncode = 0
                return result
            elif args and list(args[0][:2]) == ["ssh", "-G"]:
                # ``resolve_ssh_host``: answer as an empty ~/.ssh/config
                # would, so no test depends on the developer's real config.
                return _fake_ssh_g(list(args[0]))
            elif args and args[0][:1] == ["git"] and "--is-inside-work-tree" in args[0]:
                # ``srunx.sync.gitignore`` probes every mount: answer "not a
                # repository" so mounts in tmp dirs sync unfiltered. Tests of
                # the filter restore the real ``subprocess.run``.
                return subprocess.CompletedProcess(
                    args[0], 128, b"", b"fatal: not a git repository"
                )
            else:
                # For other subprocess calls, simulate command not found
                from subprocess import CalledProcessError

                raise CalledProcessError(1, args[0] if args else "unknown")

        mock_run.side_effect = mock_subprocess

        # Mock BaseJob.refresh to prevent real sacct calls and keep
        # _status unchanged (the mocked subprocess.run above would reset
        # every job to PENDING, breaking tests that set custom statuses).
        # Returns self to match the real refresh() signature.
        with patch.object(
            srunx.domain.BaseJob, "refresh", side_effect=lambda self=None: self
        ):
            yield

    # Restore original environment values
    for var, value in original_values.items():
        if value is not None:
            os.environ[var] = value
        elif var in os.environ:
            del os.environ[var]

    if hasattr(srunx.domain, "_cached_config"):
        srunx.domain._cached_config = None


@pytest.fixture
def add_clusters():
    """Return ``add(*names, **kw)`` that registers SSH clusters in the user config.

    Each name becomes ``[clusters.<name>] transport = "ssh"`` with ``host``
    set to the name (an ``~/.ssh/config`` alias). Pass ``default="name"`` to
    change ``default_cluster``.
    """
    import srunx.common.config as _cfg
    from srunx.common import paths

    def add(*names: str, default: str | None = None) -> None:
        path = paths.user_config_path()
        text = path.read_text()
        if default is not None:
            text = text.replace(
                'default_cluster = "local"', f'default_cluster = "{default}"'
            )
        for name in names:
            text += f'\n[clusters.{name}]\ntransport = "ssh"\nhost = "{name}"\n'
        path.write_text(text)
        _cfg.clear_settings_cache()

    return add


def append_user_config(text: str) -> None:
    """Append TOML *text* to the test's user config and drop cached settings."""
    import srunx.common.config as _cfg
    from srunx.common import paths

    path = paths.user_config_path()
    path.write_text(path.read_text() + "\n" + text + "\n")
    _cfg.clear_settings_cache()


_SBATCH_TOKEN_RE = re.compile(r"__SRUNX_SBATCH_BEGIN_([0-9a-f]{32})__")


def remote_sbatch_output(
    cmd: str,
    out: str = "",
    err: str = "",
    rc: int = 0,
    *,
    noise_out: str = "",
    noise_err: str = "",
) -> tuple[str, str, int]:
    """What the remote shell prints for the bracketed ``sbatch`` in *cmd*.

    The SSH sbatch paths wrap sbatch in per-call marker lines on stdout and
    stderr (``srunx.ssh.core.slurm._SbatchBracket``). *out*, *err* and *rc*
    are sbatch's own output and exit code; *noise_out* / *noise_err* is
    login-shell output before it. The return value is what
    ``execute_slurm_command`` returns: ``(stdout, stderr, exit status)``.
    """
    token = _SBATCH_TOKEN_RE.search(cmd)
    assert token, f"sbatch is not bracketed: {cmd}"
    begin = f"__SRUNX_SBATCH_BEGIN_{token.group(1)}__"
    end = f"__SRUNX_SBATCH_END_{token.group(1)}__"
    return (
        f"{noise_out}\n{begin}\n{out}\n{end} {rc}\n",
        f"{noise_err}\n{begin}\n{err}\n{end}\n",
        0,
    )


# ── real git (srunx.sync.gitignore, #266) ─────────────────────────────

# ``reset_config`` above replaces ``subprocess.run`` for every test; the
# fixtures below run real git and rsync, so grab the real one at import time.
REAL_RUN = subprocess.run


@pytest.fixture
def real_subprocess(monkeypatch) -> None:
    monkeypatch.setattr(subprocess, "run", REAL_RUN)


@pytest.fixture
def git_config(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch, real_subprocess
) -> Path:
    """Isolate git from the developer's config and stop background maintenance.

    The developer's own ``core.excludesFile`` would otherwise change what git
    reports as ignored. Maintenance is off for the reason given in
    ``tests/integration/conftest.py`` (#262). Returns the global config file so
    a test can add settings (``core.excludesFile``) to it.
    """
    config = tmp_path_factory.mktemp("gitconfig") / "config"
    config.write_text("[maintenance]\n\tauto = false\n[receive]\n\tautogc = false\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)
    return config


@pytest.fixture
def make_repo(git_config: Path) -> Callable[..., Path]:
    """Create a git work tree with files, a ``.gitignore`` and tracked paths.

    No commit is made: ``git add`` is enough for a file to count as tracked,
    and skipping commits keeps git from starting any maintenance.
    """

    def _make(
        root: Path,
        files: list[str],
        gitignore: str = "",
        tracked: list[str] | None = None,
    ) -> Path:
        root.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        if gitignore:
            (root / ".gitignore").write_text(gitignore)
        for name in files:
            path = root / name
            if name.endswith("/"):
                path.mkdir(parents=True, exist_ok=True)
                continue
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"content of {name}\n")
        if tracked:
            subprocess.run(
                ["git", "-C", str(root), "add", "-f", "--", *tracked], check=True
            )
        return root

    return _make
