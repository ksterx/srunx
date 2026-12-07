"""Run the generated snapshot scripts for real, with a local ``sh -s`` as the "remote".

The remote is a temp directory, the bare repo is local, and git is wrapped by a
logging shim so tests can count ``worktree add`` calls. The shim costs a shell
spawn per git call, so only the tests that need it switch it on (``enable_shim``).
A missing ``git`` fails the fixture with an assertion.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import stat
import subprocess
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pytest

from srunx.snapshot import remote
from srunx.snapshot.errors import (
    SnapshotLockTimeoutError,
    SnapshotNotFoundError,
    SnapshotRemoteError,
    SnapshotValidationError,
)
from srunx.snapshot.lease import Lease
from srunx.snapshot.remote import (
    LockOwner,
    RemoteSnapshotStore,
    build_commit_script,
    build_probe_script,
    root_expr,
)
from tests.integration._local_shell import REAL_RUN, LocalShell

_REAL_RUN = REAL_RUN
_REAL_POPEN = subprocess.Popen

TOKEN = "a1" * 16


OWNER = LockOwner(client_host="testhost", client_pid=4242, token=TOKEN)


@dataclass(frozen=True)
class PushedTemplate:
    """A remote root holding the pushed commit, plus the probe that reported it."""

    root: Path
    probe: remote.ProbeResult
    committed_root: Path
    committed: remote.CommitResult
    committed_old_root: str

    @staticmethod
    def probe_for_root(
        probe: remote.ProbeResult, root: Path, git: str
    ) -> remote.ProbeResult:
        """``probe`` as a probe of the copy at ``root`` would report it.

        The path layout comes from a real probe (the scripts are exercised by
        their own tests), so only the root and the git path are swapped.
        """
        new = str(root.resolve())
        return remote.ProbeResult(
            root=new,
            repo_dir=new + probe.repo_dir.removeprefix(probe.root),
            git=git,
            git_version=probe.git_version,
            has_commit=True,
        )

    def probe_for(self, root: Path, git: str) -> remote.ProbeResult:
        return self.probe_for_root(self.probe, root, git)


@dataclass
class Env:
    tmp: Path
    shell: LocalShell
    repo: Path
    sha: str
    shim_dir: Path
    shim_log: Path
    root: Path
    template: PushedTemplate
    git: str

    def enable_shim(self) -> None:
        """Put the logging git shim on the remote's PATH (``worktree_adds`` etc.)."""
        self.shell = LocalShell(f"{self.shim_dir}{os.pathsep}{os.environ['PATH']}")
        self.git = str(self.shim_dir / "git")

    def store(
        self,
        *,
        lock_wait: int = 10,
        mounts: list[str] | None = None,
        root: Path | None = None,
    ) -> RemoteSnapshotStore:
        return RemoteSnapshotStore(
            self.shell,
            snapshot_root=str(root or self.root),
            mounts=mounts or [],
            lock_wait=lock_wait,
        )

    def probe_script(
        self,
        *,
        root: Path | None = None,
        mounts: list[str] | None = None,
        lock_wait: int = 10,
    ) -> str:
        return build_probe_script(
            root_expr=root_expr(str(root or self.root)),
            repo_id="proj-0123456789ab",
            sha=self.sha,
            mounts=mounts or [],
            lock_wait=lock_wait,
            **OWNER,
        )

    def worktree_adds(self) -> int:
        if not self.shim_log.exists():
            return 0
        return sum(
            1
            for ln in self.shim_log.read_text().splitlines()
            if " worktree add " in f" {ln} "
        )

    def prepare(
        self, store: RemoteSnapshotStore | None = None
    ) -> tuple[RemoteSnapshotStore, remote.ProbeResult]:
        # A fresh remote root starts from a copy of a store that already holds
        # the pushed commit (built once per module), so only the tests that
        # create the root themselves pay for ``git init`` and ``git push``.
        if not self.root.exists():
            return store or self.store(), self.seed()
        store = store or self.store()
        probe = store.probe(repo_id="proj-0123456789ab", sha=self.sha)
        if not probe.has_commit:
            store.push(repo_top=self.repo, probe=probe, sha=self.sha)
        return store, probe

    def seed(self) -> remote.ProbeResult:
        """Create the remote root as a copy of the pushed template."""
        shutil.copytree(self.template.root, self.root, symlinks=True)
        return self.template.probe_for(self.root, self.git)

    def prepare_committed(
        self,
    ) -> tuple[RemoteSnapshotStore, remote.ProbeResult, remote.CommitResult]:
        """``prepare`` plus a first ``commit`` (no lease), from a per-module copy.

        The snapshot was made by a real commit script; the copy only has the
        absolute paths git recorded for the worktree pointed at its new home.
        """
        tpl = self.template
        shutil.copytree(tpl.committed_root, self.root, symlinks=True)
        probe = tpl.probe_for(self.root, self.git)
        old = tpl.committed_old_root
        tree = Path(probe.repo_dir) / "trees" / self.sha
        gitfiles = [
            tree / ".git",
            *(Path(probe.repo_dir) / "repo.git" / "worktrees").glob("*/gitdir"),
        ]
        tree_mode = tree.stat().st_mode
        tree.chmod(tree_mode | stat.S_IWUSR)
        for f in gitfiles:
            mode = f.stat().st_mode
            f.chmod(mode | stat.S_IWUSR)
            f.write_text(f.read_text().replace(old, probe.root))
            f.chmod(mode)
        tree.chmod(tree_mode)
        res = remote.CommitResult(
            path=str(tree),
            status=tpl.committed.status,
            lease_path=None,
        )
        return self.store(), probe, res

    def new_lease(self, probe: remote.ProbeResult) -> Lease:
        return Lease.new_provisional(
            repo_id="proj-0123456789ab",
            sha=self.sha,
            snapshot_path=f"{probe.repo_dir}/trees/{self.sha}",
            profile="prof",
        )


# CI runners have no git identity configured, so commits made by the tests
# must carry one explicitly.
_GIT_IDENTITY = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.com",
}


def _git(cwd: Path, *args: str) -> str:
    return _REAL_RUN(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, **_GIT_IDENTITY},
    ).stdout.strip()


def _make_shim(directory: Path, real_git: str, log: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    shim = directory / "git"
    shim.write_text(
        "#!/bin/sh\n"
        f'echo "$*" >> {log}\n'
        'case " $* " in\n'
        "  *' worktree add '*)\n"
        f"    if [ -e {directory}/slow ]; then touch {directory}/started; n=0; while [ ! -e {directory}/release ] && [ $n -lt 200 ]; do sleep 0.05; n=$((n+1)); done; exit 1; fi\n"
        "    ;;\n"
        "esac\n"
        f'exec {real_git} "$@"\n'
    )
    shim.chmod(0o755)


@pytest.fixture(scope="module")
def source_repo(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, str]:
    """One local repo shared by every test (building it costs several git runs)."""
    assert shutil.which("git"), "git must be installed to run the snapshot script tests"
    repo = tmp_path_factory.mktemp("local")
    git_env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.com",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.com",
    }

    def run(*args: str) -> str:
        return _REAL_RUN(
            ["git", *args],
            cwd=repo,
            check=True,
            capture_output=True,
            text=True,
            env=git_env,
        ).stdout.strip()

    run("init", "-q", "-b", "main")
    (repo / "README").write_text("hello\n")
    (repo / "run.sh").write_text("#!/bin/sh\necho run\n")
    run("add", "-A")
    run("commit", "-q", "-m", "c")
    return repo, run("rev-parse", "HEAD")


@pytest.fixture(scope="module")
def pushed_root(
    tmp_path_factory: pytest.TempPathFactory, source_repo: tuple[Path, str]
) -> PushedTemplate:
    """A remote root whose bare repo already holds the pushed commit.

    Built with the real probe and a real ``git push``; ``prepare`` copies it so
    each test starts from the state a first submission leaves behind.
    """
    repo, sha = source_repo
    base = tmp_path_factory.mktemp("template")
    real_git = shutil.which("git")
    assert real_git, "git must be installed to run the snapshot script tests"
    shell = LocalShell(os.environ["PATH"])
    root = base / "remote-root"
    store = RemoteSnapshotStore(shell, snapshot_root=str(root), mounts=[], lock_wait=10)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(subprocess, "run", _REAL_RUN)
        probe = store.probe(repo_id="proj-0123456789ab", sha=sha)
        store.push(repo_top=repo, probe=probe, sha=sha)
        # A second copy with the snapshot created by the real commit script.
        committed_root = base / "committed-root"
        shutil.copytree(root, committed_root, symlinks=True)
        cstore = RemoteSnapshotStore(
            shell, snapshot_root=str(committed_root), mounts=[], lock_wait=10
        )
        cprobe = PushedTemplate.probe_for_root(probe, committed_root, probe.git)
        committed = cstore.commit(probe=cprobe, sha=sha, lease=None)
    return PushedTemplate(root, probe, committed_root, committed, cprobe.root)


@pytest.fixture
def env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_repo: tuple[Path, str],
    pushed_root: PushedTemplate,
) -> Iterator[Env]:
    monkeypatch.setattr(subprocess, "run", _REAL_RUN)
    real_git = shutil.which("git")
    assert real_git, "git must be installed to run the snapshot script tests"
    repo, sha = source_repo

    shim_dir = tmp_path / "shim"
    shim_log = tmp_path / "shim.log"
    _make_shim(shim_dir, real_git, shim_log)
    shell = LocalShell(os.environ["PATH"])

    root = tmp_path / "remote-root"
    yield Env(
        tmp_path, shell, repo, sha, shim_dir, shim_log, root, pushed_root, real_git
    )

    # Snapshots are read-only; restore write permission so pytest can clean up.
    for dirpath, dirnames, filenames in os.walk(tmp_path):
        for name in [*dirnames, *filenames]:
            p = Path(dirpath) / name
            if not p.is_symlink():
                p.chmod(p.stat().st_mode | stat.S_IWUSR)
        Path(dirpath).chmod(Path(dirpath).stat().st_mode | stat.S_IWUSR)


def _u_w(path: Path) -> None:
    subprocess.run(["chmod", "-R", "u+w", str(path)], check=True)


# --------------------------------------------------------------- create / reuse


def test_create_snapshot_is_readonly_with_marker_and_lease(env: Env) -> None:
    env.enable_shim()
    store, probe = env.prepare()
    lease = env.new_lease(probe)
    res = store.commit(probe=probe, sha=env.sha, lease=lease)

    tree = Path(res.path)
    assert res.status == "created"
    assert tree == Path(probe.repo_dir) / "trees" / env.sha
    assert (tree / "README").read_text() == "hello\n"
    assert not os.access(tree / "README", os.W_OK)
    assert not os.access(tree, os.W_OK)
    assert (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").is_file()

    lease_file = Path(res.lease_path or "")
    assert lease_file == Path(probe.repo_dir) / "leases" / f"{lease.lease_id}.json"
    assert stat.S_IMODE(lease_file.stat().st_mode) == 0o600
    data = json.loads(lease_file.read_text())
    assert data["state"] == "provisional" and data["schema"] == 1
    assert Lease.from_json(lease_file.read_text()) == lease
    assert stat.S_IMODE((Path(probe.repo_dir) / "leases").stat().st_mode) == 0o700
    assert not (Path(probe.repo_dir) / ".lock").exists()


def test_reuse_does_not_add_a_second_worktree(env: Env) -> None:
    env.enable_shim()
    store = env.store()
    first_probe = store.probe(repo_id="proj-0123456789ab", sha=env.sha)
    assert not first_probe.has_commit
    # A real probe resolves the git found on the remote PATH (the shim here),
    # which later scripts and --receive-pack must use.
    assert first_probe.git == str(env.shim_dir / "git")
    store, probe = env.prepare(store)
    ref = _git(
        Path(probe.repo_dir) / "repo.git",
        "rev-parse",
        f"refs/srunx/snapshots/{env.sha}",
    )
    assert ref == env.sha
    first = store.commit(probe=probe, sha=env.sha, lease=None)
    assert first.status == "created" and first.lease_path is None
    second = store.commit(probe=probe, sha=env.sha, lease=None)
    assert second.status == "reused"
    assert env.worktree_adds() == 1
    # A second probe reports HAVE=1, so the caller needs no push.
    assert store.probe(repo_id="proj-0123456789ab", sha=env.sha).has_commit


def test_directory_without_marker_is_recovered(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    tree = Path(res.path)
    marker = Path(probe.repo_dir) / "trees" / f"{env.sha}.complete"
    _u_w(tree)
    marker.unlink()
    # Simulate a half-written, unregistered directory left by a crash.
    shutil.rmtree(tree)
    tree.mkdir()
    (tree / "junk").write_text("partial")
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert not (tree / "junk").exists()
    assert (tree / "README").is_file() and marker.is_file()
    assert not os.access(tree, os.W_OK)


def test_registration_without_directory_is_recovered(env: Env) -> None:
    env.enable_shim()
    store, probe, res = env.prepare_committed()
    tree = Path(res.path)
    _u_w(tree)
    shutil.rmtree(tree)
    (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").unlink()
    listing = _git(Path(probe.repo_dir) / "repo.git", "worktree", "list", "--porcelain")
    assert str(tree) in listing  # still registered
    adds_before = env.worktree_adds()
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert (tree / "README").is_file()
    assert env.worktree_adds() - adds_before == 1


def test_marker_without_tree_is_recovered(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    tree = Path(res.path)
    _u_w(tree)
    shutil.rmtree(tree)
    assert (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").exists()
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered" and (tree / "run.sh").is_file()


def test_unwritable_tree_without_marker_is_recovered(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").unlink()
    assert not os.access(res.path, os.W_OK)  # read-only, registered, no marker
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert not os.access(res.path, os.W_OK)


def test_missing_commit_exits_26(env: Env) -> None:
    store = env.store()
    probe = store.probe(repo_id="proj-0123456789ab", sha=env.sha)
    assert not probe.has_commit  # never pushed
    with pytest.raises(SnapshotRemoteError, match="exit 26"):
        store.commit(probe=probe, sha=env.sha, lease=None)
    assert not (Path(probe.repo_dir) / ".lock").exists()


# ---------------------------------------------------------------------- leases


def _commit_script(env: Env, probe: remote.ProbeResult, lease: Lease | None) -> str:
    return build_commit_script(
        repo_dir=probe.repo_dir,
        git=probe.git,
        sha=env.sha,
        lease_json=lease.to_json() if lease else None,
        lease_id=lease.lease_id if lease else None,
        lock_wait=5,
        **OWNER,
    )


def test_lease_target_symlink_exits_31(env: Env) -> None:
    store, probe = env.prepare()
    lease = env.new_lease(probe)
    victim = env.tmp / "victim"
    victim.write_text("keep")
    (Path(probe.repo_dir) / "leases" / f"{lease.lease_id}.json").symlink_to(victim)
    proc = env.shell.run_script(_commit_script(env, probe, lease))
    assert proc.returncode == 31, proc.stderr
    assert victim.read_text() == "keep"
    assert not (Path(probe.repo_dir) / ".lock").exists()


def test_leases_dir_symlink_exits_31(env: Env) -> None:
    store, probe = env.prepare()
    leases = Path(probe.repo_dir) / "leases"
    elsewhere = env.tmp / "elsewhere"
    elsewhere.mkdir()
    leases.rmdir()
    leases.symlink_to(elsewhere)
    proc = env.shell.run_script(_commit_script(env, probe, env.new_lease(probe)))
    assert proc.returncode in (31, 32), proc.stderr
    assert list(elsewhere.iterdir()) == []


def test_bind_marker_present_then_removed_then_delete_lease(env: Env) -> None:
    store, probe = env.prepare()
    lease = env.new_lease(probe)
    res = store.commit(probe=probe, sha=env.sha, lease=lease)
    path = Path(store.lease_path(probe.repo_dir, lease.lease_id))

    # marker present: bound, mode 0600, no temp files left behind
    assert store.bind(repo_dir=probe.repo_dir, lease=lease.bound(77)) is True
    data = json.loads(path.read_text())
    assert data["state"] == "bound" and data["job_id"] == 77
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert not [p for p in path.parent.iterdir() if p.name.startswith(".tmp")]

    # marker removed: reported missing, the lease still records the job
    (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").unlink()
    assert store.bind(repo_dir=probe.repo_dir, lease=lease.bound(78)) is False
    data = json.loads(path.read_text())
    assert data["state"] == "bound" and data["job_id"] == 78

    # marker back but the tree swapped for a symlink between commit and bind:
    # not a snapshot any more, so it is reported missing (loud warning path)
    marker = Path(probe.repo_dir) / "trees" / f"{env.sha}.complete"
    marker.touch()
    assert store.bind(repo_dir=probe.repo_dir, lease=lease.bound(79)) is True
    tree = Path(res.path)
    moved = env.tmp / "moved-tree"
    _u_w(tree)
    tree.rename(moved)
    tree.symlink_to(moved, target_is_directory=True)
    assert store.bind(repo_dir=probe.repo_dir, lease=lease.bound(80)) is False
    data = json.loads(path.read_text())
    assert data["job_id"] == 80
    tree.unlink()
    moved.rename(tree)

    # delete is idempotent and leaves the snapshot alone
    store.delete_lease(repo_dir=probe.repo_dir, lease_id=lease.lease_id)
    assert not Path(res.lease_path or "").exists()
    store.delete_lease(repo_dir=probe.repo_dir, lease_id=lease.lease_id)
    assert (Path(probe.repo_dir) / "trees" / env.sha).is_dir()


# ----------------------------------------------------------------------- locks


def _foreign_lock(probe: remote.ProbeResult) -> Path:
    lock = Path(probe.repo_dir) / ".lock"
    lock.mkdir()
    (lock / "owner").write_text(
        "host=other\npid=999\nts=1700000000\ntime=then\ntoken=" + "f" * 32 + "\n"
    )
    return lock


def test_waiter_blocks_until_holder_releases_then_proceeds(env: Env) -> None:
    store, probe = env.prepare(env.store(lock_wait=15))
    lock = _foreign_lock(probe)

    def release() -> None:
        time.sleep(0.3)
        (lock / "owner").unlink()
        lock.rmdir()

    t = threading.Thread(target=release)
    started = time.monotonic()
    t.start()
    res = store.commit(probe=probe, sha=env.sha, lease=None)
    elapsed = time.monotonic() - started
    t.join()
    assert res.status == "created"
    assert elapsed >= 0.2
    assert not lock.exists()


def test_waiter_times_out_and_never_breaks_the_lock(env: Env) -> None:
    store, probe = env.prepare(env.store(lock_wait=1))
    lock = _foreign_lock(probe)
    started = time.monotonic()
    with pytest.raises(SnapshotLockTimeoutError) as ei:
        store.commit(probe=probe, sha=env.sha, lease=None)
    assert time.monotonic() - started < 10
    msg = str(ei.value)
    assert str(lock) in msg
    assert "host=other" in msg and "pid=999" in msg and "ts=1700000000" in msg
    assert "token=" + "f" * 32 in msg
    assert f"rm -rf {lock}" in msg
    assert (lock / "owner").is_file()  # foreign lock untouched
    assert not (Path(probe.repo_dir) / "trees" / env.sha).exists()


def test_sigterm_to_lock_holder_leaves_no_lock(env: Env) -> None:
    env.enable_shim()
    store, probe = env.prepare()
    (env.shim_dir / "slow").touch()  # shim makes `worktree add` linger, lock held
    script = _commit_script(env, probe, None)
    lock = Path(probe.repo_dir) / ".lock"
    proc = _REAL_POPEN(
        ["/bin/sh", "-s"],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
        env=env.shell.env,
    )
    assert proc.stdin is not None
    proc.stdin.write(script)
    proc.stdin.close()
    try:
        deadline = time.monotonic() + 10
        while not (env.shim_dir / "started").exists():
            assert time.monotonic() < deadline, "script never reached worktree add"
            time.sleep(0.05)
        assert lock.is_dir()
        os.kill(proc.pid, signal.SIGTERM)
        # sh runs the TERM trap once its foreground child (the lingering shim)
        # returns, so let the shim go now that the signal is pending.
        (env.shim_dir / "release").touch()
        proc.wait(timeout=15)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    assert proc.returncode == 143
    assert not lock.exists()


def test_closed_stdout_pipe_leaves_no_lock(env: Env) -> None:
    """sshd without a pty sends no SIGHUP; the script dies of SIGPIPE on its write."""
    store, probe = env.prepare()
    script = _commit_script(env, probe, None)
    lock = Path(probe.repo_dir) / ".lock"
    read_fd, write_fd = os.pipe()
    os.close(read_fd)  # the reader is already gone when the script writes
    # dash (the usual remote /bin/sh) skips the EXIT trap on SIGPIPE; bash does not.
    sh = shutil.which("dash") or "/bin/sh"
    try:
        proc = _REAL_POPEN(
            [sh, "-s"],
            stdin=subprocess.PIPE,
            stdout=write_fd,
            stderr=subprocess.DEVNULL,
            text=True,
            env=env.shell.env,
        )
    finally:
        os.close(write_fd)
    proc.communicate(script, timeout=30)
    assert proc.returncode != 0
    assert not lock.exists()


# --------------------------------------------------------- root vs mount checks


def _assert_exit(env: Env, script: str, code: int) -> subprocess.CompletedProcess[str]:
    proc = env.shell.run_script(script)
    assert proc.returncode == code, (proc.returncode, proc.stderr)
    return proc


def test_root_inside_mount_literally_exits_23(env: Env) -> None:
    mount = env.tmp / "mount"
    mount.mkdir()
    root = mount / "snaps"
    _assert_exit(env, env.probe_script(root=root, mounts=[str(mount)]), 23)
    assert not root.exists()


def test_root_inside_mount_via_symlink_exits_23(env: Env) -> None:
    mount = env.tmp / "mount"
    mount.mkdir()
    link = env.tmp / "alias"
    link.symlink_to(mount, target_is_directory=True)
    root = link / "snaps"
    _assert_exit(env, env.probe_script(root=root, mounts=[str(mount)]), 23)
    assert not (mount / "snaps").exists()


def test_mount_reached_via_symlink_while_root_is_literal_exits_23(env: Env) -> None:
    real = env.tmp / "real"
    real.mkdir()
    link = env.tmp / "alias"
    link.symlink_to(real, target_is_directory=True)
    _assert_exit(env, env.probe_script(root=real / "snaps", mounts=[str(link)]), 23)
    assert not (real / "snaps").exists()


def test_mount_inside_root_exits_23(env: Env) -> None:
    root = env.tmp / "snaproot"
    mount = root / "work"
    _assert_exit(env, env.probe_script(root=root, mounts=[str(mount)]), 23)
    assert not root.exists()


def test_unresolvable_mount_exits_23(env: Env) -> None:
    afile = env.tmp / "afile"
    afile.write_text("x")
    dangling = env.tmp / "dangling"
    dangling.symlink_to(env.tmp / "nowhere")
    bads = (str(afile / "sub"), str(dangling), str(env.tmp / "a" / ".." / "b"))
    # Independent runs against the same (never created) root: run them together.
    with ThreadPoolExecutor(len(bads)) as pool:
        procs = list(
            pool.map(
                lambda bad: env.shell.run_script(env.probe_script(mounts=[bad])), bads
            )
        )
    for proc in procs:
        assert proc.returncode == 23, (proc.returncode, proc.stderr)
        assert "cannot be resolved" in proc.stderr
    assert not env.root.exists()


def test_unrelated_mount_is_accepted_and_sibling_prefix_is_not_overlap(
    env: Env,
) -> None:
    mount = env.tmp / "remote-root2"  # shares a name prefix with the root
    mount.mkdir()
    _assert_exit(env, env.probe_script(mounts=[str(mount)]), 0)
    assert env.root.is_dir()


def test_unusable_root_exits_22(env: Env) -> None:
    afile = env.tmp / "afile"
    afile.write_text("x")
    _assert_exit(env, env.probe_script(root=afile / "snaps"), 22)


def test_root_through_symlink_with_odd_target_name_exits_22(env: Env) -> None:
    odd = env.tmp / "odd dir"
    odd.mkdir()
    link = env.tmp / "to-odd"
    link.symlink_to(odd, target_is_directory=True)
    proc = _assert_exit(env, env.probe_script(root=link / "snaps"), 22)
    assert "characters outside" in proc.stderr


# ------------------------------------------------------------------ git gating


def test_old_git_exits_21_and_creates_nothing(env: Env) -> None:
    old = env.tmp / "oldgit"
    old.mkdir()
    fake = old / "git"
    fake.write_text('#!/bin/sh\necho "git version 2.16.0"\n')
    fake.chmod(0o755)
    shell = LocalShell(f"{old}{os.pathsep}{os.environ['PATH']}")
    proc = shell.run_script(env.probe_script())
    assert proc.returncode == 21
    assert "2.17" in proc.stderr
    assert not env.root.exists()


def test_git_217_is_accepted_and_version_is_reported(env: Env) -> None:
    ok = env.tmp / "okgit"
    ok.mkdir()
    real = shutil.which("git")
    fake = ok / "git"
    fake.write_text(
        '#!/bin/sh\nif [ "$1" = --version ]; then echo "git version 2.17.0 (x)"; exit 0; fi\n'
        f'exec {real} "$@"\n'
    )
    fake.chmod(0o755)
    shell = LocalShell(f"{ok}{os.pathsep}{os.environ['PATH']}")
    proc = shell.run_script(env.probe_script())
    assert proc.returncode == 0, proc.stderr
    assert "GITVER=2.17.0" in proc.stdout


def test_no_git_exits_20_and_creates_nothing(env: Env) -> None:
    empty = env.tmp / "emptybin"
    empty.mkdir()
    shell = LocalShell(str(empty))
    proc = shell.run_script(env.probe_script())
    assert proc.returncode == 20
    assert "git" in proc.stderr
    assert not env.root.exists()


# ------------------------------------------------- private store directories


def test_new_store_dirs_are_mode_700(env: Env) -> None:
    probe = env.store().probe(repo_id="proj-0123456789ab", sha=env.sha)
    repo = Path(probe.repo_dir)
    for d in (env.root, repo, repo / "trees", repo / "leases"):
        assert stat.S_IMODE(d.stat().st_mode) == 0o700, d


def test_group_writable_repo_dir_rejected_by_locked_scripts(env: Env) -> None:
    probe = env.seed()
    repo = Path(probe.repo_dir)
    repo.chmod(0o770)
    lease = env.new_lease(probe)
    proc = env.shell.run_script(_commit_script(env, probe, lease))
    assert proc.returncode == 32 and str(repo) in proc.stderr, proc.stderr
    assert "chmod go-w" in proc.stderr
    assert not (repo / ".lock").exists()
    assert not (repo / "trees" / env.sha).exists()
    # ``ls`` sorts by name, so the message must still name the directory that
    # is actually bad: only trees/ writable -> trees/, not leases/.
    repo.chmod(0o700)
    (repo / "trees").chmod(0o770)
    proc = env.shell.run_script(_commit_script(env, probe, lease))
    assert proc.returncode == 32, proc.stderr
    assert f"{repo}/trees is group" in proc.stderr, proc.stderr
    assert "leases" not in proc.stderr


def test_group_writable_repo_dir_rejected_by_probe(env: Env) -> None:
    probe = env.seed()
    repo = Path(probe.repo_dir)
    repo.chmod(0o770)
    proc = env.shell.run_script(env.probe_script())
    assert proc.returncode == 32, proc.stderr
    assert str(repo) in proc.stderr


def test_other_writable_root_rejected_by_probe(env: Env) -> None:
    env.seed()
    env.root.chmod(0o757)
    proc = env.shell.run_script(env.probe_script())
    assert proc.returncode == 32 and str(env.root) in proc.stderr, proc.stderr


def test_symlinked_trees_dir_rejected(env: Env) -> None:
    probe = env.seed()
    trees = Path(probe.repo_dir) / "trees"
    elsewhere = env.tmp / "elsewhere"
    elsewhere.mkdir()
    trees.rmdir()
    trees.symlink_to(elsewhere)
    proc = env.shell.run_script(_commit_script(env, probe, None))
    assert proc.returncode == 32 and str(trees) in proc.stderr, proc.stderr
    assert list(elsewhere.iterdir()) == []


def test_symlinked_repo_dir_rejected_by_bind_and_delete(env: Env) -> None:
    probe = env.seed()
    repo = Path(probe.repo_dir)
    moved = env.tmp / "moved"
    repo.rename(moved)
    repo.symlink_to(moved)
    lease = env.new_lease(probe)
    bind = remote.build_bind_script(
        repo_dir=probe.repo_dir,
        sha=env.sha,
        lease_json=lease.to_json(),
        lease_id=lease.lease_id,
        lock_wait=5,
        **OWNER,
    )
    assert env.shell.run_script(bind).returncode == 32
    delete = remote.build_delete_lease_script(
        repo_dir=probe.repo_dir, lease_id=lease.lease_id, lock_wait=5, **OWNER
    )
    assert env.shell.run_script(delete).returncode == 32
    assert not list((moved / "leases").iterdir())


def test_symlinked_root_final_component_rejected(env: Env) -> None:
    real = env.tmp / "real-root"
    real.mkdir()
    env.root.symlink_to(real, target_is_directory=True)
    proc = env.shell.run_script(env.probe_script())
    assert proc.returncode == 32 and str(env.root) in proc.stderr, proc.stderr
    assert list(real.iterdir()) == []


def test_foreign_owner_is_rejected_by_the_uid_comparison() -> None:
    """``/usr`` is root-owned and 0755: only the owner check can reject it."""
    preamble = remote._lock_preamble(
        client_host="h", client_pid=1, token=TOKEN, lock_wait=1
    )
    proc = REAL_RUN(
        ["/bin/sh", "-s"],
        input=preamble + "check_private_dir /usr\necho ok\n",
        capture_output=True,
        text=True,
        check=False,
    )
    if os.getuid() == 0:
        assert proc.returncode == 0, proc.stderr
    else:
        assert proc.returncode == 32, (proc.returncode, proc.stderr)
        assert "owned by uid 0" in proc.stderr and "/usr" in proc.stderr


# ------------------------------------------- tree / marker must not be links


def test_symlinked_tree_dir_is_not_reused(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    tree = Path(res.path)
    elsewhere = env.tmp / "elsewhere-tree"
    _u_w(tree)  # renaming a directory needs write permission on it
    tree.rename(elsewhere)
    tree.symlink_to(elsewhere, target_is_directory=True)
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert not tree.is_symlink() and tree.is_dir()
    assert (elsewhere / "README").is_file()  # the link target was left alone


def test_symlinked_marker_is_not_reused(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    marker = Path(probe.repo_dir) / "trees" / f"{env.sha}.complete"
    other = env.tmp / "other-marker"
    other.write_text("")
    marker.unlink()
    marker.symlink_to(other)
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert marker.is_file() and not marker.is_symlink()
    assert not os.access(res.path, os.W_OK)


def test_tree_at_another_commit_is_not_reused(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    tree = Path(res.path)
    _u_w(tree)
    # Move HEAD of the worktree away from the expected sha.
    (env.repo / "extra").write_text("x")
    _git(env.repo, "add", "-A")
    _git(env.repo, "commit", "-q", "-m", "second")
    new_sha = _git(env.repo, "rev-parse", "HEAD")
    gitdir = _git(tree, "rev-parse", "--git-dir")
    (Path(gitdir) / "HEAD").write_text(new_sha + "\n")
    again = store.commit(probe=probe, sha=env.sha, lease=None)
    assert again.status == "recovered"
    assert _git(tree, "rev-parse", "HEAD") == env.sha


# ------------------------------------------- ancestors of the root (StrictModes)


def _check_dirs(kind: str, *paths: Path) -> subprocess.CompletedProcess[str]:
    """Run the preamble's ``check_dirs`` on an explicit list.

    pytest's own tmp chain is 0700 and user-owned, so it shields everything
    below it; going through ``check_dirs`` keeps those real ancestors out of
    the picture so the ancestor rules can be seen to reject.
    """
    preamble = remote._lock_preamble(
        client_host="h", client_pid=1, token=TOKEN, lock_wait=1
    )
    return REAL_RUN(
        ["/bin/sh", "-s"],
        input=preamble + f"check_dirs {kind} {' '.join(map(str, paths))}\necho ok\n",
        capture_output=True,
        text=True,
        check=False,
    )


def test_group_writable_ancestor_rejected_and_sticky_accepted(env: Env) -> None:
    parent = env.tmp / "shared"
    parent.mkdir()
    parent.chmod(0o775)
    proc = _check_dirs("anc", parent)
    assert proc.returncode == 32, proc.stderr
    assert f"ancestor {parent} " in proc.stderr and "private directory" in proc.stderr
    sticky = env.tmp / "tmpish"
    sticky.mkdir()
    sticky.chmod(0o1777)
    assert _check_dirs("anc", sticky).returncode == 0
    # and the real probe accepts a root below the sticky dir
    proc = env.shell.run_script(env.probe_script(root=sticky / "snaps"))
    assert proc.returncode == 0, proc.stderr


def test_locked_scripts_recheck_the_ancestors() -> None:
    preamble = remote._lock_preamble(
        client_host="h", client_pid=1, token=TOKEN, lock_wait=1
    )
    body = preamble.split("check_store_dirs() {", 1)[1].split("\n}\n", 1)[0]
    assert 'check_ancestors "${REPO%/*}"' in body
    # acquire() runs it both before and after taking the lock
    acquire = preamble.split("acquire() {", 1)[1].split("\n}\n", 1)[0]
    assert acquire.count("check_store_dirs") == 2


def test_private_grandparent_shields_a_group_writable_parent(env: Env) -> None:
    """$HOME 0700 above ~/.local 0770: nobody else can traverse, so it is safe."""
    grand = env.tmp / "home"
    parent = grand / "local"
    parent.mkdir(parents=True)
    parent.chmod(0o770)
    grand.chmod(0o700)
    assert _check_dirs("anc", grand, parent).returncode == 0
    # whatever order ls prints them in, and also when only the parent is listed
    # the shield is what makes the difference
    assert _check_dirs("anc", parent).returncode == 32
    # A grandparent the group can traverse shields nothing.
    grand.chmod(0o750)
    proc = _check_dirs("anc", grand, parent)
    assert proc.returncode == 32, proc.stderr
    assert f"ancestor {parent} " in proc.stderr
    # End to end through the probe: the 0700 grandparent case is accepted.
    grand.chmod(0o700)
    proc = env.shell.run_script(env.probe_script(root=parent / "snaps"))
    assert proc.returncode == 0, proc.stderr


_SHIELD_CASES = [
    ("drwx------", True),
    ("drwx------.", True),
    ("drwx------@", True),
    ("drwx--S---", True),
    ("drwx-----T", True),
    ("drwx------+", False),
    ("drwx--x---", False),
    ("drwx--s---", False),
    ("drwx-----x", False),
    ("drwxr-x---", False),
]


@pytest.fixture(scope="module")
def shield_answers() -> dict[str, str]:
    """``mode_shields`` answered by one real ``sh -s`` run for every case."""
    preamble = remote._lock_preamble(
        client_host="h", client_pid=1, token=TOKEN, lock_wait=1
    )
    body = "".join(
        f"mode_shields '{mode}' && echo yes || echo no\n" for mode, _ in _SHIELD_CASES
    )
    proc = REAL_RUN(
        ["/bin/sh", "-s"],
        input=preamble + body,
        capture_output=True,
        text=True,
        check=False,
    )
    answers = proc.stdout.split()
    assert len(answers) == len(_SHIELD_CASES), proc.stderr
    return {mode: ans for (mode, _), ans in zip(_SHIELD_CASES, answers, strict=True)}


@pytest.mark.parametrize(("mode", "shields"), _SHIELD_CASES)
def test_mode_shields_predicate(
    mode: str, shields: bool, shield_answers: dict[str, str]
) -> None:
    assert shield_answers[mode] == ("yes" if shields else "no")


# ------------------------------------------------- snapshot lease (#253)

_REPO_ID = "proj-0123456789ab"


def _external_lease(path: str, sha: str, job_id: int = 123) -> Lease:
    return Lease.new_external(
        repo_id=_REPO_ID,
        sha=sha,
        snapshot_path=path,
        profile="prof",
        job_id=job_id,
        cluster="clusterA",
    )


def _leases_dir(probe: remote.ProbeResult) -> Path:
    return Path(probe.repo_dir) / "leases"


def test_lease_by_revision_writes_bound_leases_and_refreshes_the_marker(
    env: Env,
) -> None:
    store, probe, res = env.prepare_committed()
    marker = Path(probe.repo_dir) / "trees" / f"{env.sha}.complete"
    os.utime(marker, (1_000_000, 1_000_000))

    found = store.locate(remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha))
    assert found.path == res.path and found.repo_dir == probe.repo_dir
    a = _external_lease(found.path, env.sha, 123)
    b = _external_lease(found.path, env.sha, 456)
    paths = store.write_leases(located=found, sha=env.sha, leases=[a, b])

    assert [Path(p).name for p in paths] == [f"{a.lease_id}.json", f"{b.lease_id}.json"]
    for lease, p in zip((a, b), paths, strict=True):
        f = Path(p)
        assert stat.S_IMODE(f.stat().st_mode) == 0o600
        assert Lease.from_json(f.read_text()) == lease
        assert json.loads(f.read_text())["source"] == "lease"
    assert marker.stat().st_mtime > time.time() - 600
    assert not (Path(probe.repo_dir) / ".lock").exists()


def test_lease_by_path_accepts_the_root_as_written_or_resolved(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    # tmp dirs often sit behind a symlink (/var -> /private/var on macOS); the
    # remote compares resolved paths, so both spellings name the same root.
    for root in {str(env.root), str(env.root.resolve())}:
        target = remote.parse_snapshot_path(f"{root}/{_REPO_ID}/trees/{env.sha}")
        assert store.locate(target).path == res.path


def test_lease_by_path_under_another_root_is_refused(env: Env) -> None:
    store, _, _ = env.prepare_committed()
    other = env.tmp / "other-root"
    shutil.copytree(env.root, other, symlinks=True)
    target = remote.parse_snapshot_path(f"{other}/{_REPO_ID}/trees/{env.sha}")
    with pytest.raises(SnapshotValidationError, match="snapshot root"):
        store.locate(target)


def test_lease_lookup_of_a_missing_snapshot_creates_nothing(env: Env) -> None:
    store = env.store()
    target = remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha)
    with pytest.raises(SnapshotNotFoundError):
        store.locate(target)
    assert not env.root.exists()  # no root, repo or bare repo was created

    store, probe = env.prepare()  # repo and commit exist, no tree yet
    before = sorted(p.name for p in Path(probe.repo_dir).rglob("*"))
    with pytest.raises(SnapshotNotFoundError, match="missing or incomplete"):
        store.locate(target)
    with pytest.raises(SnapshotNotFoundError):
        store.locate(remote.SnapshotTarget(repo_id="other-0123456789ab", sha=env.sha))
    assert sorted(p.name for p in Path(probe.repo_dir).rglob("*")) == before


def test_lease_write_rechecks_the_snapshot_under_the_lock(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    found = store.locate(remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha))
    # Removed between the lookup and the write (e.g. by a prune).
    (Path(probe.repo_dir) / "trees" / f"{env.sha}.complete").unlink()
    with pytest.raises(SnapshotNotFoundError):
        store.write_leases(
            located=found, sha=env.sha, leases=[_external_lease(res.path, env.sha)]
        )
    assert list(_leases_dir(probe).iterdir()) == []
    assert not (Path(probe.repo_dir) / ".lock").exists()


def test_lease_write_waits_for_the_lock_and_never_breaks_it(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    store = env.store(lock_wait=1)
    found = store.locate(remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha))
    lock = _foreign_lock(probe)
    with pytest.raises(SnapshotLockTimeoutError):
        store.write_leases(
            located=found, sha=env.sha, leases=[_external_lease(res.path, env.sha)]
        )
    assert (lock / "owner").is_file()
    assert list(_leases_dir(probe).iterdir()) == []


def test_lease_lookup_and_write_run_the_trust_checks(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    target = remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha)
    found = store.locate(target)
    repo = Path(probe.repo_dir)
    repo.chmod(0o770)
    try:
        with pytest.raises(SnapshotRemoteError, match="exit 32"):
            store.locate(target)
        with pytest.raises(SnapshotRemoteError, match="exit 32"):
            store.write_leases(
                located=found, sha=env.sha, leases=[_external_lease(res.path, env.sha)]
            )
    finally:
        repo.chmod(0o700)
    assert list(_leases_dir(probe).iterdir()) == []


def test_lease_write_failing_part_way_reports_what_was_written(env: Env) -> None:
    store, probe, res = env.prepare_committed()
    found = store.locate(remote.SnapshotTarget(repo_id=_REPO_ID, sha=env.sha))
    a = _external_lease(res.path, env.sha, 1)
    b = _external_lease(res.path, env.sha, 2)
    (_leases_dir(probe) / f"{b.lease_id}.json").mkdir()  # write_lease refuses it
    with pytest.raises(SnapshotRemoteError) as ei:
        store.write_leases(located=found, sha=env.sha, leases=[a, b])
    msg = str(ei.value)
    first = _leases_dir(probe) / f"{a.lease_id}.json"
    assert f"lease written: {first}" in msg
    assert "rerunning is safe" in msg
    assert Lease.from_json(first.read_text()) == a
    assert not (Path(probe.repo_dir) / ".lock").exists()
