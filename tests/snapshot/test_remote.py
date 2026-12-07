"""Unit tests for srunx.snapshot.remote (script builders; store tests appended below)."""

from __future__ import annotations

import pytest

from srunx.snapshot import remote
from srunx.snapshot._shell import PLACEHOLDER_RE
from srunx.snapshot.remote import (
    build_bind_script,
    build_commit_script,
    build_delete_lease_script,
    build_probe_script,
    literal_root_conflict,
    root_expr,
)

SHA = "b" * 40
TOKEN = "c" * 32
LEASE_ID = "d" * 32
HOST = "host1"
PID = 123


def probe_script(
    *,
    repo_id: str = "repo-0123456789ab",
    sha: str = SHA,
    mounts: tuple[str, ...] = (),
    token: str = TOKEN,
    lock_wait: int = 120,
) -> str:
    return build_probe_script(
        root_expr=root_expr("/r/snap"),
        repo_id=repo_id,
        sha=sha,
        mounts=mounts,
        client_host=HOST,
        client_pid=PID,
        token=token,
        lock_wait=lock_wait,
    )


def commit_script(
    *,
    repo_dir: str = "/r/snap/x",
    git: str = "/usr/bin/git",
    sha: str = SHA,
    lease_json: str | None = None,
    lease_id: str | None = None,
) -> str:
    return build_commit_script(
        repo_dir=repo_dir,
        git=git,
        sha=sha,
        lease_json=lease_json,
        lease_id=lease_id,
        client_host=HOST,
        client_pid=PID,
        token=TOKEN,
    )


def bind_script(
    *,
    repo_dir: str = "/r/x",
    sha: str = SHA,
    lease_json: str = "{}",
    lease_id: str = LEASE_ID,
) -> str:
    return build_bind_script(
        repo_dir=repo_dir,
        sha=sha,
        lease_json=lease_json,
        lease_id=lease_id,
        client_host=HOST,
        client_pid=PID,
        token=TOKEN,
    )


def delete_script(*, repo_dir: str = "/r/x", lease_id: str = LEASE_ID) -> str:
    return build_delete_lease_script(
        repo_dir=repo_dir,
        lease_id=lease_id,
        client_host=HOST,
        client_pid=PID,
        token=TOKEN,
    )


class TestRootExpr:
    def test_default_is_home_relative(self) -> None:
        assert root_expr(None) == '"$HOME"/.local/share/srunx/snapshots'

    def test_home_only(self) -> None:
        assert root_expr("~") == '"$HOME"'

    def test_home_subdir(self) -> None:
        assert root_expr("~/snap/x") == '"$HOME"/snap/x'

    def test_absolute(self) -> None:
        assert root_expr("/scratch/me/snap") == "/scratch/me/snap"

    def test_normalises_slashes(self) -> None:
        assert root_expr("/a//b/./c/") == "/a/b/c"

    @pytest.mark.parametrize(
        "bad",
        [
            "relative/path",
            "/a b",
            "/a'b",
            "/a$HOME",
            "/a;b",
            "/a/../b",
            "~/../x",
            "~user/x",
            "/",
            "/a\nb",
        ],
    )
    def test_rejects(self, bad: str) -> None:
        with pytest.raises(ValueError):
            root_expr(bad)


class TestLiteralConflict:
    def test_root_inside_mount(self) -> None:
        assert literal_root_conflict("/data/proj/snap", ["/data/proj"]) is not None

    def test_mount_inside_root(self) -> None:
        assert literal_root_conflict("/data/snap", ["/data/snap/work"]) is not None

    def test_equal(self) -> None:
        assert literal_root_conflict("/data/snap", ["/data/snap/"]) is not None

    def test_sibling_prefix_is_not_a_conflict(self) -> None:
        assert literal_root_conflict("/data/snap", ["/data/snap2"]) is None

    def test_home_root_vs_absolute_mount_unknown(self) -> None:
        assert literal_root_conflict(None, ["/home/me/proj"]) is None

    def test_home_vs_home(self) -> None:
        assert literal_root_conflict("~/work/snap", ["~/work"]) is not None


class TestBuilders:
    def test_probe_rejects_bad_repo_id_and_sha(self) -> None:
        for bad in ("a b", "a/b", "a;b", "", "../x"):
            with pytest.raises(ValueError):
                probe_script(repo_id=bad)
        with pytest.raises(ValueError):
            probe_script(sha="xyz")
        with pytest.raises(ValueError):
            probe_script(sha="B" * 40)

    def test_probe_rejects_bad_token(self) -> None:
        with pytest.raises(ValueError):
            probe_script(token="not-hex")

    def test_hostile_mount_path_is_quoted(self) -> None:
        script = probe_script(mounts=("/m/$(touch pwned);`id`'x",))
        assert "'/m/$(touch pwned);`id`'\"'\"'x'" in script

    def test_home_mount_uses_home_expr(self) -> None:
        assert '"$HOME"/work' in probe_script(mounts=("~/work",))

    def test_lock_wait_and_traps_embedded(self) -> None:
        script = probe_script(lock_wait=7)
        assert "-ge 7 ]" in script
        for trap in ("trap release EXIT", "exit 129", "exit 130", "exit 143"):
            assert trap in script

    def test_no_stale_lock_breaking(self) -> None:
        for script in (probe_script(), delete_script()):
            assert "stale" not in script.lower()
            assert 'rm -rf "$LOCKDIR"' not in script

    def test_commit_rejects_bad_inputs(self) -> None:
        commit_script()
        with pytest.raises(ValueError):
            commit_script(repo_dir="/r/a b")
        with pytest.raises(ValueError):
            commit_script(repo_dir="relative")
        with pytest.raises(ValueError):
            commit_script(git="git")
        with pytest.raises(ValueError):
            commit_script(sha="abc")
        with pytest.raises(ValueError):
            commit_script(lease_id="zz", lease_json="{}")
        with pytest.raises(ValueError):
            commit_script(lease_json="{}")  # id and json go together

    def test_lease_json_is_quoted(self) -> None:
        script = bind_script(repo_dir="/r/snap/x", lease_json='{"a":"it\'s"}')
        assert 'LEASE_JSON=\'{"a":"it\'"\'"\'s"}\'' in script

    def test_bind_and_delete_reject_bad_ids(self) -> None:
        with pytest.raises(ValueError):
            bind_script(sha="1")
        with pytest.raises(ValueError):
            delete_script(lease_id="../x")

    def test_constants(self) -> None:
        assert remote.MIN_REMOTE_GIT == (2, 17)


# ---------------------------------------------------------------- store tests

import subprocess  # noqa: E402
from pathlib import Path  # noqa: E402
from typing import Any  # noqa: E402

from srunx.snapshot.errors import (  # noqa: E402
    SnapshotLockTimeoutError,
    SnapshotRemoteError,
    SnapshotValidationError,
)
from srunx.snapshot.lease import Lease  # noqa: E402
from srunx.snapshot.remote import (  # noqa: E402
    COMMIT_TIMEOUT,
    INVENTORY_TIMEOUT,
    LEASE_TIMEOUT,
    LOCK_WAIT_SECONDS,
    PROBE_TIMEOUT,
    PRUNE_TIMEOUT,
    PUSH_TIMEOUT,
    ProbeResult,
    RemoteSnapshotStore,
)

REPO_DIR = "/r/snap/repo-0123456789ab"


class FakeShell:
    def __init__(self, *results: subprocess.CompletedProcess[str] | Exception) -> None:
        self.results = list(results)
        self.calls: list[tuple[str, float | None]] = []

    def run_script(
        self, script: str, *, timeout: float | None = None
    ) -> subprocess.CompletedProcess[str]:
        self.calls.append((script, timeout))
        res = self.results.pop(0)
        if isinstance(res, Exception):
            raise res
        return res

    def ssh_command(self) -> list[str]:
        return ["ssh", "-p", "2222", "-o", "ProxyJump=a b"]

    def remote_spec(self, path: str) -> str:
        return f"me@host:{path}"


def done(
    stdout: str = "", rc: int = 0, stderr: str = ""
) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], rc, stdout, stderr)


def make_store(shell: FakeShell, **kw: Any) -> RemoteSnapshotStore:
    return RemoteSnapshotStore(shell, snapshot_root="/r/snap", mounts=["/m"], **kw)


PROBE_OUT = (
    "ROOT=/r/snap\nREPO=/r/snap/repo-0123456789ab\nGIT=/usr/bin/git\n"
    "GITVER=2.39.0\nHAVE=1\n"
)


def probe_result(git: str = "/usr/bin/git") -> ProbeResult:
    return ProbeResult(
        root="/r/snap",
        repo_dir=REPO_DIR,
        git=git,
        git_version="2.39.0",
        has_commit=False,
    )


def lease() -> Lease:
    return Lease.new_provisional(
        repo_id="repo-0123456789ab",
        sha=SHA,
        snapshot_path=f"{REPO_DIR}/trees/{SHA}",
        profile="p",
    )


class TestStoreTimeouts:
    def test_every_timeout_exceeds_lock_wait(self) -> None:
        for t in (PROBE_TIMEOUT, COMMIT_TIMEOUT, LEASE_TIMEOUT):
            assert t > LOCK_WAIT_SECONDS

    def test_timeouts_passed_per_script(self) -> None:
        shell = FakeShell(
            done(PROBE_OUT),
            done(f"STATUS=created\nPATH={REPO_DIR}/trees/{SHA}\nLEASE=\n"),
            done("SNAPSHOT=present\n"),
            done(),
        )
        store = make_store(shell)
        store.probe(repo_id="repo-0123456789ab", sha=SHA)
        store.commit(probe=probe_result(), sha=SHA, lease=None)
        store.bind(repo_dir=REPO_DIR, lease=lease().bound(5))
        store.delete_lease(repo_dir=REPO_DIR, lease_id="e" * 32)
        assert [t for _, t in shell.calls] == [
            PROBE_TIMEOUT,
            COMMIT_TIMEOUT,
            LEASE_TIMEOUT,
            LEASE_TIMEOUT,
        ]

    def test_client_timeout_becomes_remote_error(self) -> None:
        shell = FakeShell(subprocess.TimeoutExpired("ssh", 1))
        with pytest.raises(SnapshotRemoteError, match="timed out"):
            make_store(shell).probe(repo_id="r", sha=SHA)

    def test_bad_root_is_validation_error(self) -> None:
        with pytest.raises(SnapshotValidationError):
            RemoteSnapshotStore(FakeShell(), snapshot_root="/a b", mounts=[])


class TestRunRaw:
    def test_run_raw_returns_stdout_untouched(self) -> None:
        shell = FakeShell(done("A=1\nnoise\nEND\n"))
        out = make_store(shell).run("true", timeout=7, what="x")
        assert out == "A=1\nnoise\nEND\n"
        assert shell.calls == [("true", 7)]

    def test_run_raw_maps_exit_codes_like_run(self) -> None:
        with pytest.raises(SnapshotRemoteError, match="invalid or unusable"):
            make_store(FakeShell(done(rc=22))).run("x", timeout=1, what="inv")
        stderr = "LOCK=/r/.lock\nhost=h\n"
        with pytest.raises(SnapshotLockTimeoutError):
            make_store(FakeShell(done(rc=30, stderr=stderr))).run(
                "x", timeout=1, what="prune"
            )

    def test_run_raw_timeout_becomes_remote_error(self) -> None:
        shell = FakeShell(subprocess.TimeoutExpired("ssh", 1))
        with pytest.raises(SnapshotRemoteError, match="timed out"):
            make_store(shell).run("x", timeout=1, what="inv")

    def test_public_accessors(self) -> None:
        store = make_store(FakeShell(), lock_wait=7)
        assert store.root_expr == "/r/snap"
        assert store.lock_wait == 7
        owner = store.owner()
        assert set(owner) == {"client_host", "client_pid", "token"}
        assert len(owner["token"]) == 32


class TestTimeoutConstants:
    def test_prune_timeout_exceeds_lock_wait(self) -> None:
        assert PRUNE_TIMEOUT > LOCK_WAIT_SECONDS
        assert INVENTORY_TIMEOUT > 0


class TestMarkerTouch:
    def test_marker_touch_exit_33_message(self) -> None:
        shell = FakeShell(done(rc=33, stderr="cannot refresh"))
        with pytest.raises(SnapshotRemoteError, match="last-requested time") as ei:
            make_store(shell).commit(probe=probe_result(), sha=SHA, lease=None)
        assert "exit 33" in str(ei.value)

    def test_marker_touch_in_reuse_branch_only(self) -> None:
        script = commit_script()
        assert 'touch "$MARK"' in script
        assert "exit 33" in script
        assert f"{remote.MARKER_SKEW_SECONDS}" in script
        assert script.index("mtime_of()") < script.index('touch "$MARK"')


class TestStoreResults:
    def test_probe_parses(self) -> None:
        res = make_store(FakeShell(done(PROBE_OUT))).probe(repo_id="r", sha=SHA)
        assert res == ProbeResult(
            root="/r/snap",
            repo_dir=REPO_DIR,
            git="/usr/bin/git",
            git_version="2.39.0",
            has_commit=True,
        )

    def test_probe_ignores_banner_noise_and_requires_keys(self) -> None:
        noisy = "Welcome to host\n" + PROBE_OUT
        assert make_store(FakeShell(done(noisy))).probe(repo_id="r", sha=SHA).has_commit
        with pytest.raises(SnapshotRemoteError, match="unexpected output"):
            make_store(FakeShell(done("ROOT=/r/snap\n"))).probe(repo_id="r", sha=SHA)

    def test_probe_rejects_unsafe_paths(self) -> None:
        bad = PROBE_OUT.replace("REPO=/r/snap/repo-0123456789ab", "REPO=/r/a b")
        with pytest.raises(SnapshotRemoteError, match="unsafe"):
            make_store(FakeShell(done(bad))).probe(repo_id="r", sha=SHA)

    def test_commit_with_lease_returns_lease_path(self) -> None:
        lp = f"{REPO_DIR}/leases/x.json"
        shell = FakeShell(
            done(f"STATUS=recovered\nPATH={REPO_DIR}/trees/{SHA}\nLEASE={lp}\n")
        )
        res = make_store(shell).commit(probe=probe_result(), sha=SHA, lease=lease())
        assert res.status == "recovered" and res.lease_path == lp
        assert "LEASE_JSON=" in shell.calls[0][0]

    def test_commit_without_lease_has_no_lease_code(self) -> None:
        shell = FakeShell(
            done(f"STATUS=created\nPATH={REPO_DIR}/trees/{SHA}\nLEASE=\n")
        )
        res = make_store(shell).commit(probe=probe_result(), sha=SHA, lease=None)
        assert res.lease_path is None
        assert "LEASE_JSON=" not in shell.calls[0][0]
        assert "\nwrite_lease\n" not in shell.calls[0][0]

    def test_commit_rejects_unknown_status(self) -> None:
        shell = FakeShell(done("STATUS=weird\nPATH=/x\n"))
        with pytest.raises(SnapshotRemoteError, match="STATUS"):
            make_store(shell).commit(probe=probe_result(), sha=SHA, lease=None)

    def test_non_absolute_git_rejected_by_commit(self) -> None:
        with pytest.raises(ValueError):
            make_store(FakeShell()).commit(
                probe=probe_result("git"), sha=SHA, lease=None
            )

    def test_bind_reports_marker_state(self) -> None:
        store = make_store(
            FakeShell(done("SNAPSHOT=present\n"), done("SNAPSHOT=missing\n"))
        )
        assert store.bind(repo_dir=REPO_DIR, lease=lease().bound(1)) is True
        assert store.bind(repo_dir=REPO_DIR, lease=lease().bound(1)) is False

    def test_lease_path(self) -> None:
        assert RemoteSnapshotStore.lease_path("/a/b", "x") == "/a/b/leases/x.json"


class TestExitCodes:
    @pytest.mark.parametrize(
        ("code", "fragment"),
        [
            (20, "not found"),
            (21, "2.17"),
            (22, "invalid or unusable"),
            (23, "overlaps a mount"),
            (24, "bare repository"),
            (26, "missing"),
            (27, "worktree add"),
            (28, "chmod"),
            (29, "marker"),
            (31, "lease"),
            (255, "exit 255"),
        ],
    )
    def test_exit_codes(self, code: int, fragment: str) -> None:
        shell = FakeShell(done(rc=code, stderr="detail here"))
        with pytest.raises(SnapshotRemoteError, match=fragment) as ei:
            make_store(shell).probe(repo_id="r", sha=SHA)
        assert "detail here" in str(ei.value)
        assert not isinstance(ei.value, SnapshotLockTimeoutError)

    def test_lock_timeout_message(self) -> None:
        stderr = "LOCK=/r/snap/repo/.lock\nhost=h1\npid=42\nts=1700000000\ntoken=abc\n"
        shell = FakeShell(done(rc=30, stderr=stderr))
        with pytest.raises(SnapshotLockTimeoutError) as ei:
            make_store(shell).commit(probe=probe_result(), sha=SHA, lease=None)
        msg = str(ei.value)
        assert "/r/snap/repo/.lock" in msg
        assert "host=h1" in msg and "pid=42" in msg and "token=abc" in msg
        assert "rm -rf /r/snap/repo/.lock" in msg


class TestPush:
    def _push(self, monkeypatch: pytest.MonkeyPatch, **result: Any) -> dict[str, Any]:
        seen: dict[str, Any] = {}

        def fake_run(cmd: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
            seen["cmd"] = cmd
            seen["kw"] = kw
            if "exc" in result:
                raise result["exc"]
            return subprocess.CompletedProcess(
                cmd, result.get("rc", 0), "", result.get("err", "")
            )

        monkeypatch.setattr(remote.subprocess, "run", fake_run)
        make_store(FakeShell()).push(
            repo_top=Path("/local/top"),
            probe=probe_result("/opt/my git/bin/git"),
            sha=SHA,
        )
        return seen

    def test_push_argv_and_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen = self._push(monkeypatch)
        cmd = seen["cmd"]
        assert cmd[:4] == ["git", "-C", "/local/top", "push"]
        assert "--no-verify" in cmd
        assert "--receive-pack='/opt/my git/bin/git' receive-pack" in cmd
        assert cmd[-2:] == [
            f"me@host:{REPO_DIR}/repo.git",
            f"{SHA}:refs/srunx/snapshots/{SHA}",
        ]
        env = seen["kw"]["env"]
        assert env["GIT_SSH_COMMAND"] == "ssh -p 2222 -o 'ProxyJump=a b'"
        assert env["GIT_TERMINAL_PROMPT"] == "0"
        assert seen["kw"]["timeout"] == PUSH_TIMEOUT

    def test_push_failure_and_timeout(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(SnapshotRemoteError, match="exit 1.*denied"):
            self._push(monkeypatch, rc=1, err="denied")
        with pytest.raises(SnapshotRemoteError, match="timed out"):
            self._push(monkeypatch, exc=subprocess.TimeoutExpired("git", 1))

    def test_push_requires_absolute_git(self) -> None:
        with pytest.raises(SnapshotRemoteError, match="absolute"):
            make_store(FakeShell()).push(
                repo_top=Path("/t"), probe=probe_result("git"), sha=SHA
            )


def test_fill_rejects_unfilled_placeholder() -> None:
    with pytest.raises(ValueError, match="@MISSING@"):
        remote._fill("echo @GIVEN@ @MISSING@", GIVEN="x")


def test_fill_substitutes_exit_codes_from_the_enum() -> None:
    out = remote._fill("exit @EXIT_LOCK_TIMEOUT@")
    assert out == f"exit {int(remote.RemoteExit.LOCK_TIMEOUT)}"


def test_generated_scripts_have_no_placeholders_left() -> None:
    for script in (
        probe_script(),
        build_commit_script(
            repo_dir="/r/x",
            git="/usr/bin/git",
            sha=SHA,
            lease_json=None,
            lease_id=None,
            client_host=HOST,
            client_pid=PID,
            token=TOKEN,
        ),
    ):
        assert not PLACEHOLDER_RE.search(script)


# ------------------------------------------------------- snapshot lease (#253)

from srunx.snapshot.errors import SnapshotNotFoundError  # noqa: E402
from srunx.snapshot.remote import (  # noqa: E402
    LOCATE_TIMEOUT,
    LocatedSnapshot,
    SnapshotTarget,
    build_lease_script,
    build_locate_script,
    parse_snapshot_path,
)

REPO_ID = "repo-0123456789ab"


def bound_lease(job_id: int = 7, sha: str = SHA) -> Lease:
    return Lease.new_external(
        repo_id=REPO_ID,
        sha=sha,
        snapshot_path=f"{REPO_DIR}/trees/{sha}",
        profile="p",
        job_id=job_id,
        cluster="clusterA",
    )


def located() -> LocatedSnapshot:
    return LocatedSnapshot(
        root="/r/snap",
        repo_dir=REPO_DIR,
        git="/usr/bin/git",
        path=f"{REPO_DIR}/trees/{SHA}",
    )


LOCATE_OUT = (
    f"ROOT=/r/snap\nREPO={REPO_DIR}\nGIT=/usr/bin/git\nPATH={REPO_DIR}/trees/{SHA}\n"
)


class TestParseSnapshotPath:
    def test_splits_root_repo_and_sha(self) -> None:
        t = parse_snapshot_path(
            f"/home/u/.local/share/srunx/snapshots/{REPO_ID}/trees/{SHA}"
        )
        assert t == SnapshotTarget(
            repo_id=REPO_ID, sha=SHA, root="/home/u/.local/share/srunx/snapshots"
        )

    def test_one_trailing_slash_is_accepted(self) -> None:
        assert parse_snapshot_path(f"/r/{REPO_ID}/trees/{SHA}/").root == "/r"

    @pytest.mark.parametrize(
        "bad",
        [
            f"r/{REPO_ID}/trees/{SHA}",  # relative
            f"~/snap/{REPO_ID}/trees/{SHA}",  # not expanded remotely
            f"/r/{REPO_ID}/trees/{SHA[:39]}",  # short sha
            f"/r/{REPO_ID}/trees/{SHA.upper()}",
            f"/r/{REPO_ID}/trees/{SHA}.complete",
            f"/r/{REPO_ID}/trees/{SHA}/sub",  # inside the tree
            f"/r/{REPO_ID}/leases/{SHA}",
            f"/r/../{REPO_ID}/trees/{SHA}",
            f"/r/./{REPO_ID}/trees/{SHA}",
            f"/r//{REPO_ID}/trees/{SHA}",
            f"/r/../trees/{SHA}",
            f"/r/a b/{REPO_ID}/trees/{SHA}",
            f"/r/$HOME/{REPO_ID}/trees/{SHA}",
            f"/r/{REPO_ID}/trees/{SHA}//",
            f"/{REPO_ID}/trees/{SHA}",  # no root above the repo
            "",
        ],
    )
    def test_rejects(self, bad: str) -> None:
        with pytest.raises(SnapshotValidationError):
            parse_snapshot_path(bad)


class TestLocateScript:
    def test_by_revision_has_no_root_check(self) -> None:
        script = build_locate_script(
            root_expr=root_expr("/r/snap"),
            target=SnapshotTarget(repo_id=REPO_ID, sha=SHA),
        )
        assert "EXPECT_IN" not in script
        assert f"REPO=$ROOT/{REPO_ID}\n" in script and f"SHA={SHA}\n" in script
        assert not PLACEHOLDER_RE.search(script)

    def test_by_path_checks_the_resolved_root(self) -> None:
        script = build_locate_script(
            root_expr=root_expr("~/snap"),
            target=SnapshotTarget(repo_id=REPO_ID, sha=SHA, root="/home/u/snap"),
        )
        assert "EXPECT_IN=/home/u/snap\n" in script
        assert f"exit {int(remote.RemoteExit.ROOT_MISMATCH)}" in script
        assert not PLACEHOLDER_RE.search(script)

    def test_is_read_only_and_runs_the_trust_checks(self) -> None:
        script = build_locate_script(
            root_expr=root_expr("/r/snap"),
            target=SnapshotTarget(repo_id=REPO_ID, sha=SHA),
        )
        body = script[script.index("ROOT_IN=") :]
        assert "check_store_dirs\n" in body
        for word in ("acquire", "mkdir", "touch", "write_lease", "rm ", "mv "):
            assert word not in body

    @pytest.mark.parametrize(
        "target",
        [
            SnapshotTarget(repo_id="a/b", sha=SHA),
            SnapshotTarget(repo_id=REPO_ID, sha="x" * 40),
            SnapshotTarget(repo_id=REPO_ID, sha=SHA, root="relative"),
            SnapshotTarget(repo_id=REPO_ID, sha=SHA, root="/a b"),
        ],
    )
    def test_rejects_bad_inputs(self, target: SnapshotTarget) -> None:
        with pytest.raises(ValueError):
            build_locate_script(root_expr=root_expr("/r/snap"), target=target)


class TestLeaseScript:
    def _script(self, leases: list[Lease]) -> str:
        return build_lease_script(
            repo_dir=REPO_DIR,
            git="/usr/bin/git",
            sha=SHA,
            leases=leases,
            client_host=HOST,
            client_pid=PID,
            token=TOKEN,
        )

    def test_order_lock_check_refresh_then_every_lease(self) -> None:
        a, b = bound_lease(1), bound_lease(2)
        script = self._script([a, b])
        body = script[script.index("\nacquire\n") :]
        assert body.index("tree_intact") < body.index("refresh_marker")
        assert body.index("refresh_marker") < body.index(f"LEASE_ID={a.lease_id}")
        assert body.index(f"LEASE_ID={a.lease_id}") < body.index(
            f"LEASE_ID={b.lease_id}"
        )
        assert body.count("write_lease\n") == 2
        assert body.index("write_lease") < body.index("release\n")
        assert 'touch "$MARK"' in script
        assert not PLACEHOLDER_RE.search(script)

    def test_lease_json_is_quoted(self) -> None:
        script = self._script([bound_lease()])
        assert "LEASE_JSON='{" in script

    def test_rejects_empty_unbound_or_other_sha(self) -> None:
        with pytest.raises(ValueError):
            self._script([])
        with pytest.raises(ValueError):
            self._script([bound_lease(sha="e" * 40)])
        with pytest.raises(ValueError):
            self._script([lease()])  # provisional

    def test_commit_still_refreshes_the_marker_on_reuse(self) -> None:
        script = commit_script()
        reuse = script[script.index("STATUS=reused") :]
        assert reuse.index("refresh_marker") < reuse.index("STATUS=created")


class TestStoreLease:
    def test_locate_parses_and_uses_its_timeout(self) -> None:
        shell = FakeShell(done("banner\n" + LOCATE_OUT))
        got = make_store(shell).locate(SnapshotTarget(repo_id=REPO_ID, sha=SHA))
        assert got == located()
        assert shell.calls[0][1] == LOCATE_TIMEOUT

    def test_locate_rejects_an_unexpected_layout(self) -> None:
        out = LOCATE_OUT.replace(f"PATH={REPO_DIR}", "PATH=/elsewhere")
        with pytest.raises(SnapshotRemoteError, match="unexpected layout"):
            make_store(FakeShell(done(out))).locate(
                SnapshotTarget(repo_id=REPO_ID, sha=SHA)
            )

    def test_locate_requires_every_key(self) -> None:
        with pytest.raises(SnapshotRemoteError, match="PATH"):
            make_store(FakeShell(done(LOCATE_OUT.split("PATH=")[0]))).locate(
                SnapshotTarget(repo_id=REPO_ID, sha=SHA)
            )

    def test_missing_snapshot_is_not_found(self) -> None:
        shell = FakeShell(done(rc=34, stderr="snapshot x is missing or incomplete"))
        with pytest.raises(SnapshotNotFoundError, match="does not exist"):
            make_store(shell).locate(SnapshotTarget(repo_id=REPO_ID, sha=SHA))

    def test_wrong_root_is_a_validation_error(self) -> None:
        shell = FakeShell(done(rc=35, stderr="/x is not this cluster's root"))
        with pytest.raises(SnapshotValidationError, match="snapshot root"):
            make_store(shell).locate(
                SnapshotTarget(repo_id=REPO_ID, sha=SHA, root="/x")
            )

    def test_write_leases_returns_their_paths(self) -> None:
        a, b = bound_lease(1), bound_lease(2)
        shell = FakeShell(done(f"PATH={REPO_DIR}/trees/{SHA}\n"))
        paths = make_store(shell).write_leases(
            located=located(), sha=SHA, leases=[a, b]
        )
        assert paths == (
            f"{REPO_DIR}/leases/{a.lease_id}.json",
            f"{REPO_DIR}/leases/{b.lease_id}.json",
        )
        assert shell.calls[0][1] == LEASE_TIMEOUT

    def test_write_leases_snapshot_gone_under_lock(self) -> None:
        shell = FakeShell(done(rc=34, stderr="missing"))
        with pytest.raises(SnapshotNotFoundError):
            make_store(shell).write_leases(
                located=located(), sha=SHA, leases=[bound_lease()]
            )


class TestLeasePartialWrite:
    def test_script_reports_each_lease_on_stderr_after_writing_it(self) -> None:
        a, b = bound_lease(1), bound_lease(2)
        script = build_lease_script(
            repo_dir=REPO_DIR,
            git="/usr/bin/git",
            sha=SHA,
            leases=[a, b],
            client_host=HOST,
            client_pid=PID,
            token=TOKEN,
        )
        body = script[script.index("\nacquire\n") :]
        first = body.index("write_lease\n")
        report = body.index("lease written: ")
        assert first < report < body.index(f"LEASE_ID={b.lease_id}")
        assert body.count("lease written: ") == 2

    def test_write_failure_lists_what_was_written_and_says_rerun_is_safe(
        self,
    ) -> None:
        stderr = (
            f"lease written: {REPO_DIR}/leases/{'1' * 32}.json\n"
            "refusing to overwrite lease target"
        )
        shell = FakeShell(done(rc=31, stderr=stderr))
        with pytest.raises(SnapshotRemoteError) as ei:
            make_store(shell).write_leases(
                located=located(), sha=SHA, leases=[bound_lease(1), bound_lease(2)]
            )
        msg = str(ei.value)
        assert f"{REPO_DIR}/leases/{'1' * 32}.json" in msg
        assert "rerunning is safe" in msg and "duplicate" in msg

    @pytest.mark.parametrize(
        "result",
        [
            subprocess.TimeoutExpired(cmd="ssh", timeout=1),
            done(rc=255, stderr="connection closed"),
        ],
    )
    def test_timeout_or_lost_connection_may_have_written_some(
        self, result: Any
    ) -> None:
        with pytest.raises(SnapshotRemoteError) as ei:
            make_store(FakeShell(result)).write_leases(
                located=located(), sha=SHA, leases=[bound_lease()]
            )
        assert "may already have been written" in str(ei.value)
        assert "rerunning is safe" in str(ei.value)

    @pytest.mark.parametrize(
        ("rc", "kind"),
        [
            (30, SnapshotLockTimeoutError),
            (34, SnapshotNotFoundError),
            (32, SnapshotRemoteError),
            (33, SnapshotRemoteError),
        ],
    )
    def test_failures_before_any_write_say_nothing_was_written(
        self, rc: int, kind: type[Exception]
    ) -> None:
        stderr = "LOCK=/r/x/.lock\nowner" if rc == 30 else "detail"
        with pytest.raises(kind) as ei:
            make_store(FakeShell(done(rc=rc, stderr=stderr))).write_leases(
                located=located(), sha=SHA, leases=[bound_lease()]
            )
        assert "may already have been written" not in str(ei.value)
        assert "rerunning is safe" not in str(ei.value)
