"""Tests for srunx.slurm.logs."""

from __future__ import annotations

import os
from collections.abc import Callable, Sequence

import pytest

from srunx.slurm.logs import LogNotFoundError, resolve_log_paths

Answer = str | Callable[[Sequence[str]], str]


class FakeRunner:
    """Argv runner answering from a list of (predicate, stdout, exit code).

    stdout may be a function of the argv (to echo a marker it carries).
    """

    def __init__(self, *rules: tuple[Callable[[Sequence[str]], bool], Answer, int]):
        self.rules = rules
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> tuple[str, str, int]:
        self.calls.append(list(argv))
        for pred, out, rc in self.rules:
            if pred(argv):
                return (out(argv) if callable(out) else out), "", rc
        return "", "", 1


def _is(cmd: str) -> Callable[[Sequence[str]], bool]:
    return lambda argv: argv[0] == cmd


def _is_find(argv: Sequence[str]) -> bool:
    from srunx.slurm.logs import _FIND_SCRIPT

    return list(argv[:3]) == ["sh", "-c", _FIND_SCRIPT]


def _finds(calls: list[list[str]]) -> list[list[str]]:
    """The ``find`` arguments (search root first) of every search in *calls*."""
    return [c[5:] for c in calls if _is_find(c)]


def _found(*paths: str) -> tuple[Callable[[Sequence[str]], bool], Answer, int]:
    """A search answering *paths*, after the marker line it was given."""
    return (_is_find, lambda a: "\n".join([a[4], *paths]) + "\n", 0)


def _squeue(*rows: dict[str, str]) -> tuple[Callable[[Sequence[str]], bool], str, int]:
    """squeue answering one row per dict (missing fields are ``N/A``)."""
    from srunx.slurm.logs import _SQUEUE_FIELDS, _SQUEUE_SEP

    lines = []
    for row in rows:
        values = [row.get(name, "N/A") for name, _ in _SQUEUE_FIELDS]
        lines.append("".join(v + _SQUEUE_SEP for v in values))
    return (_is("squeue"), "\n".join(lines) + "\n", 0)


SCONTROL_PLAIN = """JobId=55 JobName=train
   UserId=alice(1000) GroupId=g(1)
   WorkDir=/home/alice/proj
   StdErr=/home/alice/proj/logs/train_55.err
   StdIn=/dev/null
   StdOut=/home/alice/proj/logs/train_55.out
"""


class TestResolveLogPaths:
    def test_scontrol_first(self):
        run = FakeRunner((_is("scontrol"), SCONTROL_PLAIN, 0))
        loc = resolve_log_paths("55", run)
        assert loc.source == "scontrol"
        assert loc.stdout == "/home/alice/proj/logs/train_55.out"
        assert loc.stderr == "/home/alice/proj/logs/train_55.err"
        assert loc.workdir == "/home/alice/proj"
        assert all(c[0] == "scontrol" for c in run.calls)

    def test_relative_path_anchored_at_workdir_and_tokens_expanded(self):
        out = SCONTROL_PLAIN.replace(
            "/home/alice/proj/logs/train_55.out", "logs/%x_%j_%u.out"
        )
        loc = resolve_log_paths("55", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/home/alice/proj/logs/train_55_alice.out"

    def test_squeue_when_scontrol_unavailable(self):
        run = FakeRunner(
            _squeue({"JobID": "55", "StdOut": "/w/o.out", "StdErr": "/w/o.err"})
        )
        loc = resolve_log_paths("55", run)
        assert (loc.source, loc.stdout, loc.stderr) == (
            "squeue",
            "/w/o.out",
            "/w/o.err",
        )

    def test_squeue_null_is_not_a_path(self):
        run = FakeRunner(_squeue({"JobID": "55", "StdOut": "(null)", "StdErr": "N/A"}))
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run)

    def test_sacct_with_stdout_fields(self):
        row = "55|55|/w/%x-%j.out|/w/%x-%j.err|/w|job|bob\n"
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], row, 0))
        loc = resolve_log_paths("55", run)
        assert loc.source == "sacct"
        assert loc.stdout == "/w/job-55.out"
        assert loc.stderr == "/w/job-55.err"

    def test_workdir_search_when_sacct_lacks_stdout(self):
        old_row = "55|55|/w|job|bob\n"
        run = FakeRunner(
            (lambda a: a[0] == "sacct" and "StdOut" not in a[-1], old_row, 0),
            _found("/w/slurm-55.out", "/w/x_55.err"),
        )
        loc = resolve_log_paths("55", run)
        assert loc.source == "workdir"
        assert loc.stdout == "/w/slurm-55.out"
        assert loc.stderr == "/w/x_55.err"
        assert _finds(run.calls)[0][0] == "/w"

    def test_pattern_search_last(self):
        run = FakeRunner(_found("/logs/slurm-55.out"))
        loc = resolve_log_paths("55", run, search_dirs=["/logs", "relative"])
        assert loc.source == "pattern"
        assert loc.stdout == "/logs/slurm-55.out"
        assert [c[0] for c in _finds(run.calls)] == ["/logs"]

    def test_not_found_lists_every_source(self):
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("55", FakeRunner(), search_dirs=["/logs"])
        tried = " | ".join(ei.value.tried)
        for source in ("scontrol", "squeue", "sacct", "workdir", "pattern"):
            assert source in tried
        assert len(ei.value.tried) == 5

    def test_runner_exception_is_a_failed_source(self):
        def boom(argv: Sequence[str]) -> tuple[str, str, int]:
            raise OSError("no scontrol")

        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", boom)

    def test_invalid_job_id_rejected(self):
        with pytest.raises(ValueError):
            resolve_log_paths("55; touch x", FakeRunner())

    def test_unsafe_job_name_not_used_in_patterns(self):
        run = FakeRunner()
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, job_name="a b;c", search_dirs=["/logs"])
        for call in run.calls:
            assert not any("a b;c" in tok for tok in call)


SCONTROL_ARRAY = """JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=arr
   UserId=alice(1000) GroupId=g(1)
   WorkDir=/w
   StdErr=/w/slurm-%A_%a.out
   StdOut=/w/slurm-%A_%a.out
"""


class TestResolveArrayLogPaths:
    def test_scontrol_array_fields_expand_a_and_a(self):
        run = FakeRunner((_is("scontrol"), SCONTROL_ARRAY, 0))
        loc = resolve_log_paths("123_4", run)
        assert loc.stdout == "/w/slurm-123_4.out"
        assert run.calls[0] == ["scontrol", "show", "job", "123_4"]

    def test_own_id_used_for_j(self):
        out = SCONTROL_ARRAY.replace("slurm-%A_%a.out", "%x-%j.out", 1)
        loc = resolve_log_paths("123_4", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stderr == "/w/arr-124.out"

    def test_sacct_array_row(self):
        row = "123_4|124|/w/slurm-%A_%a.out||/w|arr|bob\n"
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], row, 0))
        loc = resolve_log_paths("123_4", run)
        assert loc.stdout == "/w/slurm-123_4.out"

    def test_requested_array_id_used_when_source_has_no_array_fields(self):
        out = SCONTROL_ARRAY.replace("ArrayJobId=123 ArrayTaskId=4 ", "")
        loc = resolve_log_paths("123_4", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/w/slurm-123_4.out"

    def test_unknown_own_id_leaves_j_untouched(self):
        # squeue names the task "123_4", not its own numeric id.
        row = {"JobID": "123_4", "ArrayJobID": "123", "ArrayTaskID": "4"}
        run = FakeRunner(_squeue({**row, "StdOut": "/w/%j.out", "WorkDir": "/w"}))
        loc = resolve_log_paths("123_4", run)
        assert loc.stdout == "/w/%j.out"

    def test_pattern_search_finds_default_array_name(self):
        # Nothing answers for the task, so its own id is unknown: the default
        # ``slurm-%A_%a.out`` name is searched under the requested id.
        rule = _found("/l/slurm-123_4.out")
        run = FakeRunner((lambda a: _is_find(a) and "slurm-123_4.out" in a, *rule[1:]))
        loc = resolve_log_paths("123_4", run, search_dirs=["/l"])
        assert (loc.source, loc.stdout) == ("pattern", "/l/slurm-123_4.out")


class TestResolverFieldParsing:
    """Cases that used to be covered only through the SSH log reader."""

    def test_squeue_padding_is_stripped(self):
        row = {"JobID": "42  ", "StdOut": "/x/y/z.log" + " " * 2038}
        run = FakeRunner(_squeue({**row, "StdErr": "(null)" + " " * 2042}))
        loc = resolve_log_paths("42", run)
        assert (loc.stdout, loc.stderr) == ("/x/y/z.log", None)

    def test_stderr_only_path_is_a_result(self):
        run = FakeRunner(
            _squeue({"JobID": "77", "StdOut": "(null)", "StdErr": "/d/run.err"})
        )
        loc = resolve_log_paths("77", run)
        assert (loc.source, loc.stdout, loc.stderr) == ("squeue", None, "/d/run.err")
        assert not _finds(run.calls)

    def test_squeue_row_with_the_separator_in_a_value_is_not_used(self):
        from srunx.slurm.logs import _SQUEUE_SEP

        row = {"JobID": "77", "StdOut": f"/d/a{_SQUEUE_SEP}b.out"}
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("77", FakeRunner(_squeue(row)))

    def test_scontrol_path_with_spaces(self):
        out = SCONTROL_PLAIN.replace(
            "/home/alice/proj/logs/train_55.out", "/home/alice/my proj/o.out"
        )
        loc = resolve_log_paths("55", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/home/alice/my proj/o.out"


def _is_home(argv: Sequence[str]) -> bool:
    from srunx.slurm.logs import _HOME_SCRIPT

    return list(argv[:3]) == ["sh", "-c", _HOME_SCRIPT]


def _home(path: str) -> tuple[Callable[[Sequence[str]], bool], Answer, int]:
    """$HOME answered behind a login banner, on the marker line asked for."""
    return (_is_home, lambda a: f"Welcome!\nsrunx-home-{a[4]}={path}\n", 0)


class TestSearchDirs:
    def test_bare_string_is_depth_one(self):
        run = FakeRunner()
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, search_dirs=["/logs"])
        (find,) = _finds(run.calls)
        assert find[:3] == ["/logs", "-maxdepth", "1"]

    def test_search_dir_depth(self):
        from srunx.slurm.logs import SearchDir

        run = FakeRunner()
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, search_dirs=[SearchDir("/logs", 3)])
        (find,) = _finds(run.calls)
        assert find[:3] == ["/logs", "-maxdepth", "3"]

    def test_home_expanded_once_where_the_logs_live(self):
        from srunx.slurm.logs import SearchDir

        run = FakeRunner(_home("/home/alice"))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths(
                "55", run, search_dirs=[SearchDir("~/logs"), SearchDir("~", 3)]
            )
        assert sum(map(_is_home, run.calls)) == 1
        assert [f[:3] for f in _finds(run.calls)] == [
            ["/home/alice/logs", "-maxdepth", "1"],
            ["/home/alice", "-maxdepth", "3"],
        ]
        assert "/home/alice/logs, /home/alice" in ei.value.tried[-1]

    def test_home_marker_of_another_call_is_not_read(self):
        from srunx.slurm.logs import SearchDir

        run = FakeRunner((_is_home, "srunx-home-0000=/evil\nsrunx-home=/evil\n", 0))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("55", run, search_dirs=[SearchDir("~", 3)])
        assert not _finds(run.calls)
        assert "home directory unknown" in ei.value.tried[-1]

    def test_home_not_asked_when_an_earlier_source_answers(self):
        from srunx.slurm.logs import SearchDir

        run = FakeRunner((_is("scontrol"), SCONTROL_PLAIN, 0), _home("/h"))
        resolve_log_paths("55", run, search_dirs=[SearchDir("~", 3)])
        assert not any(map(_is_home, run.calls))

    def test_unknown_home_skips_tilde_dirs(self):
        from srunx.slurm.logs import SearchDir

        run = FakeRunner((_is_home, "no marker\n", 0))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("55", run, search_dirs=[SearchDir("~", 3), "/abs"])
        assert [f[0] for f in _finds(run.calls)] == ["/abs"]
        assert "home directory unknown" in ei.value.tried[-1]

    def test_find_run_cmd_runs_every_find(self):
        old_row = "55|55|/w|job|bob\n"
        run = FakeRunner(
            (lambda a: a[0] == "sacct" and "StdOut" not in a[-1], old_row, 0)
        )
        slow = FakeRunner()
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, search_dirs=["/logs"], find_run_cmd=slow)
        assert not _finds(run.calls)
        assert [f[0] for f in _finds(slow.calls)] == ["/w", "/logs"]
        assert all(map(_is_find, slow.calls))

    def test_trailing_slash_of_a_root_is_dropped(self):
        run = FakeRunner(_found("/logs/slurm-55.out"))
        loc = resolve_log_paths("55", run, search_dirs=["/logs/"])
        assert loc.stdout == "/logs/slurm-55.out"
        assert _finds(run.calls)[0][0] == "/logs"


class TestDefaultSearchDirs:
    def test_local_uses_slurm_log_dir_and_cwd(self, monkeypatch, tmp_path):
        from srunx.slurm.logs import SearchDir, default_search_dirs

        monkeypatch.setenv("SLURM_LOG_DIR", "/var/slurm-logs")
        monkeypatch.chdir(tmp_path)
        assert default_search_dirs("local") == [
            SearchDir("/var/slurm-logs", 1),
            SearchDir(os.getcwd(), 1),
        ]

    def test_ssh_uses_slurm_log_dir_and_home_depth_three(self, monkeypatch):
        from srunx.slurm.logs import SearchDir, default_search_dirs

        monkeypatch.setenv("SLURM_LOG_DIR", "/var/slurm-logs")
        assert default_search_dirs("ssh") == [
            SearchDir("/var/slurm-logs", 1),
            SearchDir("~", 3),
        ]

    @pytest.mark.parametrize("value", ["", "logs/slurm", "~/logs/slurm"])
    def test_non_absolute_slurm_log_dir_is_ignored(self, monkeypatch, value):
        from srunx.slurm.logs import SearchDir, default_search_dirs

        monkeypatch.setenv("SLURM_LOG_DIR", value)
        assert default_search_dirs("ssh") == [SearchDir("~", 3)]

    @pytest.mark.parametrize("transport", ["local", "ssh"])
    def test_tmp_is_never_a_default(self, monkeypatch, transport):
        from srunx.slurm.logs import default_search_dirs

        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        # Only the built-in list is under test, not where pytest was started.
        monkeypatch.setattr("srunx.slurm.logs.os.getcwd", lambda: "/home/me/proj")
        paths = [d.path for d in default_search_dirs(transport)]
        assert not any(p == "/tmp" or p.startswith("/tmp/") for p in paths)
        assert "/var/log/slurm" not in paths

    def test_ssh_lookup_searches_home_not_tmp(self, monkeypatch):
        from srunx.slurm.logs import default_search_dirs

        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        run = FakeRunner(_home("/home/alice"))
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, search_dirs=default_search_dirs("ssh"))
        assert [f[:3] for f in _finds(run.calls)] == [["/home/alice", "-maxdepth", "3"]]


class TestTransportFailures:
    """No answer from the cluster is not "no log" (#282)."""

    def test_connection_error_stops_the_lookup(self):
        from srunx.common.exceptions import TransportConnectionError

        calls: list[list[str]] = []

        def down(argv: Sequence[str]) -> tuple[str, str, int]:
            calls.append(list(argv))
            raise TransportConnectionError("SSH connection failed")

        with pytest.raises(TransportConnectionError):
            resolve_log_paths("55", down, search_dirs=["/logs"])
        assert len(calls) == 1

    def test_timeout_during_a_find_is_raised(self):
        from srunx.common.exceptions import TransportTimeoutError

        def slow(argv: Sequence[str]) -> tuple[str, str, int]:
            raise TransportTimeoutError("SSH command timed out")

        with pytest.raises(TransportTimeoutError):
            resolve_log_paths("55", FakeRunner(), search_dirs=["/l"], find_run_cmd=slow)

    def test_read_raises_transport_error_not_unreadable(self):
        from srunx.common.exceptions import TransportTimeoutError
        from srunx.slurm.logs import read_log

        def slow(argv: Sequence[str]) -> tuple[str, str, int]:
            raise TransportTimeoutError("SSH command timed out")

        with pytest.raises(TransportTimeoutError):
            read_log("/x", slow)


def test_expand_slurm_filename():
    from srunx.slurm.logs import expand_slurm_filename

    assert (
        expand_slurm_filename("%x_%j-%A.%u.%%.%N", job_id="9", job_name="t", user="u")
        == "t_9-9.u.%.%N"
    )


class TestExpandSlurmFilenameArray:
    def test_array_task_tokens(self):
        from srunx.slurm.logs import expand_slurm_filename

        assert (
            expand_slurm_filename(
                "slurm-%A_%a.out",
                job_id="124",
                array_job_id="123",
                array_task_id="4",
                job_name="t",
                user="u",
            )
            == "slurm-123_4.out"
        )

    def test_j_is_the_tasks_own_id(self):
        from srunx.slurm.logs import expand_slurm_filename

        assert (
            expand_slurm_filename(
                "%x-%j-%A-%a.log",
                job_id="124",
                array_job_id="123",
                array_task_id="4",
                job_name="t",
                user="u",
            )
            == "t-124-123-4.log"
        )

    def test_without_array_arguments_unchanged(self):
        from srunx.slurm.logs import expand_slurm_filename

        assert (
            expand_slurm_filename("%j-%A-%a", job_id="9", job_name="t", user="u")
            == "9-9-%a"
        )


class TestReadLog:
    """read_log against a real local runner over a temp file."""

    @staticmethod
    def _runner():
        import subprocess

        calls: list[list[str]] = []

        def run(argv):
            calls.append(list(argv))
            # Popen: the autouse conftest fixture replaces subprocess.run.
            p = subprocess.Popen(
                list(argv),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            out, err = p.communicate()
            return out, err, p.returncode

        return run, calls

    def test_forward_read_caps_bytes_and_advances(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789" * 10)
        run, calls = self._runner()
        r = read_log(str(f), run, max_bytes=30)
        assert r.content == "0123456789" * 3
        assert (r.next_offset, r.truncated, r.size) == (30, True, 100)
        # The cap is part of the command that runs next to the file.
        assert any("head -c" in tok for c in calls for tok in c)

    def test_offset_continues_and_reaches_eof(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abcdefghij")
        run, _ = self._runner()
        r = read_log(str(f), run, offset=4, max_bytes=100)
        assert r.content == "efghij"
        assert (r.next_offset, r.truncated) == (10, False)

    def test_offset_at_eof_is_empty(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        run, calls = self._runner()
        r = read_log(str(f), run, offset=3)
        assert (r.content, r.next_offset, r.truncated, r.reset) == ("", 3, False, False)
        assert len(calls) == 1  # measuring and reading are one command

    def test_offset_past_eof_reads_the_rewritten_file(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        run, _ = self._runner()
        r = read_log(str(f), run, offset=50)
        assert (r.content, r.next_offset, r.reset) == ("abc", 3, True)

    def test_tail_lines(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("".join(f"line{i}\n" for i in range(10)))
        run, calls = self._runner()
        r = read_log(str(f), run, tail_lines=3)
        assert r.content == "line7\nline8\nline9\n"
        assert r.truncated is True
        assert r.next_offset == r.size == f.stat().st_size
        assert any("tail -c" in tok for c in calls for tok in c)

    def test_tail_lines_whole_file_not_truncated(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("a\nb\n")
        run, _ = self._runner()
        r = read_log(str(f), run, tail_lines=5)
        assert (r.content, r.truncated) == ("a\nb\n", False)

    def test_tail_lines_byte_cap_applies(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("x" * 1000 + "\nend\n")
        run, _ = self._runner()
        r = read_log(str(f), run, tail_lines=10, max_bytes=20)
        assert r.truncated is True
        assert len(r.content) <= 20
        assert r.content.endswith("end\n")

    def test_empty_file(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("")
        run, _ = self._runner()
        r = read_log(str(f), run)
        assert (r.content, r.next_offset, r.truncated, r.size) == ("", 0, False, 0)

    def test_unreadable_missing_file(self, tmp_path):
        from srunx.slurm.logs import LogUnreadableError, read_log

        run, _ = self._runner()
        with pytest.raises(LogUnreadableError) as ei:
            read_log(str(tmp_path / "missing.out"), run)
        assert ei.value.path.endswith("missing.out")

    def test_runner_exception_is_unreadable(self):
        from srunx.slurm.logs import LogUnreadableError, read_log

        def boom(argv):
            raise OSError("down")

        with pytest.raises(LogUnreadableError):
            read_log("/x", boom)

    @pytest.mark.parametrize(
        "kwargs", [{"max_bytes": 0}, {"offset": -1}, {"tail_lines": 0}]
    )
    def test_bad_arguments(self, kwargs):
        from srunx.slurm.logs import read_log

        with pytest.raises(ValueError):
            read_log("/x", lambda a: ("", "", 0), **kwargs)

    def test_path_never_reaches_a_shell_string(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "-weird $(touch pwned); 'x'.out"
        f.write_text("hello")
        run, calls = self._runner()
        r = read_log(str(f), run)
        assert r.content == "hello"
        assert not (tmp_path / "pwned").exists()
        for argv in calls:
            if argv[0] == "sh":
                # fixed script, path passed as a positional parameter
                assert str(f) not in argv[2]
                assert str(f) in argv


class TestLocalRunnerQuoting:
    """Paths from other users' job records never reach a shell."""

    NASTY = "we ird; $(touch pwned) `touch pwned2` \"q\" 'x'.out"

    def _local_runner(self):
        from srunx.transport import resolve_transport, slurm_runner_for

        with resolve_transport(cluster="local", banner=False) as rt:
            return slurm_runner_for(rt)

    def test_read_through_local_runner_has_no_side_effect(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / self.NASTY
        f.write_text("payload")
        r = read_log(str(f), self._local_runner(), tail_lines=5)
        assert r.content == "payload"
        r = read_log(str(f), self._local_runner(), offset=2)
        assert r.content == "yload"
        assert not (tmp_path / "pwned").exists()
        assert not (tmp_path / "pwned2").exists()
        assert not (tmp_path / "x").exists()


class TestReadLogLocalInProcess:
    """local=True reads in-process with O_NOFOLLOW (no argv, no check gap)."""

    @staticmethod
    def _no_run(argv):
        raise AssertionError(f"local read must not run commands: {argv}")

    def test_symlink_refused(self, tmp_path):
        from srunx.slurm.logs import LogUnreadableError, read_log

        target = tmp_path / "secret"
        target.write_text("secret")
        link = tmp_path / "job_1.log"
        link.symlink_to(target)
        with pytest.raises(LogUnreadableError, match="symlink"):
            read_log(str(link), self._no_run, local=True)

    def test_regular_file_with_odd_name_is_read(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "we ird; $(touch pwned).out"
        f.write_text("payload")
        r = read_log(str(f), self._no_run, local=True)
        assert (r.content, r.next_offset, r.truncated, r.size) == (
            "payload",
            7,
            False,
            7,
        )
        assert not (tmp_path / "pwned").exists()

    def test_forward_bounds(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789")
        r = read_log(str(f), self._no_run, local=True, offset=2, max_bytes=3)
        assert (r.content, r.next_offset, r.truncated) == ("234", 5, True)
        r = read_log(str(f), self._no_run, local=True, offset=10)
        assert (r.content, r.next_offset, r.truncated) == ("", 10, False)
        r = read_log(str(f), self._no_run, local=True, offset=50, max_bytes=4)
        assert (r.content, r.next_offset, r.reset) == ("0123", 4, True)

    def test_tail_lines_and_byte_cap(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("".join(f"line{i}\n" for i in range(10)))
        r = read_log(str(f), self._no_run, local=True, tail_lines=3)
        assert r.content == "line7\nline8\nline9\n"
        assert (r.truncated, r.next_offset) == (True, r.size)
        r = read_log(str(f), self._no_run, local=True, tail_lines=100, max_bytes=12)
        assert r.content == "line8\nline9\n"[-len(r.content) :]
        assert len(r.content) <= 12 and r.truncated

    def test_empty_and_missing(self, tmp_path):
        from srunx.slurm.logs import LogUnreadableError, read_log

        f = tmp_path / "e.out"
        f.write_text("")
        r = read_log(str(f), self._no_run, local=True)
        assert (r.content, r.size) == ("", 0)
        with pytest.raises(LogUnreadableError):
            read_log(str(tmp_path / "nope"), self._no_run, local=True)


class TestReadLogGrowingFile:
    """Bytes appended between the size measurement and the read are not returned."""

    @staticmethod
    def _growing_runner(path, extra, tmp_path, monkeypatch):
        """A runner whose first ``wc`` appends *extra* to *path* once it measured it."""
        import shutil
        import subprocess

        bindir = tmp_path / "growing-bin"
        bindir.mkdir()
        flag = tmp_path / "grown"
        wc = bindir / "wc"
        wc.write_text(
            f'#!/bin/sh\n{shutil.which("wc")} "$@"\n'
            f'if [ ! -e "{flag}" ]; then : > "{flag}"; '
            f'printf %s "{extra}" >> "{path}"; fi\n'
        )
        wc.chmod(0o755)
        monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")

        def run(argv):
            p = subprocess.Popen(
                list(argv),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            out, err = p.communicate()
            return out, err, p.returncode

        return run

    @staticmethod
    def _stale_fstat(monkeypatch, path, extra_len):
        import os
        from types import SimpleNamespace

        real = os.fstat

        def fake(fd):
            return SimpleNamespace(st_size=real(fd).st_size - extra_len)

        monkeypatch.setattr("srunx.slurm.logs.os.fstat", fake)

    def test_remote_forward_read_stops_at_measured_size(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789")
        run = self._growing_runner(f, "ABCDE", tmp_path, monkeypatch)
        r = read_log(str(f), run, max_bytes=100)
        assert (r.content, r.next_offset, r.size) == ("0123456789", 10, 10)
        r2 = read_log(str(f), run, offset=r.next_offset, max_bytes=100)
        assert r2.content == "ABCDE"

    def test_remote_tail_read_stops_at_measured_size(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("a\nb\nc\n")
        run = self._growing_runner(f, "d\ne\n", tmp_path, monkeypatch)
        r = read_log(str(f), run, tail_lines=10)
        assert (r.content, r.next_offset) == ("a\nb\nc\n", 6)

    def test_remote_tail_window_with_byte_cap(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789")
        run = self._growing_runner(f, "ZZZ", tmp_path, monkeypatch)
        r = read_log(str(f), run, tail_lines=10, max_bytes=4)
        assert r.content == "6789"

    def test_local_forward_read_stops_at_measured_size(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789ABCDE")
        self._stale_fstat(monkeypatch, f, 5)
        r = read_log(str(f), lambda a: ("", "", 1), local=True, max_bytes=100)
        assert (r.content, r.next_offset, r.size) == ("0123456789", 10, 10)

    def test_local_tail_read_stops_at_measured_size(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("a\nb\nc\nd\ne\n")
        self._stale_fstat(monkeypatch, f, 4)
        r = read_log(
            str(f), lambda a: ("", "", 1), local=True, tail_lines=10, max_bytes=100
        )
        assert (r.content, r.next_offset) == ("a\nb\nc\n", 6)


def _local_runner(calls: list[list[str]] | None = None):
    import subprocess

    def run(argv: Sequence[str]) -> tuple[str, str, int]:
        if calls is not None:
            calls.append(list(argv))
        # Popen: the autouse conftest fixture replaces subprocess.run.
        p = subprocess.Popen(
            list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        out, err = p.communicate()
        return out, err, p.returncode

    return run


class TestReadTailLines:
    @pytest.mark.parametrize("local", [True, False])
    def test_exact_line_count_and_offset_at_size(self, tmp_path, local):
        from srunx.slurm.logs import read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("".join(f"line{i}\n" for i in range(100)))
        r = read_tail_lines(str(f), _local_runner(), 3, local=local)
        assert r.content == "line97\nline98\nline99\n"
        assert r.truncated is True
        assert r.next_offset == r.size == f.stat().st_size

    def test_small_tail_is_one_window_read(self, tmp_path):
        from srunx.slurm.logs import read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("".join(f"line{i}\n" for i in range(10_000)))
        calls: list[list[str]] = []
        read_tail_lines(str(f), _local_runner(calls), 10, local=False)
        assert len(calls) == 1
        # The window is 64 KiB, not the whole file (the cap precedes the path).
        assert calls[0][-2] == str(64 * 1024)

    @pytest.mark.parametrize("local", [True, False])
    def test_fewer_lines_than_asked_is_the_whole_file(self, tmp_path, local):
        from srunx.slurm.logs import read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("a\nb\n")
        r = read_tail_lines(str(f), _local_runner(), 10, local=local)
        assert (r.content, r.truncated, r.next_offset) == ("a\nb\n", False, 4)

    @pytest.mark.parametrize("local", [True, False])
    def test_window_grows_for_long_lines(self, tmp_path, local):
        from srunx.slurm.logs import read_tail_lines

        long_a, long_b = "A" * 100_000, "B" * 100_000
        f = tmp_path / "a.out"
        f.write_text(f"{long_a}\n{long_b}\n")
        r = read_tail_lines(str(f), _local_runner(), 1, local=local)
        assert r.content == f"{long_b}\n"
        r = read_tail_lines(str(f), _local_runner(), 2, local=local)
        assert r.content == f"{long_a}\n{long_b}\n"
        assert r.truncated is False

    @pytest.mark.parametrize("local", [True, False])
    def test_cap_bounds_the_read_and_drops_the_partial_line(self, tmp_path, local):
        from srunx.slurm.logs import read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("".join(f"L{i:04d}" + "x" * 1000 + "\n" for i in range(200)))
        r = read_tail_lines(str(f), _local_runner(), 100, local=local, cap=32 * 1024)
        assert len(r.content.encode()) <= 32 * 1024
        assert r.content.startswith("L")  # no partial first line
        assert r.content.endswith("L0199" + "x" * 1000 + "\n")
        assert r.truncated is True
        assert r.next_offset == f.stat().st_size

    def test_empty_file(self, tmp_path):
        from srunx.slurm.logs import read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("")
        r = read_tail_lines(str(f), _local_runner(), 5, local=True)
        assert (r.content, r.next_offset, r.size) == ("", 0, 0)


def _located(stdout: str | None, stderr: str | None):
    from srunx.slurm.logs import LogLocation

    return LogLocation(stdout, stderr, "scontrol", "/w")


def _never(argv: Sequence[str]) -> tuple[str, str, int]:
    raise AssertionError(f"unexpected command: {argv}")


class TestReadJobLogs:
    def test_resolves_and_reads_both_streams(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out, err = tmp_path / "o.out", tmp_path / "o.err"
        out.write_text("hello\n")
        err.write_text("oops\n")
        scontrol = f"JobId=55 JobName=t\n   StdOut={out}\n   StdErr={err}\n"
        run = FakeRunner((_is("scontrol"), scontrol, 0))
        chunk = read_job_logs("55", run, local=True)
        assert (chunk.stdout, chunk.stderr) == ("hello\n", "oops\n")
        assert (chunk.stdout_offset, chunk.stderr_offset) == (6, 5)
        assert chunk.location.source == "scontrol"

    def test_supplied_location_skips_the_lookup(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out = tmp_path / "o.out"
        out.write_text("0123456789")
        chunk = read_job_logs(
            "55",
            _never,
            local=True,
            stdout_offset=4,
            location=_located(str(out), None),
        )
        assert (chunk.stdout, chunk.stdout_offset) == ("456789", 10)
        assert (chunk.stderr, chunk.stderr_offset) == ("", 0)

    def test_same_path_stderr_is_not_read_twice(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out = tmp_path / "o.out"
        out.write_text("merged\n")
        loc = _located(str(out), str(out))
        chunk = read_job_logs("55", _never, local=True, stderr_offset=3, location=loc)
        assert (chunk.stdout, chunk.stderr) == ("merged\n", "")
        assert chunk.stderr_offset == 3

    def test_last_n_only_when_both_offsets_are_zero(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out = tmp_path / "o.out"
        out.write_text("a\nb\nc\n")
        loc = _located(str(out), None)
        first = read_job_logs("55", _never, local=True, last_n=1, location=loc)
        assert (first.stdout, first.stdout_offset) == ("c\n", 6)
        later = read_job_logs(
            "55", _never, local=True, last_n=1, stdout_offset=2, location=loc
        )
        assert later.stdout == "b\nc\n"

    def test_one_unreadable_stream_keeps_its_offset(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out = tmp_path / "o.out"
        out.write_text("ok\n")
        loc = _located(str(out), str(tmp_path / "missing.err"))
        chunk = read_job_logs("55", _never, local=True, stderr_offset=7, location=loc)
        assert (chunk.stdout, chunk.stderr, chunk.stderr_offset) == ("ok\n", "", 7)

    def test_every_stream_unreadable_raises(self, tmp_path):
        from srunx.slurm.logs import LogUnreadableError, read_job_logs

        loc = _located(str(tmp_path / "a"), str(tmp_path / "b"))
        with pytest.raises(LogUnreadableError):
            read_job_logs("55", _never, local=True, location=loc)

    def test_not_found_propagates(self):
        from srunx.slurm.logs import read_job_logs

        with pytest.raises(LogNotFoundError):
            read_job_logs("55", FakeRunner(), local=True)

    def test_runners_split_lookup_search_and_unbounded_reads(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        log = tmp_path / "x_55.log"
        log.write_text("data\n")
        quick: list[list[str]] = []
        slow: list[list[str]] = []

        def fake_quick(argv: Sequence[str]) -> tuple[str, str, int]:
            quick.append(list(argv))
            return "", "", 1

        chunk = read_job_logs(
            "55",
            fake_quick,
            local=False,
            search_dirs=[str(tmp_path)],
            find_run_cmd=_local_runner(slow),
            read_run_cmd=_local_runner(slow),
        )
        assert chunk.stdout == "data\n"
        assert {c[0] for c in quick} == {"scontrol", "squeue", "sacct"}
        from srunx.slurm.logs import _READ_SCRIPT

        assert [_is_find(slow[0]), slow[1][2] == _READ_SCRIPT, len(slow)] == [
            True,
            True,
            2,
        ]

    def test_tail_reads_use_the_quick_runner(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        out = tmp_path / "o.out"
        out.write_text("a\nb\n")
        quick: list[list[str]] = []
        chunk = read_job_logs(
            "55",
            _local_runner(quick),
            local=False,
            last_n=1,
            read_run_cmd=_never,
            location=_located(str(out), None),
        )
        assert chunk.stdout == "b\n"
        assert len(quick) == 1


class TestLocationCache:
    def test_oldest_entry_goes_first(self):
        from srunx.slurm.logs import LocationCache

        cache = LocationCache(size=2)
        for job in ("1", "2", "3"):
            cache.put(job, _located(f"/{job}", None))
        assert cache.get("1") is None
        assert cache.get("3") == _located("/3", None)
        cache.drop("3")
        assert cache.get("3") is None

    def test_read_job_logs_reuses_a_location_only_above_offset_zero(self, tmp_path):
        from srunx.slurm.logs import LocationCache, read_job_logs

        out = tmp_path / "o.out"
        out.write_text("abcdef")
        run = FakeRunner((_is("scontrol"), f"JobId=55\n   StdOut={out}\n", 0))
        cache = LocationCache()
        read_job_logs("55", run, local=True, cache=cache)
        read_job_logs("55", run, local=True, cache=cache, stdout_offset=3)
        assert len(run.calls) == 1
        read_job_logs("55", run, local=True, cache=cache)
        assert len(run.calls) == 2

    def test_unreadable_cached_location_is_looked_up_again(self, tmp_path):
        from srunx.slurm.logs import LocationCache, read_job_logs

        out = tmp_path / "o.out"
        out.write_text("abcdef")
        cache = LocationCache()
        cache.put("55", _located(str(tmp_path / "gone.out"), None))
        run = FakeRunner((_is("scontrol"), f"JobId=55\n   StdOut={out}\n", 0))
        chunk = read_job_logs("55", run, local=True, cache=cache, stdout_offset=3)
        assert chunk.stdout == "def"
        assert cache.get("55") == chunk.location


# --- review fixes (#272) ---------------------------------------------------


def _hybrid(
    slurm: Callable[[Sequence[str]], tuple[str, str, int] | None] | None = None,
    banner: str = "",
    calls: list[list[str]] | None = None,
):
    """SLURM answers from *slurm*, every other command really runs.

    *banner* is put in front of every stdout, as a login shell that prints on
    stdout does to each command srunx runs over SSH.
    """
    real = _local_runner(calls)

    def run(argv: Sequence[str]) -> tuple[str, str, int]:
        if argv[0] in {"scontrol", "squeue", "sacct"}:
            if calls is not None:
                calls.append(list(argv))
            answer = slurm(argv) if slurm else None
            out, err, rc = answer or ("", "", 1)
        else:
            out, err, rc = real(argv)
        return banner + out, err, rc

    return run


BANNER = (
    "Loading cluster environment\n"
    "srunx-home=/evil\n"
    "srunx-log-0000 5 0 5 0\n"
    "/etc/hosts\n"
)


class TestFindOnlyTrustsWhatItSearched:
    """A file name cannot pose as another path, and only your files count."""

    def test_newline_in_a_name_cannot_point_at_another_file(self, tmp_path):
        wd = tmp_path / "wd"
        planted = wd / "x.err\n" / "etc"
        planted.mkdir(parents=True)
        (planted / "hosts\n_55.log").write_text("planted")
        sacct = f"55|55|{wd}|job|bob\n"
        run = _hybrid(
            lambda a: (
                (sacct, "", 0)
                if a[0] == "sacct" and "WorkDir" in a[-1] and "StdOut" not in a[-1]
                else None
            )
        )
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run)

    def test_only_lines_under_the_searched_dir_matching_a_name(self):
        from srunx.slurm.logs import _FIND_SCRIPT

        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            if argv[:3] != ["sh", "-c", _FIND_SCRIPT]:
                return "", "", 1
            marker = argv[4]
            lines = [
                "/w/evil_55.log",  # before the marker: a login banner
                marker,
                "/etc/x_55.log",
                "/w/../etc/x_55.log",
                "/w/a/b/c/x_55.log",
                "/w/notes.txt",
                "/w/x_55\r.log",
                "/w/sub/ok_55.log",
            ]
            return "\n".join(lines) + "\n", "", 0

        loc = resolve_log_paths(
            "55",
            run,
            search_dirs=[
                __import__("srunx.slurm.logs", fromlist=["SearchDir"]).SearchDir(
                    "/w", 3
                )
            ],
        )
        assert (loc.source, loc.stdout) == ("pattern", "/w/sub/ok_55.log")

    def test_files_of_another_user_are_not_candidates(self, tmp_path, monkeypatch):
        (tmp_path / "x_55.log").write_text("mine")
        bindir = tmp_path / "bin"
        bindir.mkdir()
        fake_id = bindir / "id"
        fake_id.write_text("#!/bin/sh\necho 0\n")  # pretend to be root
        fake_id.chmod(0o755)
        assert resolve_log_paths("55", _hybrid(), search_dirs=[str(tmp_path)]).stdout
        monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", _hybrid(), search_dirs=[str(tmp_path)])

    def test_symlinked_search_root_is_followed(self, tmp_path):
        real = tmp_path / "real"
        real.mkdir()
        (real / "slurm-55.out").write_text("x")
        link = tmp_path / "logs"
        link.symlink_to(real)
        loc = resolve_log_paths("55", _hybrid(), search_dirs=[str(link)])
        assert loc.stdout == f"{link}/slurm-55.out"

    def test_symlinks_below_the_root_are_not_followed(self, tmp_path):
        from srunx.slurm.logs import SearchDir

        root, elsewhere = tmp_path / "root", tmp_path / "elsewhere"
        root.mkdir()
        elsewhere.mkdir()
        (elsewhere / "slurm-55.out").write_text("x")
        (root / "sub").symlink_to(elsewhere)
        (root / "x_55.log").symlink_to(elsewhere / "slurm-55.out")
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", _hybrid(), search_dirs=[SearchDir(str(root), 3)])


class TestLoginShellOutput:
    """A login shell printing on stdout does not leak into lookups or reads."""

    def test_forward_and_tail_reads(self, tmp_path):
        from srunx.slurm.logs import read_log, read_tail_lines

        f = tmp_path / "job.out"
        f.write_text("line1\nline2\n")
        run = _hybrid(banner=BANNER)
        r = read_log(str(f), run, offset=0, max_bytes=1 << 20)
        assert (r.content, r.next_offset, r.size) == ("line1\nline2\n", 12, 12)
        r = read_log(str(f), run, offset=6, max_bytes=1 << 20)
        assert (r.content, r.next_offset) == ("line2\n", 12)
        r = read_log(str(f), run, tail_lines=1)
        assert (r.content, r.next_offset) == ("line2\n", 12)
        assert read_tail_lines(str(f), run, 1, local=False).content == "line2\n"

    def test_content_without_final_newline_and_empty_file(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "job.out"
        f.write_text("no newline")
        run = _hybrid(banner=BANNER)
        assert read_log(str(f), run).content == "no newline"
        f.write_text("")
        assert read_log(str(f), run).content == ""

    def test_missing_file_is_unreadable(self, tmp_path):
        from srunx.slurm.logs import LogUnreadableError, read_log

        with pytest.raises(LogUnreadableError):
            read_log(str(tmp_path / "missing"), _hybrid(banner=BANNER))

    def test_workdir_and_home_searches(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import SearchDir

        home = tmp_path / "home"
        (home / "logs").mkdir(parents=True)
        (home / "logs" / "slurm-55.out").write_text("x")
        monkeypatch.setenv("HOME", str(home))
        run = _hybrid(banner=BANNER)
        loc = resolve_log_paths("55", run, search_dirs=[SearchDir("~", 3)])
        assert loc.stdout == f"{home}/logs/slurm-55.out"

        sacct = f"55|55|{home}|job|bob\n"
        run = _hybrid(
            lambda a: (
                (sacct, "", 0) if a[0] == "sacct" and "StdOut" not in a[-1] else None
            ),
            banner=BANNER,
        )
        loc = resolve_log_paths("55", run)
        assert (loc.source, loc.stdout) == ("workdir", f"{home}/logs/slurm-55.out")

    def test_slurm_answers(self):
        scontrol = _hybrid(
            lambda a: (SCONTROL_PLAIN, "", 0) if a[0] == "scontrol" else None,
            banner=BANNER,
        )
        assert (
            resolve_log_paths("55", scontrol).stdout
            == "/home/alice/proj/logs/train_55.out"
        )
        row = "55|55|/w/%x-%j.out|/w/%x-%j.err|/w|job|bob\n"
        sacct = _hybrid(
            lambda a: (row, "", 0) if a[0] == "sacct" and "StdOut" in a[-1] else None,
            banner=BANNER,
        )
        assert resolve_log_paths("55", sacct).stdout == "/w/job-55.out"


NO_VAL = "4294967294"


def _scontrol_record(jid: str, task: str, path: str, state: str = "RUNNING") -> str:
    return (
        f"JobId={jid} ArrayJobId=123 ArrayTaskId={task} JobName=arr\n"
        f"   UserId=alice(1000) GroupId=g(1)\n"
        f"   JobState={state} Reason=None Dependency=(null)\n"
        f"   WorkDir=/w\n   StdErr={path}\n   StdOut={path}\n"
    )


class TestArrayParentRecords:
    """A record of several tasks never names a log (pending ``%a``)."""

    @pytest.mark.parametrize(
        "pending_path", [f"/w/slurm-123_{NO_VAL}.out", "/w/slurm-%A_%a.out"]
    )
    def test_parent_id_uses_the_lowest_started_task(self, pending_path):
        out = "".join(
            [
                _scontrol_record("123", "3-9", pending_path, "PENDING"),
                _scontrol_record("125", "2", "/w/slurm-123_2.out"),
                _scontrol_record("124", "1", "/w/slurm-123_1.out"),
            ]
        )
        loc = resolve_log_paths("123", FakeRunner((_is("scontrol"), out, 0)))
        assert (loc.source, loc.stdout) == ("scontrol", "/w/slurm-123_1.out")

    def test_reviewer_record_without_job_state(self):
        out = "".join(
            [
                _scontrol_record("123", "3-9", f"/w/slurm-123_{NO_VAL}.out").replace(
                    "   JobState=RUNNING Reason=None Dependency=(null)\n", ""
                ),
                _scontrol_record("125", "2", "/w/slurm-123_2.out"),
            ]
        )
        loc = resolve_log_paths("123", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/w/slurm-123_2.out"

    def test_task_pending_again_is_not_started(self):
        out = "".join(
            [
                _scontrol_record("124", "1", "/w/slurm-123_1.out", "PENDING"),
                _scontrol_record("125", "2", "/w/slurm-123_2.out"),
            ]
        )
        loc = resolve_log_paths("123", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/w/slurm-123_2.out"

    def test_no_started_task_says_which_id_to_use(self):
        out = _scontrol_record("123", "3-9", "/w/slurm-%A_%a.out", "PENDING")
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("123", FakeRunner((_is("scontrol"), out, 0)))
        tried = " | ".join(ei.value.tried)
        assert "3-9" in tried and "123_<task>" in tried

    def test_pending_task_record_is_not_used_for_that_task(self):
        out = _scontrol_record("123", "3-9", f"/w/slurm-123_{NO_VAL}.out", "PENDING")
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("123_4", FakeRunner((_is("scontrol"), out, 0)))

    def test_squeue_rows(self):
        from srunx.slurm.logs import _SQUEUE_SEP

        def row(*fields: str) -> str:
            return "".join(f + _SQUEUE_SEP for f in fields) + "\n"

        out = (
            "Welcome\n"
            + row(
                "123",
                "123",
                "3-9",
                "PD",
                "alice",
                "arr",
                "/w",
                f"/w/slurm-123_{NO_VAL}.out",
                "/w/e",
            )
            + row(
                "125",
                "123",
                "2",
                "R",
                "alice",
                "arr",
                "/w",
                "/w/slurm-123_2.out",
                "/w/slurm-123_2.out",
            )
            + row(
                "124",
                "123",
                "1",
                "R",
                "alice",
                "arr",
                "/w",
                "/w/slurm-%A_%a.out",
                "/w/slurm-%A_%a.out",
            )
        )
        run = FakeRunner((_is("squeue"), out, 0))
        loc = resolve_log_paths("123", run)
        assert (loc.source, loc.stdout) == ("squeue", "/w/slurm-123_1.out")
        (squeue,) = [c for c in run.calls if c[0] == "squeue"]
        assert squeue.count("-O") == 1  # one call: rows cannot mix

    def test_sacct_range_row_is_skipped(self):
        rows = (
            "123_[3-9]|123|/w/slurm-%A_%a.out||/w|arr|bob\n"
            "123_2|125|/w/slurm-%A_%a.out||/w|arr|bob\n"
            "123_1|124|/w/slurm-%A_%a.out||/w|arr|bob\n"
        )
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], rows, 0))
        assert resolve_log_paths("123", run).stdout == "/w/slurm-123_1.out"


class TestFallbackNames:
    def test_array_task_keeps_its_own_name_when_the_raw_id_is_known(
        self, tmp_path, monkeypatch
    ):
        from srunx.slurm.logs import SearchDir

        home, wd = tmp_path / "home", tmp_path / "wd"
        (home / "logs").mkdir(parents=True)
        wd.mkdir()
        (home / "logs" / "slurm-123_4.out").write_text("task four\n")
        monkeypatch.setenv("HOME", str(home))
        old_slurm = f"123_4|124|{wd}|arr|bob\n"  # no StdOut / StdErr fields
        run = _hybrid(
            lambda a: (
                (old_slurm, "", 0)
                if a[0] == "sacct" and "StdOut" not in a[-1]
                else None
            )
        )
        loc = resolve_log_paths("123_4", run, search_dirs=[SearchDir("~", 3)])
        assert (loc.source, loc.stdout) == ("pattern", f"{home}/logs/slurm-123_4.out")

    def test_named_match_wins_over_a_newer_wildcard_match(self, tmp_path):
        old, new = tmp_path / "old_123.log", tmp_path / "new_123.log"
        old.write_text("o")
        new.write_text("n")
        os.utime(old, (1_000_000, 1_000_000))
        loc = resolve_log_paths(
            "123", _hybrid(), job_name="old", search_dirs=[str(tmp_path)]
        )
        assert loc.stdout == str(old)

    def test_named_match_in_a_later_dir_wins(self, tmp_path):
        first, second = tmp_path / "a", tmp_path / "b"
        first.mkdir()
        second.mkdir()
        (first / "other_123.log").write_text("x")
        (second / "train_123.log").write_text("y")
        loc = resolve_log_paths(
            "123", _hybrid(), job_name="train", search_dirs=[str(first), str(second)]
        )
        assert loc.stdout == str(second / "train_123.log")

    def test_wildcard_match_without_a_name(self, tmp_path):
        (tmp_path / "other_123.log").write_text("x")
        loc = resolve_log_paths("123", _hybrid(), search_dirs=[str(tmp_path)])
        assert loc.stdout == str(tmp_path / "other_123.log")


class TestShrunkFile:
    """A follow read past the end of a rewritten file starts over (tail -f)."""

    @pytest.mark.parametrize("local", [False, True])
    def test_read_restarts_from_zero(self, tmp_path, local):
        from srunx.slurm.logs import read_log

        f = tmp_path / "requeued.out"
        f.write_text("A" * 100)
        run = _hybrid(banner=BANNER)
        r = read_log(str(f), run, max_bytes=1 << 40, local=local)
        assert (r.next_offset, r.reset) == (100, False)
        f.write_text("restart 1\nrestart 2\n")
        r = read_log(str(f), run, offset=r.next_offset, max_bytes=1 << 40, local=local)
        assert (r.content, r.next_offset, r.reset) == (
            "restart 1\nrestart 2\n",
            20,
            True,
        )
        with f.open("a") as fh:
            fh.write("restart 3\n")
        r = read_log(str(f), run, offset=r.next_offset, max_bytes=1 << 40, local=local)
        assert (r.content, r.reset) == ("restart 3\n", False)

    def test_job_logs_report_the_restart(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        f = tmp_path / "o.out"
        f.write_text("new\n")
        chunk = read_job_logs(
            "55", _never, local=True, stdout_offset=50, location=_located(str(f), None)
        )
        assert (chunk.stdout, chunk.stdout_offset, chunk.restarted) == (
            "new\n",
            4,
            True,
        )
        chunk = read_job_logs(
            "55", _never, local=True, stdout_offset=4, location=_located(str(f), None)
        )
        assert chunk.restarted is False


# --- review fixes, round 2 (#272) -----------------------------------------

# A login shell runs every command srunx sends over SSH. csh / tcsh cannot carry
# a newline through quotes and expand "!x" as a history event even in -c mode,
# so no command may contain either; data travels in an escaped form.
_HOSTILE_DIR = "/w/we ird!x/a\\b/é"
_HOSTILE_PATH = "/w/odd!name\\n\nx'q'.out"
_HISTORY_BANG = r"!\S"


def _as_sent(argv: Sequence[str]) -> str:
    """The string a login shell receives for *argv* (see execute_slurm_command)."""
    import shlex

    inner = '{ export PATH=/opt/slurm/bin:"$PATH" || true; } && ' + shlex.join(argv)
    return "bash -l -c " + shlex.quote("true && " + inner)


class TestCshLoginShell:
    def test_scripts_are_one_line_without_history_events(self):
        import re

        from srunx.slurm.logs import _FIND_SCRIPT, _HOME_SCRIPT, _READ_SCRIPT

        for script in (_FIND_SCRIPT, _HOME_SCRIPT, _READ_SCRIPT):
            assert "\n" not in script
            assert re.search(_HISTORY_BANG, script) is None

    def test_no_command_carries_a_newline_or_history_event(self):
        import re

        from srunx.slurm.logs import LogUnreadableError, SearchDir, read_log

        calls: list[list[str]] = []

        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            calls.append(list(argv))
            if argv[0] == "scontrol":
                return f"JobId=55 JobName=j\n   WorkDir={_HOSTILE_DIR}\n", "", 0
            return "", "", 1

        dirs = [SearchDir(_HOSTILE_DIR, 2), SearchDir("/l/new\nline!dir"), "~"]
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run, job_name="train", search_dirs=dirs)
        for kwargs in ({}, {"tail_lines": 3}, {"owned": True}, {"offset": 5}):
            with pytest.raises(LogUnreadableError):
                read_log(_HOSTILE_PATH, run, **kwargs)
        assert {c[0] for c in calls} == {"scontrol", "squeue", "sacct", "sh"}
        assert len([c for c in calls if c[0] == "sh"]) == 8
        for argv in calls:
            sent = _as_sent(argv)
            assert "\n" not in sent
            assert re.search(_HISTORY_BANG, sent) is None
            assert sent.isascii()

    @staticmethod
    def _runner(shell: str):
        """Run file commands the way *shell* would see them.

        ``tcsh``: as the login shell paramiko hands the command to (the inner
        bash skips profiles). ``dash``: as the ``sh`` running srunx's scripts,
        the POSIX shell of most Linux clusters.
        """
        import shlex
        import subprocess

        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            if shell == "tcsh":
                inner = "bash --noprofile --norc -c " + shlex.quote(shlex.join(argv))
                cmd = ["/bin/tcsh", "-f", "-c", inner]
            else:
                cmd = ["/bin/dash" if argv[0] == "sh" else argv[0], *argv[1:]]
            p = subprocess.Popen(
                cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            out, err = p.communicate()
            return out, err, p.returncode

        return run

    @pytest.mark.parametrize("shell", ["tcsh", "dash"])
    def test_reads_and_searches_work(self, tmp_path, monkeypatch, shell):
        from srunx.slurm.logs import SearchDir, _home_dir, read_log

        if not os.path.exists(f"/bin/{shell}"):
            pytest.skip(f"/bin/{shell} is not installed")
        files = self._runner(shell)
        weird = tmp_path / "wé ird!dir"
        weird.mkdir()
        (weird / "slurm-55.out").write_text("hello\n")
        (weird / "x_55.err").write_text("oops\n")
        odd = tmp_path / "odd!name\\n\nx'q'.out"
        odd.write_text("one\ntwo\n")
        home = tmp_path / "home"
        home.mkdir()
        monkeypatch.setenv("HOME", str(home))

        assert read_log(str(odd), files).content == "one\ntwo\n"
        assert read_log(str(odd), files, offset=4).content == "two\n"
        assert read_log(str(odd), files, tail_lines=1).content == "two\n"
        out = str(weird / "slurm-55.out")
        assert read_log(out, files, owned=True).content == "hello\n"
        assert _home_dir(files) == str(home)

        def slurm(argv: Sequence[str]) -> tuple[str, str, int]:
            if argv[0] == "scontrol":
                return f"JobId=55 JobName=j\n   WorkDir={weird}\n", "", 0
            if argv[0] in {"squeue", "sacct"}:
                return "", "", 1
            return files(argv)

        loc = resolve_log_paths("55", slurm)
        assert (loc.source, loc.stdout, loc.stderr) == (
            "workdir",
            out,
            str(weird / "x_55.err"),
        )

        def no_slurm(argv: Sequence[str]) -> tuple[str, str, int]:
            return files(argv) if argv[0] == "sh" else ("", "", 1)

        loc = resolve_log_paths("55", no_slurm, search_dirs=[SearchDir(str(weird))])
        assert (loc.source, loc.stdout) == ("pattern", out)


def _root_owned_file() -> str:
    path = "/etc/passwd"
    if not os.path.isfile(path) or os.stat(path).st_uid == os.geteuid():
        pytest.skip("needs a readable file owned by another user")
    return path


class TestReadTimeOwnership:
    """A path a search found is re-checked when it is read (cached or not)."""

    @pytest.mark.parametrize("local", [False, True])
    def test_symlink_is_refused(self, tmp_path, local):
        from srunx.slurm.logs import LogUnreadableError, read_log

        mine = tmp_path / "secret"
        mine.write_text("secret\n")
        link = tmp_path / "x_55.log"
        link.symlink_to(mine)
        for kwargs in ({}, {"tail_lines": 5}):
            with pytest.raises(LogUnreadableError, match="regular file|symlink"):
                read_log(str(link), _local_runner(), owned=True, local=local, **kwargs)

    @pytest.mark.parametrize("local", [False, True])
    def test_another_users_file_is_refused(self, local):
        from srunx.slurm.logs import LogUnreadableError, read_log

        path = _root_owned_file()
        assert read_log(path, _local_runner(), max_bytes=10, local=local).content
        with pytest.raises(LogUnreadableError, match="owned by you"):
            read_log(path, _local_runner(), owned=True, local=local)

    @pytest.mark.parametrize("local", [False, True])
    def test_fifo_is_refused_without_blocking(self, tmp_path, local):
        from srunx.slurm.logs import LogUnreadableError, read_log

        fifo = tmp_path / "x_55.log"
        os.mkfifo(fifo)
        with pytest.raises(LogUnreadableError, match="regular file"):
            read_log(str(fifo), _local_runner(), owned=True, local=local)

    def test_local_fifo_from_slurm_does_not_block(self, tmp_path):
        from srunx.slurm.logs import read_log

        fifo = tmp_path / "o.out"
        os.mkfifo(fifo)
        assert read_log(str(fifo), _never, local=True).content == ""

    @pytest.mark.parametrize("local", [False, True])
    def test_searched_location_fails_as_a_whole(self, tmp_path, local):
        from srunx.slurm.logs import LogLocation, LogUnreadableError, read_job_logs

        out = tmp_path / "x_55.log"
        out.write_text("ok\n")
        err = tmp_path / "x_55.err"
        err.symlink_to(out)
        for source in ("workdir", "pattern"):
            loc = LogLocation(str(out), str(err), source, None)
            with pytest.raises(LogUnreadableError):
                read_job_logs("55", _local_runner(), local=local, location=loc)
        # Paths Slurm reported are not owner-checked; one bad stream is skipped.
        loc = LogLocation(str(out), str(tmp_path / "missing.err"), "scontrol", None)
        chunk = read_job_logs("55", _local_runner(), local=local, location=loc)
        assert chunk.stdout == "ok\n"

    @pytest.mark.parametrize("local", [False, True])
    def test_cached_path_replaced_by_a_symlink_is_dropped(self, tmp_path, local):
        from srunx.slurm.logs import LocationCache, read_job_logs

        log = tmp_path / "x_55.log"
        log.write_text("first\n")
        cache = LocationCache()
        calls: list[list[str]] = []
        run = _hybrid(calls=calls)
        dirs = [str(tmp_path)]
        chunk = read_job_logs("55", run, local=local, search_dirs=dirs, cache=cache)
        assert (chunk.stdout, chunk.location.source) == ("first\n", "pattern")
        assert cache.get("55") is not None

        elsewhere = tmp_path / "elsewhere"
        elsewhere.write_text("first\nsecret\n")
        log.unlink()
        log.symlink_to(elsewhere)
        with pytest.raises(LogNotFoundError):
            read_job_logs(
                "55",
                run,
                local=local,
                search_dirs=dirs,
                cache=cache,
                stdout_offset=chunk.stdout_offset,
            )
        assert cache.get("55") is None


class TestNamePrecedencePerStream:
    def test_named_stdout_keeps_the_stderr_match(self, tmp_path):
        (tmp_path / "train_55.log").write_text("o")
        (tmp_path / "slurm-55.err").write_text("e")
        loc = resolve_log_paths(
            "55", _hybrid(), job_name="train", search_dirs=[str(tmp_path)]
        )
        assert (loc.stdout, loc.stderr) == (
            str(tmp_path / "train_55.log"),
            str(tmp_path / "slurm-55.err"),
        )

    def test_named_stdout_wins_over_a_newer_one(self, tmp_path):
        named, other = tmp_path / "train_55.log", tmp_path / "slurm-55.out"
        named.write_text("o")
        other.write_text("x")
        os.utime(named, (1_000_000, 1_000_000))
        (tmp_path / "slurm-55.err").write_text("e")
        loc = resolve_log_paths(
            "55", _hybrid(), job_name="train", search_dirs=[str(tmp_path)]
        )
        assert (loc.stdout, loc.stderr) == (str(named), str(tmp_path / "slurm-55.err"))


class TestFileShrunkDuringTheRead:
    """A file cut while it was read is read again from the start."""

    @staticmethod
    def _truncating_runner(path, tmp_path, monkeypatch):
        """A runner whose first ``wc`` cuts *path* to ``abc`` after measuring it."""
        import shutil
        import subprocess

        bindir = tmp_path / "cutting-bin"
        bindir.mkdir()
        flag = tmp_path / "cut-done"
        wc = bindir / "wc"
        wc.write_text(
            f'#!/bin/sh\n{shutil.which("wc")} "$@"\n'
            f'if [ ! -e "{flag}" ]; then : > "{flag}"; printf abc > "{path}"; fi\n'
        )
        wc.chmod(0o755)
        monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")

        def run(argv):
            p = subprocess.Popen(
                list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            out, err = p.communicate()
            return out, err, p.returncode

        return run

    @pytest.mark.parametrize("offset", [0, 10])
    def test_short_read_restarts(self, tmp_path, monkeypatch, offset):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("x" * 100)
        run = self._truncating_runner(f, tmp_path, monkeypatch)
        r = read_log(str(f), run, offset=offset, max_bytes=1 << 20)
        assert (r.content, r.next_offset, r.size, r.reset) == ("abc", 3, 3, True)

    @pytest.mark.parametrize("offset", [0, 10])
    def test_local_short_read_restarts(self, tmp_path, monkeypatch, offset):
        from types import SimpleNamespace

        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        real = os.fstat
        sizes = iter([100])  # measured before the file was cut to 3 bytes

        def fstat(fd):
            st = real(fd)
            size = next(sizes, st.st_size)
            return SimpleNamespace(st_size=size, st_mode=st.st_mode, st_uid=st.st_uid)

        monkeypatch.setattr("srunx.slurm.logs.os.fstat", fstat)
        r = read_log(str(f), _never, local=True, offset=offset, max_bytes=1 << 20)
        assert (r.content, r.next_offset, r.size, r.reset) == ("abc", 3, 3, True)

    # A tail read (``last_n``, the first poll of --follow) cut the same way:
    # its offset must not stay at the old size, or the first bytes of the new
    # log are skipped once it grows past it.

    @pytest.mark.parametrize("cap", [1 << 20, 10])
    def test_tail_read_restarts(self, tmp_path, monkeypatch, cap):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("x" * 100)
        run = self._truncating_runner(f, tmp_path, monkeypatch)
        r = read_log(str(f), run, tail_lines=5, max_bytes=cap)
        assert (r.content, r.next_offset, r.size, r.reset) == ("abc", 3, 3, True)

    def test_tail_lines_and_job_logs_report_the_restart(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import read_job_logs, read_tail_lines

        f = tmp_path / "a.out"
        f.write_text("x" * 100)
        run = self._truncating_runner(f, tmp_path, monkeypatch)
        r = read_tail_lines(str(f), run, 5, local=False)
        assert (r.content, r.next_offset, r.reset) == ("abc", 3, True)

        f.write_text("y" * 100)
        (tmp_path / "cut-done").unlink()
        loc = _located(str(f), None)
        chunk = read_job_logs("55", run, local=False, last_n=5, location=loc)
        assert (chunk.stdout, chunk.stdout_offset, chunk.restarted) == ("abc", 3, True)

    @pytest.mark.parametrize("cap", [1 << 20, 10])
    def test_local_tail_read_restarts(self, tmp_path, monkeypatch, cap):
        from types import SimpleNamespace

        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        real = os.fstat
        sizes = iter([100])  # measured before the file was cut to 3 bytes

        def fstat(fd):
            st = real(fd)
            size = next(sizes, st.st_size)
            return SimpleNamespace(st_size=size, st_mode=st.st_mode, st_uid=st.st_uid)

        monkeypatch.setattr("srunx.slurm.logs.os.fstat", fstat)
        r = read_log(str(f), _never, local=True, tail_lines=5, max_bytes=cap)
        assert (r.content, r.next_offset, r.size, r.reset) == ("abc", 3, 3, True)

    # Cut again while it was read the second time: nothing was read from a
    # known start, so the next read starts over at 0 (as over SSH). An offset
    # left at the second window's start (70 below) skips the new log's first
    # bytes once it grows past it.

    @pytest.mark.parametrize("cap", [1 << 20, 10])
    @pytest.mark.parametrize("tail_lines", [None, 5])
    def test_local_read_cut_twice_starts_over(
        self, tmp_path, monkeypatch, cap, tail_lines
    ):
        from types import SimpleNamespace

        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        real = os.fstat
        sizes = iter([100, 80])  # measured before each cut; the file has 3 bytes

        def fstat(fd):
            st = real(fd)
            size = next(sizes, st.st_size)
            return SimpleNamespace(st_size=size, st_mode=st.st_mode, st_uid=st.st_uid)

        monkeypatch.setattr("srunx.slurm.logs.os.fstat", fstat)
        r = read_log(str(f), _never, local=True, tail_lines=tail_lines, max_bytes=cap)
        assert (r.content, r.next_offset, r.truncated, r.size, r.reset) == (
            "",
            0,
            True,
            3,
            True,
        )


class TestLogCutToEmpty:
    """An empty log behind a forward offset was rewritten, on both transports."""

    @pytest.mark.parametrize("local", [True, False])
    def test_offset_past_an_empty_log_restarts(self, tmp_path, local):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("")
        r = read_log(str(f), _local_runner(), offset=10, local=local)
        assert (r.content, r.next_offset, r.size, r.reset) == ("", 0, 0, True)

    @pytest.mark.parametrize("local", [True, False])
    @pytest.mark.parametrize("tail_lines", [None, 5])
    def test_empty_log_from_its_start_is_not_a_restart(
        self, tmp_path, local, tail_lines
    ):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("")
        r = read_log(str(f), _local_runner(), tail_lines=tail_lines, local=local)
        assert (r.content, r.next_offset, r.size, r.reset) == ("", 0, 0, False)

    def test_local_follow_reports_the_restart(self, tmp_path):
        from srunx.slurm.logs import read_job_logs

        f = tmp_path / "a.out"
        f.write_text("")
        loc = _located(str(f), None)
        chunk = read_job_logs("55", _never, local=True, stdout_offset=10, location=loc)
        assert (chunk.stdout, chunk.stdout_offset, chunk.restarted) == ("", 0, True)


class TestSlurmAnswersAfterUnfinishedLoginOutput:
    """Login output without a final newline glues to the first answer line."""

    PREFIX = "\x1b]0;login-node\x07"
    ROW = {
        "JobID": "77",
        "JobIDRaw": "77",
        "StdOut": "/home/a/out-77.log",
        "StdErr": "/home/a/err-77.log",
        "WorkDir": "/home/a/w",
        "JobName": "job",
        "User": "a",
    }

    @classmethod
    def _sacct(cls, prefix: str, rows: list[dict[str, str]]):
        """sacct answering *rows* in the field order it was asked for."""

        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            if argv[0] != "sacct":
                return prefix, "", 1
            fields = argv[-1].split(",")
            lines = ["|".join(row[f] for f in fields) for row in rows]
            return prefix + "\n".join(lines) + "\n", "", 0

        return run

    def test_sacct_row_answers_without_login_output(self):
        loc = resolve_log_paths("77", self._sacct("", [self.ROW]))
        assert (loc.source, loc.stdout, loc.stderr) == (
            "sacct",
            "/home/a/out-77.log",
            "/home/a/err-77.log",
        )

    def test_glued_sacct_row_is_dropped_not_misread(self):
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("77", self._sacct(self.PREFIX, [self.ROW]))
        assert "sacct: no record or command unavailable" in ei.value.tried

    def test_rows_after_the_glued_one_are_used(self):
        rows = [
            {**self.ROW, "JobID": "123_1", "JobIDRaw": "124", "StdOut": "/w/t1.out"},
            {**self.ROW, "JobID": "123_2", "JobIDRaw": "125", "StdOut": "/w/t2.out"},
        ]
        loc = resolve_log_paths("123", self._sacct(self.PREFIX, rows))
        assert (loc.source, loc.stdout) == ("sacct", "/w/t2.out")

    def test_glued_scontrol_record_is_dropped(self):
        run = FakeRunner((_is("scontrol"), self.PREFIX + SCONTROL_PLAIN, 0))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("55", run)
        assert ei.value.tried[0] == "scontrol: no record or command unavailable"


class TestUndecodableNames:
    def test_name_that_is_not_utf8_is_skipped(self):
        """It can never be read back under that name (decoded with errors=replace)."""

        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            if not _is_find(argv):
                return "", "", 1
            lines = [argv[4], "/w/x�_55.log", "/w/slurm-55.out"]
            return "\n".join(lines) + "\n", "", 0

        loc = resolve_log_paths("55", run, search_dirs=["/w"])
        assert (loc.stdout, loc.stderr) == ("/w/slurm-55.out", None)


class TestNamedFileDirectory:
    """With --name, the other stream comes only from the named file's directory."""

    def test_stderr_from_another_search_directory_is_not_paired(self, tmp_path):
        logdir, home = tmp_path / "logdir", tmp_path / "home"
        logdir.mkdir()
        home.mkdir()
        (logdir / "slurm-55.err").write_text("other job 55\n")
        (home / "train_55.log").write_text("mine\n")
        loc = resolve_log_paths(
            "55", _hybrid(), job_name="train", search_dirs=[str(logdir), str(home)]
        )
        assert (loc.stdout, loc.stderr) == (str(home / "train_55.log"), None)

    def test_stderr_from_another_subdirectory_is_not_paired(self, tmp_path):
        from srunx.slurm.logs import SearchDir

        (tmp_path / "a").mkdir()
        (tmp_path / "b").mkdir()
        (tmp_path / "a" / "train_55.log").write_text("mine\n")
        (tmp_path / "b" / "slurm-55.err").write_text("other\n")
        loc = resolve_log_paths(
            "55", _hybrid(), job_name="train", search_dirs=[SearchDir(str(tmp_path), 2)]
        )
        assert (loc.stdout, loc.stderr) == (str(tmp_path / "a" / "train_55.log"), None)


class TestLoginOutputWithoutNewline:
    PREFIX = "\x1b]0;login-node\x07"  # a terminal-title escape, no newline

    def test_read_home_and_searches(self, tmp_path, monkeypatch):
        from srunx.slurm.logs import SearchDir, _home_dir, read_log

        f = tmp_path / "slurm-55.out"
        f.write_text("hello\n")
        run = _hybrid(banner=self.PREFIX)
        r = read_log(str(f), run, offset=0, max_bytes=99)
        assert (r.content, r.next_offset) == ("hello\n", 6)
        assert read_log(str(f), run, tail_lines=1).content == "hello\n"
        monkeypatch.setenv("HOME", str(tmp_path))
        assert _home_dir(run) == str(tmp_path)
        loc = resolve_log_paths("55", run, search_dirs=[SearchDir("~")])
        assert loc.stdout == str(f)
        # The WorkDir search (SLURM's own answers are not wrapped in markers).
        sacct = f"55|55|{tmp_path}|job|bob\n"

        def workdir_run(argv: Sequence[str]) -> tuple[str, str, int]:
            if argv[0] == "sacct" and "StdOut" not in argv[-1]:
                return sacct, "", 0
            return run(argv)

        assert resolve_log_paths("55", workdir_run).source == "workdir"


class TestPendingTaskEndsTheLookup:
    PENDING = (
        "JobId=123 ArrayJobId=123 ArrayTaskId=3-9 JobName=arr\n"
        "   UserId=alice(1000) GroupId=g(1)\n"
        "   JobState=PENDING Reason=Resources\n"
        "   WorkDir=/w\n"
        f"   StdErr=/w/slurm-123_{NO_VAL}.out\n"
        f"   StdOut=/w/slurm-123_{NO_VAL}.out\n"
    )

    def test_scontrol_pending_range(self):
        from srunx.slurm.logs import default_search_dirs

        run = FakeRunner((_is("scontrol"), self.PENDING, 0))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("123_4", run, search_dirs=default_search_dirs("ssh"))
        assert ei.value.tried == ("scontrol: task 123_4 has not started",)
        assert [c[0] for c in run.calls] == ["scontrol"]

    @pytest.mark.parametrize("task", ["[3-9]", "1,3-9%2", "[1,4,9]"])
    def test_squeue_pending_row(self, task):
        run = FakeRunner(
            _squeue(
                {
                    "JobID": "123",
                    "ArrayJobID": "123",
                    "ArrayTaskID": task,
                    "StateCompact": "PD",
                    "StdOut": "/w/slurm-%A_%a.out",
                }
            )
        )
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("123_4", run, search_dirs=["/l"])
        assert ei.value.tried[-1] == "squeue: task 123_4 has not started"
        assert "sacct" not in {c[0] for c in run.calls}

    def test_sacct_pending_row(self):
        row = "123_[3-9]|123|/w/slurm-%A_%a.out||/w|arr|bob\n"
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], row, 0))
        with pytest.raises(LogNotFoundError) as ei:
            resolve_log_paths("123_4", run, search_dirs=["/l"])
        assert ei.value.tried[-1] == "sacct: task 123_4 has not started"
        assert not _finds(run.calls)

    @pytest.mark.parametrize("task", ["5-9", "1-3", "0x1F", "1-9:2"])
    def test_range_without_the_task_keeps_looking(self, task):
        out = self.PENDING.replace("ArrayTaskId=3-9", f"ArrayTaskId={task}")
        run = FakeRunner((_is("scontrol"), out, 0), _found("/l/slurm-123_4.out"))
        loc = resolve_log_paths("123_4", run, search_dirs=["/l"])
        assert (loc.source, loc.stdout) == ("pattern", "/l/slurm-123_4.out")


class TestHugeOffsets:
    @pytest.mark.parametrize("local", [False, True])
    def test_offset_beyond_any_file_reads_from_the_start(self, tmp_path, local):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        for offset in (2**63 - 1, 2**63, 2**64 + 5):
            r = read_log(str(f), _local_runner(), offset=offset, local=local)
            assert (r.content, r.next_offset, r.reset) == ("abc", 3, True)

    @pytest.mark.parametrize("local", [False, True])
    def test_huge_byte_caps(self, tmp_path, local):
        import sys

        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("a\nb\n")
        for cap in (sys.maxsize, 2**64):
            r = read_log(str(f), _local_runner(), max_bytes=cap, local=local)
            assert (r.content, r.next_offset) == ("a\nb\n", 4)
            r = read_log(
                str(f), _local_runner(), max_bytes=cap, tail_lines=1, local=local
            )
            assert r.content == "b\n"
