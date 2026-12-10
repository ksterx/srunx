"""Tests for srunx.slurm.logs."""

from __future__ import annotations

from collections.abc import Callable, Sequence

import pytest

from srunx.slurm.logs import LogNotFoundError, resolve_log_paths


class FakeRunner:
    """Argv runner answering from a list of (predicate, stdout, exit code)."""

    def __init__(self, *rules: tuple[Callable[[Sequence[str]], bool], str, int]):
        self.rules = rules
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> tuple[str, str, int]:
        self.calls.append(list(argv))
        for pred, out, rc in self.rules:
            if pred(argv):
                return out, "", rc
        return "", "", 1


def _is(cmd: str) -> Callable[[Sequence[str]], bool]:
    return lambda argv: argv[0] == cmd


def _squeue_field(field: str) -> Callable[[Sequence[str]], bool]:
    return lambda argv: argv[0] == "squeue" and f"{field}:2048" in argv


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
            (_squeue_field("StdOut"), "/w/o.out\n", 0),
            (_squeue_field("StdErr"), "/w/o.err\n", 0),
        )
        loc = resolve_log_paths("55", run)
        assert (loc.source, loc.stdout, loc.stderr) == (
            "squeue",
            "/w/o.out",
            "/w/o.err",
        )

    def test_squeue_null_is_not_a_path(self):
        run = FakeRunner(
            (_squeue_field("StdOut"), "(null)\n", 0),
            (_squeue_field("StdErr"), "N/A\n", 0),
        )
        with pytest.raises(LogNotFoundError):
            resolve_log_paths("55", run)

    def test_sacct_with_stdout_fields(self):
        row = "/w/%x-%j.out|/w/%x-%j.err|/w|job|bob|55|55\n"
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], row, 0))
        loc = resolve_log_paths("55", run)
        assert loc.source == "sacct"
        assert loc.stdout == "/w/job-55.out"
        assert loc.stderr == "/w/job-55.err"

    def test_workdir_search_when_sacct_lacks_stdout(self):
        old_row = "/w|job|bob|55|55\n"
        run = FakeRunner(
            (lambda a: a[0] == "sacct" and a[-1].startswith("WorkDir"), old_row, 0),
            (_is("find"), "/w/slurm-55.out\n/w/x_55.err\n", 0),
        )
        loc = resolve_log_paths("55", run)
        assert loc.source == "workdir"
        assert loc.stdout == "/w/slurm-55.out"
        assert loc.stderr == "/w/x_55.err"
        find = next(c for c in run.calls if c[0] == "find")
        assert find[1] == "/w"

    def test_pattern_search_last(self):
        run = FakeRunner((_is("find"), "/logs/slurm-55.out\n", 0))
        loc = resolve_log_paths("55", run, search_dirs=["/logs", "relative"])
        assert loc.source == "pattern"
        assert loc.stdout == "/logs/slurm-55.out"
        finds = [c for c in run.calls if c[0] == "find"]
        assert [c[1] for c in finds] == ["/logs"]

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
        row = "/w/slurm-%A_%a.out||/w|arr|bob|123_4|124\n"
        run = FakeRunner((lambda a: a[0] == "sacct" and "StdOut" in a[-1], row, 0))
        loc = resolve_log_paths("123_4", run)
        assert loc.stdout == "/w/slurm-123_4.out"

    def test_requested_array_id_used_when_source_has_no_array_fields(self):
        out = SCONTROL_ARRAY.replace("ArrayJobId=123 ArrayTaskId=4 ", "")
        loc = resolve_log_paths("123_4", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/w/slurm-123_4.out"

    def test_unknown_own_id_leaves_j_untouched(self):
        out = "   StdOut=/w/%j.out\n   WorkDir=/w\n"
        loc = resolve_log_paths("123_4", FakeRunner((_is("scontrol"), out, 0)))
        assert loc.stdout == "/w/%j.out"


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

    def test_offset_past_eof_is_empty(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("abc")
        run, _ = self._runner()
        r = read_log(str(f), run, offset=50)
        assert (r.content, r.next_offset, r.truncated) == ("", 3, False)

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
        r = read_log(str(f), self._no_run, local=True, offset=50)
        assert (r.content, r.next_offset, r.truncated) == ("", 10, False)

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
    def _growing_runner(path, extra):
        import subprocess

        def run(argv):
            p = subprocess.Popen(
                list(argv),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            out, err = p.communicate()
            if argv[0] == "wc":
                with open(path, "a") as f:
                    f.write(extra)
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

    def test_remote_forward_read_stops_at_measured_size(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789")
        run = self._growing_runner(f, "ABCDE")
        r = read_log(str(f), run, max_bytes=100)
        assert (r.content, r.next_offset, r.size) == ("0123456789", 10, 10)
        r2 = read_log(str(f), run, offset=r.next_offset, max_bytes=100)
        assert r2.content == "ABCDE"

    def test_remote_tail_read_stops_at_measured_size(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("a\nb\nc\n")
        run = self._growing_runner(f, "d\ne\n")
        r = read_log(str(f), run, tail_lines=10)
        assert (r.content, r.next_offset) == ("a\nb\nc\n", 6)

    def test_remote_tail_window_with_byte_cap(self, tmp_path):
        from srunx.slurm.logs import read_log

        f = tmp_path / "a.out"
        f.write_text("0123456789")
        run = self._growing_runner(f, "ZZZ")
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
