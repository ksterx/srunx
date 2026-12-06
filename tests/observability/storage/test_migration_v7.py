"""Tests for the V7 migration: ``jobs.job_id`` becomes TEXT."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

import pytest

from srunx.observability.storage.connection import open_connection
from srunx.observability.storage.migrations import (
    MIGRATIONS,
    SCHEMA_V7,
    Migration,
    _apply_fk_off_migration,
    _apply_tx_migration,
    apply_migrations,
)


def _apply(conn: sqlite3.Connection, max_version: int) -> None:
    for mig in [m for m in MIGRATIONS if m.version <= max_version]:
        if mig.requires_fk_off:
            _apply_fk_off_migration(conn, mig)
        else:
            _apply_tx_migration(conn, mig)


def _insert_job(
    conn: sqlite3.Connection, job_id: int | str, scheduler_key: str = "local"
) -> int:
    transport = "local" if scheduler_key == "local" else "ssh"
    profile = None if scheduler_key == "local" else scheduler_key.split(":", 1)[1]
    cur = conn.execute(
        """
        INSERT INTO jobs (job_id, transport_type, profile_name, scheduler_key,
                          name, status, submitted_at, submission_source)
        VALUES (?, ?, ?, ?, 'j', 'PENDING', '2026-06-22T00:00:00Z', 'cli')
        """,
        (job_id, transport, profile, scheduler_key),
    )
    assert cur.lastrowid is not None
    return cur.lastrowid


def _v6_db(path: Path) -> sqlite3.Connection:
    conn = open_connection(path)
    _apply(conn, 6)
    return conn


class TestV7JobIdText:
    def test_v7_is_registered(self) -> None:
        v7 = next(m for m in MIGRATIONS if m.version == 7)
        assert v7.name == "v7_jobs_job_id_text"
        assert v7.requires_fk_off is True

    def test_values_become_decimal_strings(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 101)
            _insert_job(conn, 20)
            conn.commit()
            assert conn.execute("SELECT typeof(job_id) FROM jobs").fetchone()[0] == (
                "integer"
            )
            _apply(conn, 7)
            rows = conn.execute(
                "SELECT job_id, typeof(job_id) FROM jobs ORDER BY id"
            ).fetchall()
            assert [tuple(r) for r in rows] == [("101", "text"), ("20", "text")]
        finally:
            conn.close()

    def test_row_ids_and_fk_joins_preserved(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            run_id = conn.execute(
                "INSERT INTO workflow_runs (workflow_name, status, started_at, "
                "triggered_by) VALUES ('w', 'running', '2026-06-22T00:00:00Z', 'cli')"
            ).lastrowid
            _insert_job(conn, 5)
            row_id = _insert_job(conn, 7)
            conn.execute(
                "INSERT INTO workflow_run_jobs (workflow_run_id, jobs_row_id, "
                "job_name) VALUES (?, ?, 'a')",
                (run_id, row_id),
            )
            conn.execute(
                "INSERT INTO job_state_transitions (jobs_row_id, to_status, "
                "observed_at, source) VALUES (?, 'RUNNING', "
                "'2026-06-22T00:00:01Z', 'poller')",
                (row_id,),
            )
            conn.commit()
            _apply(conn, 7)
            assert (
                conn.execute("SELECT id FROM jobs WHERE job_id = '7'").fetchone()[0]
                == row_id
            )
            joined = conn.execute(
                "SELECT j.job_id FROM workflow_run_jobs w JOIN jobs j "
                "ON j.id = w.jobs_row_id"
            ).fetchone()
            assert joined[0] == "7"
            joined = conn.execute(
                "SELECT j.job_id FROM job_state_transitions t JOIN jobs j "
                "ON j.id = t.jobs_row_id"
            ).fetchone()
            assert joined[0] == "7"
        finally:
            conn.close()

    def test_array_id_coexists_with_mangled_int(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 1234)
            conn.commit()
            _apply(conn, 7)
            _insert_job(conn, "123_4")
            conn.commit()
            ids = {r[0] for r in conn.execute("SELECT job_id FROM jobs")}
            assert ids == {"1234", "123_4"}
            with pytest.raises(sqlite3.IntegrityError):
                _insert_job(conn, "123_4")
        finally:
            conn.close()

    def test_empty_job_id_rejected_after_v7(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _apply(conn, 7)
            with pytest.raises(sqlite3.IntegrityError):
                _insert_job(conn, "")
        finally:
            conn.close()

    def test_autoincrement_high_water_mark_preserved(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 1)
            highest = _insert_job(conn, 2)
            conn.commit()
            conn.execute("DELETE FROM jobs WHERE id = ?", (highest,))
            conn.commit()
            _apply(conn, 7)
            new_id = _insert_job(conn, 3)
            assert new_id > highest
        finally:
            conn.close()

    def test_empty_table_sequence_is_safe(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _apply(conn, 7)
            assert _insert_job(conn, "9") == 1
        finally:
            conn.close()

    def test_failure_mid_migration_rolls_back(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 55)
            conn.commit()
            broken = Migration(
                version=7,
                name="v7_jobs_job_id_text",
                sql=SCHEMA_V7 + "\nSELECT * FROM table_that_does_not_exist;\n",
                requires_fk_off=True,
            )
            with pytest.raises(sqlite3.OperationalError):
                _apply_fk_off_migration(conn, broken)
            cols = {r[1]: r[2] for r in conn.execute("PRAGMA table_info(jobs)")}
            assert cols["job_id"] == "INTEGER"
            assert conn.execute("SELECT job_id FROM jobs").fetchone()[0] == 55
            assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            names = {r[0] for r in conn.execute("SELECT name FROM schema_version")}
            assert "v7_jobs_job_id_text" not in names
            tmp = conn.execute(
                "SELECT name FROM sqlite_temp_master WHERE name = '_v7_seq'"
            ).fetchall()
            assert tmp == []
        finally:
            conn.close()

    def test_foreign_key_check_clean(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            run_id = conn.execute(
                "INSERT INTO workflow_runs (workflow_name, status, started_at, "
                "triggered_by) VALUES ('w', 'running', '2026-06-22T00:00:00Z', 'cli')"
            ).lastrowid
            row_id = _insert_job(conn, 7)
            conn.execute(
                "INSERT INTO workflow_run_jobs (workflow_run_id, jobs_row_id, "
                "job_name) VALUES (?, ?, 'a')",
                (run_id, row_id),
            )
            conn.commit()
            _apply(conn, 7)
            assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
            assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        finally:
            conn.close()

    @staticmethod
    def _insert_dangling_transition(conn: sqlite3.Connection) -> None:
        conn.execute(
            "INSERT INTO job_state_transitions (jobs_row_id, to_status, "
            "observed_at, source) VALUES (999, 'RUNNING', "
            "'2026-06-22T00:00:01Z', 'poller')"
        )

    def test_preexisting_dangling_reference_does_not_block_migration(
        self, tmp_path: Path
    ) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 5)
            conn.execute("PRAGMA foreign_keys = OFF")
            self._insert_dangling_transition(conn)
            conn.commit()
            conn.execute("PRAGMA foreign_keys = ON")
            before = conn.execute("PRAGMA foreign_key_check").fetchall()
            assert len(before) == 1

            v7 = next(m for m in MIGRATIONS if m.version == 7)
            assert _apply_fk_off_migration(conn, v7) is True

            cols = {r[1]: r[2] for r in conn.execute("PRAGMA table_info(jobs)")}
            assert cols["job_id"] == "TEXT"
            assert len(conn.execute("PRAGMA foreign_key_check").fetchall()) == 1
        finally:
            conn.close()

    def test_introduced_violation_rolls_back(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 5)
            conn.commit()
            bad = Migration(
                version=7,
                name="v7_jobs_job_id_text",
                sql=SCHEMA_V7
                + "\nINSERT INTO job_state_transitions (jobs_row_id, to_status, "
                "observed_at, source) VALUES (999, 'RUNNING', "
                "'2026-06-22T00:00:01Z', 'poller');\n",
                requires_fk_off=True,
            )
            with pytest.raises(sqlite3.IntegrityError):
                _apply_fk_off_migration(conn, bad)
            cols = {r[1]: r[2] for r in conn.execute("PRAGMA table_info(jobs)")}
            assert cols["job_id"] == "INTEGER"
            assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            names = {r[0] for r in conn.execute("SELECT name FROM schema_version")}
            assert "v7_jobs_job_id_text" not in names
        finally:
            conn.close()

    def test_concurrent_migration_is_safe(self, tmp_path: Path) -> None:
        path = tmp_path / "v.db"
        setup = _v6_db(path)
        _insert_job(setup, 11)
        setup.commit()
        setup.close()

        results: list[list[str]] = []
        errors: list[BaseException] = []
        barrier = threading.Barrier(2)

        def worker() -> None:
            conn = open_connection(path)
            try:
                barrier.wait()
                results.append(apply_migrations(conn))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                conn.close()

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == []
        assert sum("v7_jobs_job_id_text" in r for r in results) == 1
        conn = open_connection(path)
        try:
            assert conn.execute("SELECT job_id FROM jobs").fetchall()[0][0] == "11"
            count = conn.execute(
                "SELECT COUNT(*) FROM schema_version WHERE name = 'v7_jobs_job_id_text'"
            ).fetchone()[0]
            assert count == 1
        finally:
            conn.close()

    def test_reapply_is_noop(self, tmp_path: Path) -> None:
        conn = _v6_db(tmp_path / "v.db")
        try:
            _insert_job(conn, 3)
            conn.commit()
            assert "v7_jobs_job_id_text" in apply_migrations(conn)
            assert apply_migrations(conn) == []
            assert conn.execute("SELECT job_id FROM jobs").fetchone()[0] == "3"
        finally:
            conn.close()
