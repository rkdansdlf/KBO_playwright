"""Real-SQL regression tests for the guard's ``--notify`` recover path.

These run the CLI in a subprocess (no ``apply_incidents`` mock) so a real
SQLAlchemy session hits the SQLite file, as in the Docker entrypoint.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_guard(db_path: Path) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "DATABASE_URL": f"sqlite:///{db_path}", "ALERT_DRY_RUN": "1"}
    return subprocess.run(
        [sys.executable, "-m", "src.cli.sqlite_integrity_guard", "--action", "quarantine", "--notify", "--json"],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _assert_clean(result: subprocess.CompletedProcess[str]) -> None:
    combined = result.stdout + result.stderr
    assert result.returncode == 0, combined
    assert "no such table" not in combined
    assert "Incident wiring failed" not in combined
    assert "OperationalError" not in combined


def _tables(db_path: Path) -> set[str]:
    with sqlite3.connect(db_path) as connection:
        return {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def test_notify_on_missing_sqlite_file_is_clean_and_does_not_create_it(tmp_path: Path):
    db_path = tmp_path / "missing.db"

    result = _run_guard(db_path)

    _assert_clean(result)
    assert json.loads(result.stdout)["status"] == "missing"
    assert not db_path.exists()


def test_notify_on_empty_sqlite_file_is_clean(tmp_path: Path):
    db_path = tmp_path / "empty.db"
    db_path.touch()

    result = _run_guard(db_path)

    _assert_clean(result)
    assert json.loads(result.stdout)["status"] == "empty"


def test_notify_on_healthy_file_without_ledger_creates_only_ledger_table(tmp_path: Path):
    db_path = tmp_path / "legacy.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE crawl_runs (id INTEGER PRIMARY KEY)")

    result = _run_guard(db_path)

    _assert_clean(result)
    assert json.loads(result.stdout)["status"] == "ok"
    assert _tables(db_path) == {"crawl_runs", "notification_incidents"}
