"""The (season_year, league_type_code) uniqueness migrations.

The constraint is the recurrence guard for the 2026-12-17 dedupe: without it,
writers that resolve a season by different id conventions drift apart again.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SQLITE_MIGRATION = ROOT / "migrations/sqlite/074_kbo_seasons_year_code_unique.sql"
POSTGRES_MIGRATION = ROOT / "migrations/postgresql/073_kbo_seasons_year_code_unique.sql"


def _create_table(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE kbo_seasons (
            season_id INTEGER PRIMARY KEY,
            season_year INTEGER NOT NULL,
            league_type_code INTEGER NOT NULL,
            league_type_name TEXT NOT NULL
        )
        """,
    )


def _execute(connection: sqlite3.Connection) -> None:
    connection.executescript(SQLITE_MIGRATION.read_text(encoding="utf-8"))


def test_sqlite_migration_rejects_a_second_row_for_one_season() -> None:
    with sqlite3.connect(":memory:") as connection:
        _create_table(connection)
        connection.execute("INSERT INTO kbo_seasons VALUES (19820, 1982, 0, '정규시즌')")

        _execute(connection)

        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("INSERT INTO kbo_seasons VALUES (198200, 1982, 0, '정규시즌')")


def test_sqlite_migration_keeps_rows_and_other_pairs() -> None:
    with sqlite3.connect(":memory:") as connection:
        _create_table(connection)
        connection.execute("INSERT INTO kbo_seasons VALUES (19820, 1982, 0, '정규시즌')")

        _execute(connection)

        assert connection.execute("SELECT season_id FROM kbo_seasons").fetchall() == [(19820,)]
        connection.execute("INSERT INTO kbo_seasons VALUES (19821, 1982, 1, '시범경기')")
        assert connection.execute("SELECT COUNT(*) FROM kbo_seasons").fetchone() == (2,)


def test_sqlite_migration_is_rerunnable() -> None:
    with sqlite3.connect(":memory:") as connection:
        _create_table(connection)
        _execute(connection)
        _execute(connection)

        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("INSERT INTO kbo_seasons VALUES (1, 2025, 0, '정규시즌')")
            connection.execute("INSERT INTO kbo_seasons VALUES (2, 2025, 0, '정규시즌')")


def _postgres_code() -> str:
    """The migration without its ``--`` comment lines."""
    lines = POSTGRES_MIGRATION.read_text(encoding="utf-8").splitlines()
    return "\n".join(line for line in lines if not line.strip().startswith("--"))


def test_postgres_migration_declares_the_constraint_on_the_natural_key() -> None:
    code = _postgres_code()
    assert "uq_kbo_seasons_year_code" in code
    assert "UNIQUE (season_year, league_type_code)" in code


def test_postgres_migration_can_run_over_a_create_all_schema() -> None:
    """``init_db`` may already have created the constraint from the model."""
    assert "DROP CONSTRAINT IF EXISTS uq_kbo_seasons_year_code" in _postgres_code()


def test_postgres_migration_does_not_delete_the_evidence():
    """Row removal needs reference reassignment, so it belongs to the dedupe tool."""
    assert "DELETE" not in _postgres_code().upper()
