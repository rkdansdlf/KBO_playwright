"""The player_id audit triggers record a change with its author."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from src.db.sql_statements import split_sql_statements

ROOT = Path(__file__).resolve().parents[2]
SQLITE_MIGRATION = ROOT / "migrations/sqlite/075_audit_player_id_changes.sql"
POSTGRES_MIGRATION = ROOT / "migrations/postgresql/074_audit_player_id_changes.sql"

SCHEMA = """
CREATE TABLE game_batting_stats (id INTEGER PRIMARY KEY, game_id TEXT, player_id INTEGER, hits INTEGER);
CREATE TABLE game_pitching_stats (id INTEGER PRIMARY KEY, game_id TEXT, player_id INTEGER, strikeouts INTEGER);
CREATE TABLE correction_audit_trail (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    game_id TEXT,
    entity_type TEXT NOT NULL,
    entity_id TEXT,
    field_name TEXT NOT NULL,
    raw_value TEXT,
    raw_source TEXT NOT NULL,
    corrected_value TEXT,
    corrected_source TEXT NOT NULL,
    correction_reason TEXT NOT NULL,
    confidence REAL NOT NULL,
    extra_metadata JSON,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
);
"""


def _connection() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    connection.executescript(SCHEMA)
    connection.executescript(SQLITE_MIGRATION.read_text(encoding="utf-8"))
    return connection


def _audit_rows(connection: sqlite3.Connection) -> list[tuple]:
    return connection.execute(
        "SELECT entity_type, entity_id, raw_value, corrected_value FROM correction_audit_trail ORDER BY id"
    ).fetchall()


@pytest.mark.parametrize(
    ("table", "column"),
    [("game_batting_stats", "hits"), ("game_pitching_stats", "strikeouts")],
)
class TestPlayerIdChangesAreRecorded:
    """Both game stat tables carry the trigger."""

    def test_a_player_id_change_is_recorded(self, table: str, column: str) -> None:
        with _connection() as connection:
            connection.execute(f"INSERT INTO {table} (id, game_id, player_id, {column}) VALUES (1, 'G1', 10, 5)")
            connection.execute(f"UPDATE {table} SET player_id = 11 WHERE id = 1")
            assert _audit_rows(connection) == [(table, "1", "10", "11")]

    def test_a_null_rewrite_is_recorded_too(self, table: str, column: str) -> None:
        with _connection() as connection:
            connection.execute(f"INSERT INTO {table} (id, game_id, player_id, {column}) VALUES (1, 'G1', 10, 5)")
            connection.execute(f"UPDATE {table} SET player_id = NULL WHERE id = 1")
            assert _audit_rows(connection) == [(table, "1", "10", None)]

    def test_another_column_is_not_recorded(self, table: str, column: str) -> None:
        with _connection() as connection:
            connection.execute(f"INSERT INTO {table} (id, game_id, player_id, {column}) VALUES (1, 'G1', 10, 5)")
            connection.execute(f"UPDATE {table} SET {column} = 6 WHERE id = 1")
            assert _audit_rows(connection) == []

    def test_the_same_value_is_not_recorded(self, table: str, column: str) -> None:
        with _connection() as connection:
            connection.execute(f"INSERT INTO {table} (id, game_id, player_id, {column}) VALUES (1, 'G1', 10, 5)")
            connection.execute(f"UPDATE {table} SET player_id = 10 WHERE id = 1")
            assert _audit_rows(connection) == []


class TestPostgresMigration:
    """The PostgreSQL statement is idempotent and names its author."""

    def test_it_covers_both_tables_idempotently(self) -> None:
        sql = POSTGRES_MIGRATION.read_text(encoding="utf-8")
        assert sql.count("DROP TRIGGER IF EXISTS trg_audit_player_id_change") == 2
        assert sql.count("CREATE TRIGGER trg_audit_player_id_change") == 2
        assert "AFTER UPDATE OF player_id ON game_batting_stats" in sql
        assert "AFTER UPDATE OF player_id ON game_pitching_stats" in sql

    def test_the_reason_names_the_author(self) -> None:
        sql = POSTGRES_MIGRATION.read_text(encoding="utf-8")
        assert "current_user" in sql
        assert "application_name" in sql
        assert "INSERT INTO correction_audit_trail" in sql

    def test_it_only_records_an_actual_change(self) -> None:
        sql = POSTGRES_MIGRATION.read_text(encoding="utf-8")
        assert "NEW.player_id IS DISTINCT FROM OLD.player_id" in sql

    def test_the_runner_splits_it_into_whole_statements(self) -> None:
        """The function body must survive the migration runner's scanner."""
        statements = split_sql_statements(POSTGRES_MIGRATION.read_text(encoding="utf-8"))
        functions = [statement for statement in statements if "CREATE OR REPLACE FUNCTION" in statement]
        assert len(functions) == 1
        assert functions[0].rstrip().endswith("LANGUAGE plpgsql")
        assert "END;" in functions[0]
        assert sum("CREATE TRIGGER" in statement for statement in statements) == 2


if __name__ == "__main__":
    pytest.main([__file__, "-q"])
