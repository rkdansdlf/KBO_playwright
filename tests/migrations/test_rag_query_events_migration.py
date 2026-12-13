"""Migration tests for the L3 query ledger (sqlite 071, postgresql 070)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from src.models import RagQueryEvent

ROOT = Path(__file__).resolve().parents[2]
SQLITE_MIGRATION = ROOT / "migrations/sqlite/071_rag_query_events.sql"
POSTGRES_MIGRATION = ROOT / "migrations/postgresql/070_rag_query_events.sql"
SQLITE_VERSION_MIGRATION = ROOT / "migrations/sqlite/072_rag_query_event_versions.sql"
POSTGRES_VERSION_MIGRATION = ROOT / "migrations/postgresql/071_rag_query_event_versions.sql"
SQLITE_BREAKDOWN_MIGRATION = ROOT / "migrations/sqlite/073_rag_query_event_latency_breakdown.sql"
POSTGRES_BREAKDOWN_MIGRATION = ROOT / "migrations/postgresql/072_rag_query_event_latency_breakdown.sql"

EXPECTED_COLUMNS = {
    "id",
    "created_at",
    "query_hash",
    "query_chars",
    "route",
    "intent",
    "outcome",
    "source_table",
    "result_count",
    "structured_candidates",
    "fallback_used",
    "latency_ms",
}

EXPECTED_INDEXES = {
    "idx_rag_query_events_created_at",
    "idx_rag_query_events_outcome_created_at",
}

VERSION_COLUMNS = {
    "pipeline_version",
    "router_version",
    "classification_version",
    "embedding_model",
    "structured_sources_hash",
    "router_signals_hash",
    "retrieval_config_hash",
    "measurement_version",
}
VERSION_INDEXES = {"idx_rag_query_events_measurement_version"}
BREAKDOWN_COLUMNS = {"latency_breakdown"}


def test_sqlite_migration_creates_table_idempotently() -> None:
    sql = SQLITE_MIGRATION.read_text(encoding="utf-8")
    with sqlite3.connect(":memory:") as connection:
        connection.executescript(sql)
        connection.executescript(sql)

        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        columns = {row[1] for row in connection.execute("PRAGMA table_info(rag_query_events)")}
        indexes = {row[1] for row in connection.execute("PRAGMA index_list(rag_query_events)")}

    assert "rag_query_events" in tables
    assert columns >= EXPECTED_COLUMNS
    assert indexes >= EXPECTED_INDEXES


def test_postgres_migration_is_idempotent_and_has_no_raw_query_column() -> None:
    sql = POSTGRES_MIGRATION.read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS rag_query_events" in sql
    for index in EXPECTED_INDEXES:
        assert f"CREATE INDEX IF NOT EXISTS {index}" in sql
    for column in EXPECTED_COLUMNS:
        assert column in sql
    # The whole point of the table is that the question is never stored.
    assert "query_text" not in sql
    assert "raw_query" not in sql


def test_sqlite_version_migration_adds_the_stamp_columns() -> None:
    """SQLite ADD COLUMN has no IF NOT EXISTS; the engine applies it once."""
    with sqlite3.connect(":memory:") as connection:
        connection.executescript(SQLITE_MIGRATION.read_text(encoding="utf-8"))
        connection.executescript(SQLITE_VERSION_MIGRATION.read_text(encoding="utf-8"))
        columns = {row[1] for row in connection.execute("PRAGMA table_info(rag_query_events)")}
        indexes = {row[1] for row in connection.execute("PRAGMA index_list(rag_query_events)")}

    assert columns >= VERSION_COLUMNS
    assert indexes >= VERSION_INDEXES


def test_postgres_version_migration_is_idempotent_and_adds_only_columns() -> None:
    sql = POSTGRES_VERSION_MIGRATION.read_text(encoding="utf-8")
    for column in VERSION_COLUMNS:
        assert f"ADD COLUMN IF NOT EXISTS {column}" in sql
    for index in VERSION_INDEXES:
        assert f"CREATE INDEX IF NOT EXISTS {index}" in sql
    assert "DROP TABLE" not in sql
    assert "query_text" not in sql


def test_sqlite_breakdown_migration_adds_the_leg_vector_column() -> None:
    """The leg vector column must exist on the SQLite chain too, not only via create_all."""
    with sqlite3.connect(":memory:") as connection:
        connection.executescript(SQLITE_MIGRATION.read_text(encoding="utf-8"))
        connection.executescript(SQLITE_VERSION_MIGRATION.read_text(encoding="utf-8"))
        connection.executescript(SQLITE_BREAKDOWN_MIGRATION.read_text(encoding="utf-8"))
        columns = {row[1] for row in connection.execute("PRAGMA table_info(rag_query_events)")}

    assert columns >= BREAKDOWN_COLUMNS


def test_postgres_breakdown_migration_is_idempotent_and_adds_only_the_column() -> None:
    sql = POSTGRES_BREAKDOWN_MIGRATION.read_text(encoding="utf-8")
    for column in BREAKDOWN_COLUMNS:
        assert f"ADD COLUMN IF NOT EXISTS {column}" in sql
    assert "DROP TABLE" not in sql
    assert "query_text" not in sql
    assert "raw_query" not in sql
    # Re-running must be safe: the column is added with IF NOT EXISTS and no default.
    assert "CREATE INDEX" not in sql


def test_orm_columns_match_the_migration_contract() -> None:
    columns = {column.name for column in RagQueryEvent.__table__.columns}
    assert columns == EXPECTED_COLUMNS | VERSION_COLUMNS | BREAKDOWN_COLUMNS
    orm_indexes = {index.name for index in RagQueryEvent.__table__.indexes}
    assert orm_indexes >= EXPECTED_INDEXES | VERSION_INDEXES


def _normalize_pg_type(raw: str) -> str:
    collapsed = " ".join(raw.upper().split())
    if collapsed in {"TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE"}:
        return "TIMESTAMP WITHOUT TIME ZONE"
    return collapsed


def _parse_pg_migration_columns(*paths: Path) -> dict[str, tuple[str, bool, str | None]]:
    """Extract ``column -> (pg_type, not_null, default)`` from PG SQL migrations."""
    parsed: dict[str, tuple[str, bool, str | None]] = {}
    create_col_re = re.compile(
        r"^\s*([a-z_]+)\s+"
        r"(BIGSERIAL|TIMESTAMP(?:\s+WITHOUT\s+TIME\s+ZONE)?|TIMESTAMPTZ|"
        r"VARCHAR\(\d+\)|CHAR\(\d+\)|INTEGER|BOOLEAN|DOUBLE\s+PRECISION|JSONB?)"
        r"(.*)$",
        re.IGNORECASE,
    )
    alter_col_re = re.compile(
        r"ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+([a-z_]+)\s+"
        r"(VARCHAR\(\d+\)|INTEGER|BOOLEAN|DOUBLE\s+PRECISION|JSONB?|TIMESTAMP(?:\s+WITHOUT\s+TIME\s+ZONE)?)",
        re.IGNORECASE,
    )
    for path in paths:
        for line in path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip().rstrip(",;")
            if not stripped or stripped.startswith("--"):
                continue
            alter = alter_col_re.search(stripped)
            if alter:
                parsed[alter.group(1)] = (_normalize_pg_type(alter.group(2)), False, None)
                continue
            match = create_col_re.match(stripped)
            if match:
                col_name = match.group(1)
                col_type = _normalize_pg_type(match.group(2))
                rest = match.group(3).upper()
                not_null = "NOT NULL" in rest or "PRIMARY KEY" in rest
                default_match = re.search(r"DEFAULT\s+([^\s,]+)", rest)
                default_val = default_match.group(1).lower() if default_match else None
                parsed[col_name] = (col_type, not_null, default_val)
    return parsed


def _parse_orm_pg_columns() -> dict[str, tuple[str, bool, str | None]]:
    """Compile ``RagQueryEvent`` to PostgreSQL DDL and extract physical column specs."""
    ddl = str(CreateTable(RagQueryEvent.__table__).compile(dialect=postgresql.dialect()))
    return _parse_pg_migration_columns_from_text(ddl)


def _parse_pg_migration_columns_from_text(ddl: str) -> dict[str, tuple[str, bool, str | None]]:
    parsed: dict[str, tuple[str, bool, str | None]] = {}
    col_re = re.compile(
        r"^\s*([a-z_]+)\s+"
        r"(BIGSERIAL|TIMESTAMP(?:\s+WITHOUT\s+TIME\s+ZONE)?|TIMESTAMPTZ|"
        r"VARCHAR\(\d+\)|CHAR\(\d+\)|INTEGER|BOOLEAN|DOUBLE\s+PRECISION|FLOAT)"
        r"(.*)$",
        re.IGNORECASE,
    )
    for line in ddl.splitlines():
        stripped = line.strip().rstrip(",;")
        match = col_re.match(stripped)
        if not match:
            continue
        col_name = match.group(1)
        col_type = _normalize_pg_type(match.group(2))
        rest = match.group(3).upper()
        not_null = "NOT NULL" in rest
        default_match = re.search(r"DEFAULT\s+([^\s,]+)", rest)
        default_val = default_match.group(1).lower() if default_match else None
        parsed[col_name] = (col_type, not_null, default_val)
    return parsed


def test_orm_and_postgres_migrations_agree_on_physical_types_and_defaults() -> None:
    """Prevent create_all vs migration physical-type drift (e.g. TIMESTAMPTZ vs TIMESTAMP, CHAR vs VARCHAR)."""
    sql_specs = _parse_pg_migration_columns(POSTGRES_MIGRATION, POSTGRES_VERSION_MIGRATION)
    orm_specs = _parse_orm_pg_columns()

    assert set(orm_specs) == EXPECTED_COLUMNS | VERSION_COLUMNS
    assert orm_specs == sql_specs
