"""PostgreSQL integration contract for the RAG embedding-stamp backfill (D-10).

The unit suite covers the classification logic on SQLite. This file runs the
same script against a real PostgreSQL schema, because the write path differs by
dialect: ``--apply`` uses the VALUES-join UPDATE and the dry run opens a
READ ONLY transaction. Idempotency is the property under test -- a second pass
must report zero fillable rows and change nothing.

``KBO_TEST_PG_URL`` is provided by the ``integration-test-postgres`` CI job;
locally the test is skipped unless ``KBO_E2E_DATABASE_URL`` points at a
throwaway database. The production ``DATABASE_URL`` is never used here.
"""

from __future__ import annotations

import csv
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from scripts.maintenance.backfill_rag_embedding_stamps import backfill_embedding_stamps

PG_URL = (os.getenv("KBO_TEST_PG_URL") or os.getenv("KBO_E2E_DATABASE_URL") or "").strip()

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not PG_URL.startswith("postgresql"),
        reason="requires KBO_TEST_PG_URL/KBO_E2E_DATABASE_URL pointing at a throwaway PostgreSQL",
    ),
]

FP = "perplexity/pplx-embed-v1-4b:1536:rag-v1"
SCHEMA = "stamp_backfill_contract"

_SEED = [
    # id, source, row_id, meta json, model, dim, version, index_status
    (1, "game", "fillable", f'{{"embedding_fingerprint": "{FP}"}}', None, None, None, "ACTIVE"),
    (2, "game", "matching", f'{{"embedding_fingerprint": "{FP}"}}', "perplexity/pplx-embed-v1-4b", 1536, 2, "ACTIVE"),
    (3, "game", "conflict", f'{{"embedding_fingerprint": "{FP}"}}', "other/model", 1536, 2, "ACTIVE"),
    (4, "news", "partial", f'{{"embedding_fingerprint": "{FP}"}}', "perplexity/pplx-embed-v1-4b", None, 2, "INDEXED"),
    (5, "news", "deleted", f'{{"embedding_fingerprint": "{FP}"}}', None, None, None, "DELETED"),
]


@pytest.fixture(scope="module")
def engine():
    eng = create_engine(PG_URL)
    with eng.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"))
        conn.execute(text(f"CREATE SCHEMA {SCHEMA}"))
        conn.execute(text(f"SET search_path TO {SCHEMA}"))
        conn.execute(
            text(
                "CREATE TABLE rag_chunks ("
                "id INTEGER PRIMARY KEY, source_table TEXT, source_row_id TEXT, meta JSONB, "
                "embedding_model TEXT, embedding_dim INTEGER, embedding_version INTEGER, index_status TEXT)"
            )
        )
        for row in _SEED:
            conn.execute(
                text(
                    "INSERT INTO rag_chunks VALUES (:id, :st, :rid, CAST(:meta AS jsonb), :model, :dim, :ver, :status)"
                ),
                {
                    "id": row[0],
                    "st": row[1],
                    "rid": row[2],
                    "meta": row[3],
                    "model": row[4],
                    "dim": row[5],
                    "ver": row[6],
                    "status": row[7],
                },
            )
    yield eng
    with eng.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"))
    eng.dispose()


@pytest.fixture
def session(engine):
    factory = sessionmaker(bind=engine)
    with factory() as s:
        s.execute(text(f"SET search_path TO {SCHEMA}"))
        s.execute(text("TRUNCATE rag_chunks"))
        for row in _SEED:
            s.execute(
                text(
                    "INSERT INTO rag_chunks VALUES (:id, :st, :rid, CAST(:meta AS jsonb), :model, :dim, :ver, :status)"
                ),
                {
                    "id": row[0],
                    "st": row[1],
                    "rid": row[2],
                    "meta": row[3],
                    "model": row[4],
                    "dim": row[5],
                    "ver": row[6],
                    "status": row[7],
                },
            )
        s.commit()
        yield s


def _stamp(session, row_id: str) -> dict:
    return dict(
        session.execute(
            text("SELECT embedding_model, embedding_dim, embedding_version FROM rag_chunks WHERE source_row_id = :rid"),
            {"rid": row_id},
        )
        .mappings()
        .one()
    )


def test_apply_then_second_pass_is_idempotent_on_postgres(session, tmp_path: Path) -> None:
    backup = tmp_path / "stamps.csv"
    first = backfill_embedding_stamps(session, apply=True, backup_path=backup, batch_size=2)

    assert first.applied == 2
    assert _stamp(session, "fillable") == {
        "embedding_model": "perplexity/pplx-embed-v1-4b",
        "embedding_dim": 1536,
        "embedding_version": 2,
    }
    assert _stamp(session, "partial")["embedding_dim"] == 1536
    assert _stamp(session, "conflict")["embedding_model"] == "other/model"
    assert _stamp(session, "deleted")["embedding_model"] is None
    assert backup.exists()

    before = {row_id: _stamp(session, row_id) for row_id in ("fillable", "matching", "conflict", "partial", "deleted")}
    second = backfill_embedding_stamps(session, apply=True, backup_path=tmp_path / "second.csv")
    assert second.fillable == 0
    assert second.applied == 0
    assert not (tmp_path / "second.csv").exists(), "no updates means no backup"
    after = {row_id: _stamp(session, row_id) for row_id in before}
    assert after == before, "a second pass must not change any stamp"


def test_dry_run_is_read_only_on_postgres(session) -> None:
    before = _stamp(session, "fillable")
    report = backfill_embedding_stamps(session, apply=False)
    assert report.fillable >= 1
    assert report.applied == 0
    assert _stamp(session, "fillable") == before


def test_backup_manifest_holds_the_pre_change_state(engine, tmp_path: Path) -> None:
    factory = sessionmaker(bind=engine)
    backup = tmp_path / "manifest.csv"
    with factory() as session:
        session.execute(text(f"SET search_path TO {SCHEMA}"))
        session.execute(
            text(
                "UPDATE rag_chunks SET embedding_model=NULL, embedding_dim=NULL, embedding_version=NULL WHERE source_row_id='fillable'"
            )
        )
        session.commit()
        backfill_embedding_stamps(session, apply=True, backup_path=backup, source_table="game")
    with backup.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert {row["source_row_id"] for row in rows} == {"fillable"}
    assert rows[0]["new_embedding_model"] == "perplexity/pplx-embed-v1-4b"
