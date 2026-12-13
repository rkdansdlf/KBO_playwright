"""Contract tests for the RAG embedding-stamp backfill (D-10).

Seed covers every classification: fillable, partial-fillable, already
matching, conflicting stamp, unparseable fingerprint, stamp-only row, and a
row with neither (which must not even be scanned).
"""

from __future__ import annotations

import csv

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from sqlalchemy.exc import OperationalError

from scripts.maintenance import backfill_rag_embedding_stamps as stamps_module
from scripts.maintenance.backfill_rag_embedding_stamps import (
    _execute_batch_with_retry,
    _values_update_statement,
    backfill_embedding_stamps,
    main,
)

FP = "perplexity/pplx-embed-v1-4b:1536:rag-v1"

_DDL = (
    "CREATE TABLE rag_chunks ("
    "id INTEGER PRIMARY KEY, source_table TEXT, source_row_id TEXT, meta TEXT, "
    "embedding_model TEXT, embedding_dim INTEGER, embedding_version INTEGER, index_status TEXT)"
)

_SEED = [
    # id, source, row_id, meta json, model, dim, version
    (1, "game", "fillable", f'{{"embedding_fingerprint": "{FP}"}}', None, None, None),
    (2, "game", "matching", f'{{"embedding_fingerprint": "{FP}"}}', "perplexity/pplx-embed-v1-4b", 1536, 2),
    (3, "game", "conflict", f'{{"embedding_fingerprint": "{FP}"}}', "other/model", 1536, 2),
    (4, "news", "partial", f'{{"embedding_fingerprint": "{FP}"}}', "perplexity/pplx-embed-v1-4b", None, 2),
    (5, "news", "unparseable", '{"embedding_fingerprint": "garbage"}', None, None, None),
    (6, "news", "stamp_only", "{}", "perplexity/pplx-embed-v1-4b", 1536, 2),
    (7, "news", "neither", "{}", None, None, None),
    # Fillable fingerprint but DELETED (terminal): must be excluded from candidates.
    (8, "news", "deleted_fillable", f'{{"embedding_fingerprint": "{FP}"}}', None, None, None),
]


@pytest.fixture
def session():
    engine = create_engine("sqlite:///:memory:")
    factory = sessionmaker(bind=engine)
    with factory() as s:
        s.execute(text(_DDL))
        for row in _SEED:
            s.execute(
                text("INSERT INTO rag_chunks VALUES (:id, :st, :rid, :meta, :model, :dim, :ver, :status)"),
                {
                    "id": row[0],
                    "st": row[1],
                    "rid": row[2],
                    "meta": row[3],
                    "model": row[4],
                    "dim": row[5],
                    "ver": row[6],
                    "status": "DELETED" if row[2] == "deleted_fillable" else "ACTIVE",
                },
            )
        s.commit()
        yield s


def _row(session, row_id: str) -> dict:
    return dict(
        session.execute(
            text("SELECT embedding_model, embedding_dim, embedding_version FROM rag_chunks WHERE source_row_id = :rid"),
            {"rid": row_id},
        )
        .mappings()
        .one()
    )


def test_dry_run_classifies_without_writing(session) -> None:
    report = backfill_embedding_stamps(session, apply=False)
    assert report.scanned_candidates == 6
    assert report.fillable == 2
    assert report.already_matching == 1
    assert report.conflicts == 1
    assert report.unparseable == 1
    assert report.without_fingerprint == 1
    assert report.applied == 0
    assert _row(session, "fillable")["embedding_model"] is None


def test_apply_fills_only_fillable_and_writes_backup(session, tmp_path) -> None:
    backup = tmp_path / "stamps.csv"
    report = backfill_embedding_stamps(session, apply=True, backup_path=backup, batch_size=1)
    assert report.applied == 2
    filled = _row(session, "fillable")
    assert filled == {"embedding_model": "perplexity/pplx-embed-v1-4b", "embedding_dim": 1536, "embedding_version": 2}
    partial = _row(session, "partial")
    assert partial["embedding_dim"] == 1536
    # Conflict is reported, never overwritten.
    assert _row(session, "conflict")["embedding_model"] == "other/model"
    # DELETED rows are not candidates at all.
    assert _row(session, "deleted_fillable")["embedding_model"] is None
    with backup.open(encoding="utf-8") as fh:
        backed = list(csv.DictReader(fh))
    assert {r["source_row_id"] for r in backed} == {"fillable", "partial"}
    assert all(r["prev_embedding_model"] in ("", "perplexity/pplx-embed-v1-4b") for r in backed)


def test_second_pass_is_idempotent(session) -> None:
    backfill_embedding_stamps(session, apply=True)
    again = backfill_embedding_stamps(session, apply=False)
    assert again.fillable == 0
    assert again.already_matching == 3


class _FlakySession:
    """Session stub whose first execute deadlocks, then succeeds."""

    def __init__(self) -> None:
        self.calls = 0
        self.commits = 0
        self.rollbacks = 0

    def execute(self, statement, batch=None):
        self.calls += 1
        if self.calls == 1:
            raise OperationalError("UPDATE rag_chunks", {}, Exception("deadlock detected"))

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


def test_batch_retry_recovers_from_deadlock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stamps_module.time, "sleep", lambda _s: None)
    session = _FlakySession()
    _execute_batch_with_retry(session, [{"id": 1}], dialect_name="sqlite")  # type: ignore[arg-type]
    assert session.calls == 2
    assert session.commits == 1
    assert session.rollbacks == 1


def test_values_update_statement_shape() -> None:
    """The PG fast path is one VALUES-join UPDATE with one param set per row."""
    batch = [
        {"id": 10, "embedding_model": "m1", "embedding_dim": 1536, "embedding_version": 2},
        {"id": 11, "embedding_model": "m1", "embedding_dim": 1536, "embedding_version": 2},
    ]
    statement, params = _values_update_statement(batch)
    sql = str(statement)
    assert "FROM (VALUES (:id_0, :model_0, :dim_0, :ver_0), (:id_1, :model_1, :dim_1, :ver_1))" in sql
    assert params["id_0"] == 10 and params["ver_1"] == 2
    assert len(params) == 8


def test_apply_without_guard_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KBO_ALLOW_RAG_STAMP_BACKFILL", raising=False)
    assert main(["--apply"]) == 3
