"""Contract tests for the best-effort RAG query-event ledger."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
import hmac
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import src.services.rag_query_log as module
from src.models.rag_query_event import (
    RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
    RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS,
    RAG_QUERY_OUTCOME_EMPTY,
    RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED,
    RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK,
    RAG_QUERY_OUTCOME_UNKNOWN,
    RagQueryEvent,
)
from src.services.query_router import STRUCTURED_SOURCE_TABLES
from src.services.rag_measurement import measurement_stamp
from src.services.rag_query_log import (
    QueryEventDraft,
    RagQueryEventRecorder,
    classify_query_event,
    hash_query,
    prune_rag_query_events,
    record_query_request,
)


@pytest.fixture
def factory() -> sessionmaker:
    """A real SQLite session factory owning one shared in-memory database."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    RagQueryEvent.__table__.create(engine)
    return sessionmaker(bind=engine)


def _chunk(*, chunk_id: str = "12", source_table: str | None = None, structured: bool = False) -> object:
    meta: dict[str, object] = {}
    if source_table is not None:
        meta["source_table"] = source_table
    if structured:
        meta["structured"] = True
    provenance = {"type": "structured_db"} if structured else None
    return SimpleNamespace(chunk_id=chunk_id, meta=meta, provenance=provenance)


def test_empty_answer_is_not_prose() -> None:
    draft = classify_query_event(
        route="DOCUMENT", intent=None, results=[], structured_candidates=0, fallback_used=False
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_EMPTY
    assert draft.source_table is None


def test_structured_result_is_recorded_as_answered() -> None:
    result = _chunk(chunk_id="awards:1", source_table="awards", structured=True)
    draft = classify_query_event(
        route="STRUCTURED", intent="STAT_QUERY", results=[result], structured_candidates=3, fallback_used=False
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED
    assert draft.result_count == 1


def test_structured_route_with_no_structured_result_is_fallback() -> None:
    draft = classify_query_event(
        route="STRUCTURED",
        intent=None,
        results=[_chunk(chunk_id="markdown_docs:kb_0")],
        structured_candidates=2,
        fallback_used=True,
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK


def test_a_servable_table_row_through_search_is_not_prose() -> None:
    table = next(iter(STRUCTURED_SOURCE_TABLES))
    draft = classify_query_event(
        route="DOCUMENT",
        intent=None,
        results=[_chunk(chunk_id=f"{table}:7")],
        structured_candidates=0,
        fallback_used=False,
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS
    assert draft.source_table == table


def test_prose_source_is_prose() -> None:
    draft = classify_query_event(
        route="DOCUMENT",
        intent=None,
        results=[_chunk(chunk_id="markdown_docs:kb_0")],
        structured_candidates=0,
        fallback_used=False,
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_DOCUMENT_PROSE
    assert draft.source_table == "markdown_docs"


def test_unattributable_chunks_are_unknown_not_prose() -> None:
    draft = classify_query_event(
        route="DOCUMENT",
        intent=None,
        results=[_chunk(chunk_id="12"), _chunk(chunk_id="13")],
        structured_candidates=0,
        fallback_used=False,
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_UNKNOWN


def test_a_tie_between_two_sources_is_unknown() -> None:
    draft = classify_query_event(
        route="MIXED",
        intent=None,
        results=[_chunk(chunk_id="markdown_docs:kb_0"), _chunk(chunk_id="kbo_press_releases:1")],
        structured_candidates=0,
        fallback_used=False,
    )
    assert draft.outcome == RAG_QUERY_OUTCOME_UNKNOWN


def test_hash_normalises_whitespace_without_keeping_the_text() -> None:
    assert hash_query("  ).split()  ") == hash_query(").split()")
    assert hash_query("2026  한국시리즈") == hash_query("2026 한국시리즈")
    assert hash_query("a") != hash_query("b")


def test_hash_uses_keyed_hmac_not_plain_sha256(monkeypatch: pytest.MonkeyPatch) -> None:
    question = "2025년 KBO MVP 수상자"
    plain_sha256 = hashlib.sha256(question.encode("utf-8")).hexdigest()

    monkeypatch.setenv("RAG_QUERY_LOG_HMAC_KEY", "test-hmac-secret-1")
    digest_1 = hash_query(question)
    expected_1 = hmac.new(b"test-hmac-secret-1", question.encode("utf-8"), hashlib.sha256).hexdigest()
    assert digest_1 == expected_1
    assert len(digest_1) == 64
    assert digest_1 != plain_sha256

    monkeypatch.setenv("RAG_QUERY_LOG_HMAC_KEY", "test-hmac-secret-2")
    digest_2 = hash_query(question)
    assert digest_2 != digest_1
    assert digest_2 != plain_sha256

    # Even without an env key in dev/test, never emit an unsalted plain SHA-256.
    monkeypatch.delenv("RAG_QUERY_LOG_HMAC_KEY", raising=False)
    monkeypatch.setenv("ENVIRONMENT", "development")
    dev_digest = hash_query(question)
    assert len(dev_digest) == 64
    assert dev_digest != plain_sha256
    assert dev_digest == hash_query("  2025년   KBO MVP  수상자 ")


def test_hash_requires_hmac_key_in_production_and_recorder_contains_failure(
    factory: sessionmaker, monkeypatch: pytest.MonkeyPatch
) -> None:
    counter = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_failure", counter)
    monkeypatch.setenv("ENVIRONMENT", "production")
    monkeypatch.setenv("RAG_QUERY_LOG_HMAC_KEY", "   ")

    with pytest.raises(RuntimeError, match="RAG_QUERY_LOG_HMAC_KEY"):
        hash_query("2025년 MVP")

    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "markdown_docs", 1, 0, False)
    assert RagQueryEventRecorder(factory).record("2025년 MVP", draft) is False
    counter.assert_called_once_with()
    with factory() as session:
        assert session.scalars(select(RagQueryEvent)).all() == []


def test_hash_rejects_empty_explicit_key() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        hash_query("질문", key="  ")
    with pytest.raises(ValueError, match="must not be empty"):
        hash_query("질문", key=b"")


def test_recorder_uses_its_own_transaction(factory: sessionmaker) -> None:
    outer = factory()
    outer.execute(text("SELECT 1"))  # open an independent transaction
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "markdown_docs", 1, 0, False)

    assert RagQueryEventRecorder(factory).record("규정 몇 회까지?", draft)
    outer.rollback()

    with factory() as session:
        rows = session.scalars(select(RagQueryEvent)).all()
    assert len(rows) == 1
    assert rows[0].outcome == RAG_QUERY_OUTCOME_DOCUMENT_PROSE
    assert "규정 몇 회까지?" not in str(rows[0].to_dict())


def test_recorder_swallows_a_persistence_error_and_counts_it(monkeypatch: pytest.MonkeyPatch) -> None:
    counter = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_failure", counter)

    def broken_factory() -> object:
        raise RuntimeError("database down")

    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_EMPTY, None, 0, 0, False)
    assert RagQueryEventRecorder(broken_factory).record("질문", draft) is False
    counter.assert_called_once_with()


def test_disabled_and_zero_sample_rate_write_nothing(factory: sessionmaker) -> None:
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_EMPTY, None, 0, 0, False)
    assert RagQueryEventRecorder(factory, enabled=False).record("질문", draft) is False
    assert RagQueryEventRecorder(factory, sample_rate=0.0).record("질문", draft) is False
    with factory() as session:
        assert session.scalars(select(RagQueryEvent)).all() == []


def test_record_query_request_reads_the_plan_and_trace(factory: sessionmaker) -> None:
    plan = SimpleNamespace(route=SimpleNamespace(value="STRUCTURED"), intent=SimpleNamespace(value="STAT_QUERY"))
    result = _chunk(chunk_id="awards:1", source_table="awards", structured=True)
    recorder = RagQueryEventRecorder(factory)
    recorded = record_query_request(
        "2025 MVP 수상자",
        plan=plan,
        results=[result],
        retrieval={"structured_candidates": 1, "fallback_used": False, "latency_ms": {"total": 12.5}},
        recorder=recorder,
    )
    assert recorded is True
    with factory() as session:
        row = session.scalars(select(RagQueryEvent)).one()
    assert row.route == "STRUCTURED"
    assert row.intent == "STAT_QUERY"
    assert row.outcome == RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED
    assert row.structured_candidates == 1
    assert row.latency_ms == 12.5


def test_a_committed_row_counts_attempt_success_and_duration(
    factory: sessionmaker, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempt = MagicMock()
    success = MagicMock()
    duration = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_attempt", attempt)
    monkeypatch.setattr(module, "record_rag_query_log_success", success)
    monkeypatch.setattr(module, "record_rag_query_log_duration", duration)

    plan = SimpleNamespace(route=SimpleNamespace(value="STRUCTURED"), intent=None)
    assert record_query_request(
        "2025 MVP 수상자",
        plan=plan,
        results=[_chunk(source_table="awards", structured=True)],
        retrieval={"structured_candidates": 1, "fallback_used": False},
        recorder=RagQueryEventRecorder(factory),
    )
    attempt.assert_called_once_with()
    success.assert_called_once_with()
    duration.assert_called_once()
    assert duration.call_args.args[0] >= 0


def test_recorder_stamps_the_measurement_version(factory: sessionmaker) -> None:
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "markdown_docs", 1, 0, False)
    assert RagQueryEventRecorder(factory).record("규정 질문", draft)
    stamp = measurement_stamp()

    with factory() as session:
        row = session.scalars(select(RagQueryEvent)).one()
    assert row.measurement_version == stamp["measurement_version"]
    assert row.pipeline_version == stamp["pipeline_version"]
    assert row.structured_sources_hash == stamp["structured_sources_hash"]
    assert row.embedding_model == stamp["embedding_model"]


def test_a_skipped_event_counts_its_reason_not_a_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    drop = MagicMock()
    success = MagicMock()
    failure = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_drop", drop)
    monkeypatch.setattr(module, "record_rag_query_log_success", success)
    monkeypatch.setattr(module, "record_rag_query_log_failure", failure)
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_EMPTY, None, 0, 0, False)

    recorder = RagQueryEventRecorder(MagicMock(), enabled=False)
    assert recorder.record("질문", draft) is False
    drop.assert_called_once_with("disabled")
    success.assert_not_called()
    failure.assert_not_called()

    drop.reset_mock()
    assert RagQueryEventRecorder(MagicMock(), sample_rate=0.0).record("질문", draft) is False
    drop.assert_called_once_with("sampled")


def test_a_classification_error_counts_attempt_and_failure_only(monkeypatch: pytest.MonkeyPatch) -> None:
    attempt = MagicMock()
    failure = MagicMock()
    success = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_attempt", attempt)
    monkeypatch.setattr(module, "record_rag_query_log_failure", failure)
    monkeypatch.setattr(module, "record_rag_query_log_success", success)

    assert (
        record_query_request(
            "질문",
            plan=SimpleNamespace(route=SimpleNamespace(value="STRUCTURED"), intent=None),
            results=[],
            retrieval={"structured_candidates": object()},  # int() raises TypeError
            recorder=MagicMock(),
        )
        is False
    )
    attempt.assert_called_once_with()
    failure.assert_called_once_with()
    success.assert_not_called()


def test_prune_removes_only_old_rows(factory: sessionmaker) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_EMPTY, None, 0, 0, False)
    recorder = RagQueryEventRecorder(factory)
    recorder.record("old", draft, recorded_at=now - timedelta(days=100))
    recorder.record("new", draft, recorded_at=now - timedelta(days=1))

    with factory() as session:
        deleted = prune_rag_query_events(session, before=now - timedelta(days=90))
        session.commit()
    assert deleted == 1
    with factory() as session:
        assert len(session.scalars(select(RagQueryEvent)).all()) == 1


# --- latency legs -----------------------------------------------------------
#
# `latency_ms` alone says *how long* retrieval took. These contracts pin that
# the ledger also records *where* the time went, that an unmeasured leg is never
# stored as zero, and that a database without the column keeps recording instead
# of going dark.


def _legacy_factory() -> sessionmaker:
    """A ledger built before ``latency_breakdown`` existed.

    The column is dropped from a real table rather than mocked away: the degraded
    path keys on the driver's own "no such column" error, so a mock would test
    the mock instead of the retry.
    """
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    RagQueryEvent.__table__.create(engine)
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE rag_query_events DROP COLUMN latency_breakdown"))
    return sessionmaker(bind=engine)


def _document_draft() -> QueryEventDraft:
    return QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "markdown_docs", 1, 0, False)


def test_the_leg_vector_is_stored_and_the_total_stays_in_latency_ms(factory: sessionmaker) -> None:
    recorder = RagQueryEventRecorder(factory)
    recorded = record_query_request(
        "2025 한국시리즈 우승팀은?",
        plan=SimpleNamespace(route=SimpleNamespace(value="DOCUMENT"), intent=None),
        results=[_chunk(chunk_id="markdown_docs:kb_0")],
        retrieval={
            "structured_candidates": 0,
            "fallback_used": False,
            "latency_ms": {"total": 131099.0, "embedding": 130000.0, "vector": 900.0, "bm25": 15.5},
        },
        recorder=recorder,
    )
    assert recorded is True
    with factory() as session:
        row = session.scalars(select(RagQueryEvent)).one()

    assert row.latency_ms == 131099.0
    assert row.latency_breakdown == {"embedding": 130000.0, "vector": 900.0, "bm25": 15.5}
    # The total is not duplicated inside the breakdown; two copies of one
    # measurement can disagree, and the row would not say which is right.
    assert "total" not in row.latency_breakdown
    # The answer's time is attributable: the legs sum to less than the total, and
    # the remainder is the honest "unaccounted" part rather than a guess.
    assert sum(row.latency_breakdown.values()) < row.latency_ms


def test_a_total_without_legs_stores_null_not_an_empty_object(factory: sessionmaker) -> None:
    """A structured answer measures different legs; absence must not become 0.0."""
    recorder = RagQueryEventRecorder(factory)
    assert (
        record_query_request(
            "우승팀은?",
            plan=SimpleNamespace(route=SimpleNamespace(value="STRUCTURED"), intent=None),
            results=[_chunk(chunk_id="awards:1")],
            retrieval={"structured_candidates": 1, "fallback_used": False, "latency_ms": {"total": 12.5}},
            recorder=recorder,
        )
        is True
    )
    with factory() as session:
        row = session.scalars(select(RagQueryEvent)).one()
    assert row.latency_ms == 12.5
    assert row.latency_breakdown is None


def test_a_scalar_latency_still_records_without_a_breakdown(factory: sessionmaker) -> None:
    """Older callers pass a bare number; that must keep working and stay NULL."""
    assert (
        record_query_request(
            "규정 몇 회까지?",
            plan=SimpleNamespace(route=SimpleNamespace(value="DOCUMENT"), intent=None),
            results=[],
            retrieval={"structured_candidates": 0, "fallback_used": False, "latency_ms": 42},
            recorder=RagQueryEventRecorder(factory),
        )
        is True
    )
    with factory() as session:
        row = session.scalars(select(RagQueryEvent)).one()
    assert row.latency_ms == 42.0
    assert row.latency_breakdown is None


@pytest.mark.parametrize(
    ("legs", "expected"),
    [
        ({"embedding": 10}, {"embedding": 10.0}),
        ({"embedding": 10, "total": 10}, {"embedding": 10.0}),
        ({"total": 10}, None),
        ({}, None),
        (None, None),
        ({"embedding": float("nan")}, None),
        ({"embedding": float("inf")}, None),
        ({"embedding": True}, None),
        ({"embedding": "10"}, None),
        ({"embedding": None}, None),
        ({"": 10}, None),
        ({7: 10}, None),
        ({"embedding": 10, "fusion": float("nan")}, {"embedding": 10.0}),
    ],
)
def test_only_finite_numeric_legs_are_kept(legs: object, expected: dict[str, float] | None) -> None:
    """A diagnostic detail must never be able to destroy the observation it explains.

    ``float('nan')`` is not valid JSON and would fail the whole INSERT, so
    non-finite values are dropped. ``True`` is excluded because
    ``isinstance(True, int)`` would otherwise record a flag as ``1.0``.
    """
    assert module._latency_breakdown(legs) == expected


def test_a_database_without_the_column_degrades_the_write_instead_of_losing_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    drop = MagicMock()
    success = MagicMock()
    failure = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_drop", drop)
    monkeypatch.setattr(module, "record_rag_query_log_success", success)
    monkeypatch.setattr(module, "record_rag_query_log_failure", failure)

    factory = _legacy_factory()
    assert (
        RagQueryEventRecorder(factory).record(
            "질문", _document_draft(), latency_ms=99.0, latency_breakdown={"embedding": 90.0}
        )
        is True
    )

    drop.assert_called_once_with("latency_breakdown_unsupported")
    success.assert_called_once_with()
    failure.assert_not_called()
    # Read the row with raw SQL: the ORM maps a column this database does not
    # have, so selecting the entity would fail for a schema reason and not
    # because the write was lost.
    with factory() as session:
        rows = session.execute(text("SELECT latency_ms, outcome FROM rag_query_events")).all()
    assert len(rows) == 1
    # The observation survives at the previous fidelity: no legs, but the total
    # and every other column are intact.
    assert rows[0][0] == 99.0
    assert rows[0][1] == RAG_QUERY_OUTCOME_DOCUMENT_PROSE


def test_the_degraded_write_also_covers_rows_that_report_no_legs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The retry keys on *naming* the column, not on having a value for it.

    The structured branch reports no embedding/fusion legs, so its payload names
    the column with NULL. An INSERT that mentions a missing column fails whether
    or not the value is NULL, so a retry gated on a non-NULL value would silently
    lose every structured answer during the same window.
    """
    monkeypatch.setattr(module, "record_rag_query_log_drop", MagicMock())
    factory = _legacy_factory()
    assert (
        RagQueryEventRecorder(factory).record("질문", _document_draft(), latency_ms=5.0, latency_breakdown=None) is True
    )
    with factory() as session:
        rows = session.execute(text("SELECT latency_ms FROM rag_query_events")).all()
    assert [row[0] for row in rows] == [5.0]


class _BrokenSession:
    """A session whose INSERT fails for a reason the schema cannot explain."""

    def __enter__(self) -> _BrokenSession:
        return self

    def __exit__(self, *_exc: object) -> bool:
        return False

    def execute(self, *_args: object, **_kwargs: object) -> object:
        from sqlalchemy.exc import OperationalError

        raise OperationalError("INSERT", {}, Exception("database is locked"))


def test_an_unrelated_write_error_is_not_retried_as_a_missing_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry on any write error would double-write a row that may already exist.

    Only a missing column is safe to retry, because that failure is provably
    "the statement never reached the table". ``database is locked`` is not: the
    server may or may not have committed, so retrying risks a duplicate row.
    """
    drop = MagicMock()
    failure = MagicMock()
    monkeypatch.setattr(module, "record_rag_query_log_drop", drop)
    monkeypatch.setattr(module, "record_rag_query_log_failure", failure)

    assert (
        RagQueryEventRecorder(_BrokenSession).record(
            "질문", _document_draft(), latency_ms=1.0, latency_breakdown={"embedding": 1.0}
        )
        is False
    )
    failure.assert_called_once_with()
    drop.assert_not_called()


def test_the_missing_column_detector_requires_the_column_name() -> None:
    """A missing table must not be mistaken for a missing column."""
    assert module._is_missing_column(
        Exception('column "latency_breakdown" of relation "rag_query_events" does not exist'), "latency_breakdown"
    )
    assert module._is_missing_column(
        Exception("table rag_query_events has no column named latency_breakdown"), "latency_breakdown"
    )
    assert not module._is_missing_column(Exception('relation "rag_query_events" does not exist'), "latency_breakdown")
    assert not module._is_missing_column(Exception("connection refused"), "latency_breakdown")
