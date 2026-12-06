"""Recording latency and connection-pool pressure tests for L3 query logging.

``rag_ask`` is a synchronous FastAPI endpoint (runs in Starlette's threadpool,
so it does not block the asyncio event loop), but recording still adds a DB
round-trip on the response path. Two failure modes only show up under
concurrency and tight pools:

* **Nested pool checkout starvation**: if ``rag_ask`` holds its retrieval
  session open while ``record_query_request`` checks out a second connection
  from the same pool, ``N`` concurrent requests on a pool of size ``N``
  self-deadlock until ``pool_timeout`` expires.
* **Pool exhaustion / slow DB overhead**: a stalled audit write adds latency to
  the response and must be measured via ``record_rag_query_log_duration`` while
  never turning a successful answer into a 500.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, event, select, text
from sqlalchemy.exc import TimeoutError as SATimeoutError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import QueuePool

import src.services.rag_query_log as log_module
from src.api.routers.rag import RagSearchRequest, rag_ask
from src.models.rag_query_event import (
    RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
    RagQueryEvent,
)
from src.services.hybrid_retriever import HybridSearchResult
from src.services.query_router import QueryIntent, QueryPlan, RetrievalRoute
from src.services.rag_query_log import QueryEventDraft, RagQueryEventRecorder
from src.services.kbo_entity_resolver import ResolvedKboEntities
from src.utils.kbo_entity_extractor import ExtractedKboEntities

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    import pytest
    from sqlalchemy.engine import Engine


def _make_pooled_sqlite_engine(
    tmp_path: Path,
    *,
    pool_size: int,
    pool_timeout: float,
    begin_immediate: bool = True,
) -> Engine:
    """Build a file-backed SQLite engine with a strict QueuePool for contention tests."""
    db_path = tmp_path / "rag_query_log_pressure.db"
    engine = create_engine(
        f"sqlite:///{db_path}",
        connect_args={"check_same_thread": False, "timeout": 30},
        poolclass=QueuePool,
        pool_size=pool_size,
        max_overflow=0,
        pool_timeout=pool_timeout,
    )

    @event.listens_for(engine, "connect")
    def _pragmas(dbapi_connection: object, _record: object) -> None:
        cursor = dbapi_connection.cursor()  # type: ignore[attr-defined]
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=30000")
        cursor.close()

    if begin_immediate:

        @event.listens_for(engine, "begin")
        def _begin_immediate(connection: object) -> None:
            connection.exec_driver_sql("BEGIN IMMEDIATE")  # type: ignore[attr-defined]

    RagQueryEvent.__table__.create(engine)
    return engine


def _sample_plan() -> QueryPlan:
    return QueryPlan(
        query="KBO 규정 질문",
        intent=QueryIntent.RULE_QUERY,
        route=RetrievalRoute.DOCUMENT,
        entities=ResolvedKboEntities(ExtractedKboEntities()),
        stat_type=None,
        filters={},
    )


def _sample_result() -> HybridSearchResult:
    return HybridSearchResult(
        chunk_id="kbo_regulations:1",
        title="야구 규칙",
        content="정규 이닝은 9회까지 진행한다.",
        source_url="https://example.com/rules/1",
        category="regulation",
        vector_rank=1,
        bm25_rank=1,
        rrf_score=0.05,
        meta={"source_table": "kbo_regulations"},
    )


def test_rag_ask_releases_retrieval_session_before_recording_and_answering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Concurrent rag_ask calls on a size-2 QueuePool must not self-deadlock.

    With ``pool_size=2, max_overflow=0``, two requests arriving at the same
    barrier hold both pool slots during retrieval. If ``record_query_request``
    ran inside ``with get_db_session()``, both threads would wait on a third
    connection until ``pool_timeout`` expired.
    """
    engine = _make_pooled_sqlite_engine(tmp_path, pool_size=2, pool_timeout=1.0, begin_immediate=False)
    factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    recorder = RagQueryEventRecorder(factory)
    monkeypatch.setattr(log_module, "_default_recorder", recorder)

    retrieval_barrier = threading.Barrier(2, timeout=5.0)
    max_checked_out_in_retrieve: list[int] = []
    checked_out_during_answer: list[int] = []
    state_lock = threading.Lock()

    @contextmanager
    def pooled_db_session() -> Iterator[Session]:
        session = factory()
        try:
            # Force connection checkout on this session so the pool slot is actually occupied.
            session.execute(text("SELECT 1"))
            yield session
            session.commit()
        finally:
            session.close()

    def fake_retrieve(self: object, *args: object, **kwargs: object) -> list[HybridSearchResult]:
        # Synchronize pairs of workers while both hold a retrieval connection.
        retrieval_barrier.wait()
        with state_lock:
            max_checked_out_in_retrieve.append(engine.pool.checkedout())  # type: ignore[attr-defined]
        return [_sample_result()]

    def fake_build_answer(query: str, results: list[object], **kwargs: object) -> dict[str, object]:
        with state_lock:
            checked_out_during_answer.append(engine.pool.checkedout())  # type: ignore[attr-defined]
        return {
            "query": query,
            "answer": "9회까지입니다.",
            "sources": [],
            "chunks": [],
            "chunk_count": len(results),
            "analysis": kwargs.get("analysis", {}),
            "retrieval": kwargs.get("retrieval", {}),
        }

    try:
        with (
            patch("src.api.routers.rag.get_db_session", pooled_db_session),
            patch("src.api.routers.rag.QueryRouter.plan", return_value=_sample_plan()),
            patch("src.api.routers.rag.HybridRetriever.retrieve", fake_retrieve),
            patch("src.api.routers.rag._build_rag_answer", fake_build_answer),
            patch("src.services.rag_query_log.record_rag_query_log_failure") as failure_counter,
        ):
            requests = [RagSearchRequest(query=f"KBO 규정 질문 {i}", top_k=1) for i in range(6)]
            with ThreadPoolExecutor(max_workers=2) as pool:
                responses = list(pool.map(rag_ask, requests))

            # Single-request check: zero pool connections held during answer generation.
            checked_out_during_answer.clear()
            with patch("src.api.routers.rag.HybridRetriever.retrieve", return_value=[_sample_result()]):
                single = rag_ask(RagSearchRequest(query="단건 연결 해제 확인", top_k=1))

        assert len(responses) == 6
        assert all(resp["chunk_count"] == 1 for resp in responses)
        assert single["chunk_count"] == 1
        assert max(max_checked_out_in_retrieve) == 2
        assert checked_out_during_answer == [0]
        failure_counter.assert_not_called()
        with factory() as session:
            rows = session.scalars(select(RagQueryEvent)).all()
        assert len(rows) == 7
    finally:
        engine.dispose()


def test_concurrent_recorder_writes_under_tight_pool_pressure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Twelve concurrent writers sharing a 3-slot QueuePool persist every row."""
    engine = _make_pooled_sqlite_engine(tmp_path, pool_size=3, pool_timeout=5.0)
    factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
    recorder = RagQueryEventRecorder(factory)

    durations: list[float] = []
    duration_lock = threading.Lock()
    failure_counter = MagicMock()

    def capture_duration(seconds: float) -> None:
        with duration_lock:
            durations.append(seconds)

    monkeypatch.setattr(log_module, "record_rag_query_log_duration", capture_duration)
    monkeypatch.setattr(log_module, "record_rag_query_log_failure", failure_counter)

    workers = 12
    barrier = threading.Barrier(workers, timeout=5.0)
    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "kbo_regulations", 1, 0, False)

    def _write(index: int) -> bool:
        barrier.wait()
        return recorder.record(f"동시 질의 {index}", draft, latency_ms=15.0)

    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            outcomes = list(pool.map(_write, range(workers)))

        assert outcomes == [True] * workers
        failure_counter.assert_not_called()
        assert len(durations) == workers
        assert all(d >= 0.0 for d in durations)
        with factory() as session:
            assert len(session.scalars(select(RagQueryEvent)).all()) == workers
    finally:
        engine.dispose()


def test_slow_recording_latency_is_measured_and_pool_timeout_preserves_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Added DB write latency is observed, and pool exhaustion never breaks rag_ask."""
    engine = _make_pooled_sqlite_engine(tmp_path, pool_size=1, pool_timeout=1.0)
    factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)

    def slow_factory() -> Session:
        time.sleep(0.05)
        return factory()

    observed_durations: list[float] = []
    monkeypatch.setattr(log_module, "record_rag_query_log_duration", observed_durations.append)

    draft = QueryEventDraft("DOCUMENT", None, RAG_QUERY_OUTCOME_DOCUMENT_PROSE, "kbo_regulations", 1, 0, False)
    try:
        assert RagQueryEventRecorder(slow_factory).record("지연 측정 질문", draft) is True
        assert len(observed_durations) == 1
        assert observed_durations[0] >= 0.045

        def exhausted_pool_factory() -> Session:
            msg = "QueuePool limit of size 10 overflow 20 reached, connection timed out"
            raise SATimeoutError(msg)

        monkeypatch.setattr(log_module, "_default_recorder", RagQueryEventRecorder(exhausted_pool_factory))
        failure_counter = MagicMock()
        monkeypatch.setattr(log_module, "record_rag_query_log_failure", failure_counter)

        with (
            patch("src.api.routers.rag.get_db_session") as get_db,
            patch("src.api.routers.rag.QueryRouter.plan", return_value=_sample_plan()),
            patch("src.api.routers.rag.HybridRetriever.retrieve", return_value=[_sample_result()]),
            patch("src.api.routers.rag._get_answer_service", return_value=None),
        ):
            get_db.return_value.__enter__.return_value = MagicMock()
            response = rag_ask(RagSearchRequest(query="풀 고갈 질문", top_k=1))

        assert response["chunk_count"] == 1
        failure_counter.assert_called_once_with()
        assert len(observed_durations) == 2
    finally:
        engine.dispose()
