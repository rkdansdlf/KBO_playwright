"""Regression pins for the 2026-12-07 RAG production correctness audit (Tasks D1-D4).

Passing tests guard behaviour that is already correct. ``xfail(strict=True)``
tests pin confirmed defects found by the audit: they fail today by design and
will XPASS-fail the suite the moment the underlying fix lands, forcing the
marker to be removed deliberately.
"""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

import src.repositories.vector_search_repository as vector_repo_module
from src.models.base import Base
from src.models.player import PlayerBasic, PlayerSeasonBatting, PlayerSeasonPitching
from src.models.rag_chunk import RagChunk
from src.services.hybrid_retriever import _merge_dense_results, _merge_retrieval_filters
from src.services.kbo_entity_resolver import resolve_kbo_entities
from src.services.query_router import QueryIntent, QueryRouter, infer_structured_source
from src.repositories.rag_chunk_repository import RagChunkRepository
from src.services.rag_index_identity import (
    ai_service_content_hash,
    chunk_content_hash,
    embedding_stamp_fields,
    stored_content_hash_matches,
)
from src.services.rag_index_propagation import _stamp_update_rows
from src.services.rag_search_engine import RagSearchEngine
from src.utils.kbo_entity_extractor import ExtractedKboEntities


class _CountResult:
    """Fake result carrying a scalar count."""

    def __init__(self, count: int) -> None:
        self._count = count

    def scalar(self) -> int:
        return self._count


class _IdsResult:
    """Fake result carrying a positional id list."""

    def __init__(self, ids: list[int]) -> None:
        self._ids = ids

    def scalars(self) -> _IdsResult:
        return self

    def all(self) -> list[int]:
        return list(self._ids)


class _FakeSession:
    """Queue-backed session: first execute is the count, second is the id list."""

    def __init__(self, count: int, ids: list[int]) -> None:
        self._count = count
        self._ids = ids
        self.calls = 0

    def execute(self, stmt: object) -> _CountResult | _IdsResult:
        self.calls += 1
        if self.calls == 1:
            return _CountResult(self._count)
        return _IdsResult(self._ids)


def test_filtered_ids_boundary_max_is_inclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    """The exact-scan cap is inclusive: count == cap still narrows by id."""
    monkeypatch.setattr(vector_repo_module, "_MAX_EXACT_ID_FILTER", 3)
    conditions = vector_repo_module._scalar_filter_conditions("awards", None)
    assert conditions is not None

    assert vector_repo_module._filtered_ids(_FakeSession(3, [11, 12, 13]), conditions) == [11, 12, 13]
    assert vector_repo_module._filtered_ids(_FakeSession(4, [11, 12, 13, 14]), conditions) is None


def test_zero_candidate_filter_short_circuits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Zero matching ids should short-circuit to an empty result, not a full query."""
    monkeypatch.setattr(vector_repo_module, "_MAX_EXACT_ID_FILTER", 3)
    conditions = vector_repo_module._scalar_filter_conditions("awards", None)
    assert conditions is not None
    assert vector_repo_module._filtered_ids(_FakeSession(0, []), conditions) == []


def test_merge_drops_player_id_for_game_based_sources() -> None:
    """Resolved player ids must not filter PBP/game chunks whose player linkage is NULL."""
    merged = _merge_retrieval_filters(
        {"player_id": "76290", "season_year": 2015, "game_date": "2015-10-19"},
        {"source_table": "game_play_by_play"},
    )
    assert "player_id" not in merged
    assert merged["game_date"] == "2015-10-19"

    kept = _merge_retrieval_filters(
        {"player_id": "1784", "season_year": 2026},
        {"source_table": "player_season_pitching"},
    )
    assert kept["player_id"] == "1784"


def test_dense_only_fresh_hit_is_merged() -> None:
    """A dense-only hit whose hash matches its content is kept."""
    rank_map: dict[str, dict[str, object]] = {}
    content = "신선한 콘텐츠"
    _merge_dense_results(
        rank_map,
        [
            {
                "source_table": "game",
                "source_row_id": "20260101XX0",
                "title": "title",
                "content": content,
                "content_hash": chunk_content_hash("title", content),
                "document_type": "game_result",
                "meta": {},
            }
        ],
        None,
        {},
    )
    assert "game:20260101XX0" in rank_map


def test_both_legs_hash_mismatch_skips_dense_hit() -> None:
    """A dense hit whose content_hash disagrees with the BM25 hit is already dropped."""
    rank_map: dict[str, dict[str, object]] = {
        "game:x": {
            "title": "t",
            "content": "c",
            "source_url": None,
            "category": "general",
            "source_table": "game",
            "source_row_id": "x",
            "content_hash": "a" * 64,
            "index_version": "rag-v1",
            "bm25_rank": 1,
            "vector_rank": None,
            "meta": {},
        }
    }
    _merge_dense_results(
        rank_map,
        [
            {
                "source_table": "game",
                "source_row_id": "x",
                "title": "t",
                "content": "c",
                "content_hash": "b" * 64,
                "document_type": "game_result",
                "meta": {},
            }
        ],
        None,
        {},
    )
    assert rank_map["game:x"]["vector_rank"] is None


def test_dense_only_stale_hit_is_not_merged() -> None:
    """A dense-only hit with a stale embedding (hash != recomputed content hash) must be dropped."""
    rank_map: dict[str, dict[str, object]] = {}
    stale_hash = chunk_content_hash("title", "rewritten content that was never re-embedded")
    assert stale_hash != "0" * 64  # precondition: the served hash disagrees with the content
    _merge_dense_results(
        rank_map,
        [
            {
                "source_table": "game",
                "source_row_id": "20260101XX0",
                "title": "title",
                "content": "rewritten content that was never re-embedded",
                "content_hash": "0" * 64,
                "document_type": "game_result",
                "meta": {},
            }
        ],
        None,
        {},
    )
    assert rank_map == {}


def test_dense_only_ai_style_hashed_hit_is_merged() -> None:
    """A dense-only hit hashed by bega_AI's ingest normalization is kept, not dropped as stale."""
    rank_map: dict[str, dict[str, object]] = {}
    content = "AI 경로로 적재된 콘텐츠입니다"
    ai_hash = ai_service_content_hash(content)
    # Precondition: the two writers' algorithms genuinely disagree on this text,
    # so a canonical-only recompute would (wrongly) drop the hit.
    assert ai_hash != chunk_content_hash("title", content)
    _merge_dense_results(
        rank_map,
        [
            {
                "source_table": "news",
                "source_row_id": "n1",
                "title": "title",
                "content": content,
                "content_hash": ai_hash,
                "document_type": "news",
                "meta": {},
            }
        ],
        None,
        {},
    )
    assert "news:n1" in rank_map


def test_stored_hash_matcher_accepts_both_writers_and_rejects_drift() -> None:
    """The dual-algorithm matcher accepts canonical and AI hashes, rejects drift and empty."""
    title = "제목"
    content = "본문  CONTENT"
    assert stored_content_hash_matches(title, content, chunk_content_hash(title, content))
    assert stored_content_hash_matches(title, content, ai_service_content_hash(content))
    assert not stored_content_hash_matches(title, "rewritten 본문", chunk_content_hash(title, content))
    assert not stored_content_hash_matches(title, content, "0" * 64)
    assert not stored_content_hash_matches(title, content, None)
    assert not stored_content_hash_matches(title, content, "")


def test_embedding_stamp_fields_parse_meta_fingerprint() -> None:
    """Column stamps derive from the meta fingerprint; absent/malformed stays unstamped."""
    fp = "perplexity/pplx-embed-v1-4b:1536:rag-v1"
    assert embedding_stamp_fields({"embedding_fingerprint": fp}) == {
        "embedding_model": "perplexity/pplx-embed-v1-4b",
        "embedding_dim": 1536,
        "embedding_version": 2,
    }
    unstamped = {"embedding_model": None, "embedding_dim": None, "embedding_version": None}
    assert embedding_stamp_fields(None) == unstamped
    assert embedding_stamp_fields({}) == unstamped
    assert embedding_stamp_fields({"embedding_fingerprint": "no-colons"}) == unstamped
    assert embedding_stamp_fields({"embedding_fingerprint": "model:notanint:rag-v1"}) == unstamped


def test_stamp_update_rows_derive_from_meta_fingerprint() -> None:
    """Stamp UPDATE rows derive from payload meta; unstamped payloads produce none."""
    payloads = [
        {
            "source_table": "game",
            "source_row_id": "g1",
            "meta": {"embedding_fingerprint": "perplexity/pplx-embed-v1-4b:1536:rag-v1"},
        },
        {"source_table": "game", "source_row_id": "g2", "meta": {}},
    ]
    assert _stamp_update_rows(payloads) == [
        {
            "source_table": "game",
            "source_row_id": "g1",
            "embedding_model": "perplexity/pplx-embed-v1-4b",
            "embedding_dim": 1536,
            "embedding_version": 2,
        }
    ]


def test_repository_upsert_with_fingerprint_meta_works_on_sqlite() -> None:
    """Single-store upsert accepts fingerprint meta on SQLite (stamp UPDATE is PG-gated)."""
    engine = create_engine("sqlite:///:memory:")
    RagChunk.__table__.create(engine)
    session = sessionmaker(bind=engine)()
    repo = RagChunkRepository(session)
    count = repo.upsert_chunks(
        [
            {
                "title": "t",
                "content": "c",
                "source_table": "news",
                "source_row_id": "n9",
                "meta": {"embedding_fingerprint": "perplexity/pplx-embed-v1-4b:1536:rag-v1"},
                "embedding": [0.1, 0.2],
            }
        ]
    )
    session.commit()
    assert count == 1
    row = session.execute(select(RagChunk).where(RagChunk.source_row_id == "n9")).scalars().one()
    assert row.meta["embedding_fingerprint"] == "perplexity/pplx-embed-v1-4b:1536:rag-v1"


def _memory_session() -> object:
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def test_season_only_evidence_disambiguates_same_name_player() -> None:
    """Only one same-name player has 2026 rows; a season-only query should resolve to them."""
    session = _memory_session()
    try:
        session.add_all(
            [
                PlayerBasic(player_id=301, name="김도현", team="KT"),
                PlayerBasic(player_id=302, name="김도현", team="KIA"),
                PlayerSeasonBatting(
                    player_id=302,
                    season=2026,
                    league="REGULAR",
                    level="KBO1",
                    team_code="KIA",
                    hits=10,
                ),
            ]
        )
        session.commit()
        resolved = resolve_kbo_entities(session, "2026년 김도현 타율")
        assert resolved.player_id == "302"
    finally:
        session.close()


def test_pitching_stat_question_is_not_a_rule_query() -> None:
    """A pitching-stat question must classify as STAT_QUERY with stat_type=era."""
    session = _memory_session()
    try:
        session.add_all(
            [
                PlayerBasic(player_id=3632, name="양현종", team="KIA"),
                PlayerSeasonPitching(
                    player_id=3632,
                    season=2026,
                    league="REGULAR",
                    level="KBO1",
                    team_code="KIA",
                    era=3.86,
                ),
            ]
        )
        session.commit()
        plan = QueryRouter(session).plan("2026년 양현종 투구 성적과 평균자책점은?")
        assert plan.intent is QueryIntent.STAT_QUERY
        assert plan.stat_type == "era"
    finally:
        session.close()


def test_game_result_question_infers_structured_game() -> None:
    """A dated result question legitimately infers the structured game source."""
    extracted = ExtractedKboEntities(game_date="2026-07-21", season_year=2026)
    assert infer_structured_source("2026년 7월 21일 한화와 KIA 경기 결과", extracted, QueryIntent.GAME_QUERY) == "game"


def test_game_schedule_question_stays_document() -> None:
    """Fixture/schedule questions must not be promoted to the structured result table."""
    extracted = ExtractedKboEntities(game_date="2026-07-21", season_year=2026)
    assert infer_structured_source("2026년 7월 21일 한화 경기 일정", extracted, QueryIntent.GAME_QUERY) is None


def test_bm25_title_boost_applied_once() -> None:
    """Equal TF/length documents must differ by at most the single 1.2x title boost."""
    engine = create_engine("sqlite:///:memory:")
    RagChunk.__table__.create(engine)
    session = sessionmaker(bind=engine)()
    try:
        session.add_all(
            [
                RagChunk(
                    source_table="test",
                    source_row_id="a",
                    title="김도영 홈런 시즌 기록",
                    content="김도영 홈런 타격 기록을 정리한 문서입니다",
                    meta={},
                ),
                RagChunk(
                    source_table="test",
                    source_row_id="b",
                    title="무제 문서",
                    content="김도영 홈런 김도영 홈런 타격 기록을 정리한 문서입니다",
                    meta={},
                ),
            ]
        )
        session.commit()
        results = RagSearchEngine(session).search("김도영 홈런", top_k=5)
        scores = {r["chunk_id"]: r["score"] for r in results}
        assert scores["test:a"] <= scores["test:b"] * 1.25
    finally:
        session.close()


def test_scalar_filter_matches_meta_game_date_rows() -> None:
    """Rows carrying game_date only in meta must satisfy the scalar narrowing conditions."""
    from src.models.rag_chunk_vector import RagChunkVector

    engine = create_engine("sqlite:///:memory:")
    RagChunkVector.__table__.create(engine)
    session = sessionmaker(bind=engine)()
    try:
        session.add(
            RagChunkVector(
                id=1,
                source_table="game_play_by_play",
                source_row_id="20151019OBNC0_1",
                title="t",
                content="c",
                game_date=None,
                embedding=[0.0] * 1536,
                meta={"game_date": "2015-10-19"},
            )
        )
        session.commit()
        conditions = vector_repo_module._scalar_filter_conditions("game_play_by_play", "2015-10-19")
        assert conditions is not None
        rows = session.execute(select(RagChunkVector).where(*conditions)).scalars().all()
        assert len(rows) == 1
    finally:
        session.close()


def test_team_condition_matches_game_meta_away_team() -> None:
    """Game chunks carry both teams in meta; either side must match a team filter."""
    from src.models.rag_chunk_vector import RagChunkVector

    engine = create_engine("sqlite:///:memory:")
    RagChunkVector.__table__.create(engine)
    session = sessionmaker(bind=engine)()
    try:
        session.add(
            RagChunkVector(
                id=1,
                source_table="game",
                source_row_id="20261026HTSS0",
                title="t",
                content="c",
                game_date=None,
                team_id=None,
                meta={"home_team": "SS", "away_team": "KIA", "game_date": "2026-10-26"},
            )
        )
        session.commit()
        away_rows = (
            session.execute(select(RagChunkVector).where(vector_repo_module._team_condition("KIA"))).scalars().all()
        )
        other_rows = (
            session.execute(select(RagChunkVector).where(vector_repo_module._team_condition("LG"))).scalars().all()
        )
        assert len(away_rows) == 1
        assert other_rows == []
    finally:
        session.close()
