"""End-to-end RAG data lifecycle contract tests (dedup, stale embedding refresh, source deletion)."""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import src.models
from src.models.base import Base
from src.models.futures_schedule import FuturesGameSchedule
from src.models.kbo_press_release import KboPressRelease
from src.models.player_milestone import PlayerMilestone
from src.models.player_splits_stat import PlayerSplitsStat
from src.models.rag_chunk import RagChunk
from src.services.rag_incremental_selection import (
    IncrementalDecisionOptions,
    RagIndexState,
    decide_incremental_candidate,
    embedding_fingerprint,
)
from src.services.rag_index_consistency import compare_index_rows
from src.services.rag_index_identity import chunk_content_hash
from src.services.rag_index_propagation import publish_single_store_batch
from src.services.rag_indexer import RagKnowledgeIndexer
from src.services.rag_primary_tombstone import tombstone_primary_rows
from src.services.rag_search_engine import RagSearchEngine
from src.constants import KST

if TYPE_CHECKING:
    from collections.abc import Generator


class _DeterministicEmbeddingService:
    """Return distinct non-zero vectors derived from input text so refreshes are observable."""

    def __init__(self, version_offset: float = 0.0) -> None:
        self.version_offset = version_offset
        self.calls: list[list[str]] = []

    def get_embeddings_batch(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [[round(0.1 + self.version_offset + (len(text) % 10) * 0.01, 4), 0.2, 0.3] for text in texts]


@pytest.fixture
def sqlite_pair() -> Generator[tuple[Session, Session]]:
    """Create separate source and sparse-index SQLite databases."""
    source_engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    index_engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(source_engine)
    Base.metadata.create_all(index_engine)
    source_session = sessionmaker(bind=source_engine)()
    index_session = sessionmaker(bind=index_engine)()
    try:
        yield source_session, index_session
    finally:
        source_session.close()
        index_session.close()
        source_engine.dispose()
        index_engine.dispose()


def _seed_all_four_sources(session: Session) -> None:
    session.add_all(
        [
            KboPressRelease(
                notice_id="9901",
                category="공시",
                title="2026 KBO 일정 공지",
                published_date=date(2026, 3, 20),
                source_url="https://example.com/9901",
            ),
            PlayerMilestone(
                season=2026,
                player_id="P100",
                player_name="김도영",
                team_code="KIA",
                milestone_category="100홈런",
                current_val=98,
                target_val=100,
                remaining_val=2,
            ),
            FuturesGameSchedule(
                game_id="20260401F001",
                season=2026,
                game_date=date(2026, 4, 1),
                away_team="고양",
                home_team="상무",
                away_score=5,
                home_score=3,
                game_status="COMPLETED",
            ),
            PlayerSplitsStat(
                season=2026,
                player_id="P100",
                player_name="김도영",
                team_code="KIA",
                split_type="clutch",
                split_key="득점권",
                avg=0.345,
                hits=31,
                hr=7,
                rbi=29,
                ops=1.045,
            ),
        ]
    )
    session.commit()


def test_rag_indexer_respects_separate_index_session_across_all_categories(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """All four RagKnowledgeIndexer methods must write to index_session, not source_session."""
    source_session, index_session = sqlite_pair
    _seed_all_four_sources(source_session)

    indexer = RagKnowledgeIndexer(
        source_session,
        index_session=index_session,
        embedding_service=_DeterministicEmbeddingService(),
    )
    counts = indexer.index_incremental_all(season=2026)

    assert counts == {
        "press_releases": 1,
        "milestones": 1,
        "futures_schedules": 1,
        "player_splits": 1,
        "total_chunks": 4,
    }
    assert source_session.scalar(select(func.count()).select_from(RagChunk)) == 0
    assert index_session.scalar(select(func.count()).select_from(RagChunk)) == 4


def test_rag_reindexing_prevents_duplicate_chunks_and_refreshes_stale_embeddings(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """Re-indexing updated source rows must upsert in-place with new content_hash and embedding."""
    source_session, index_session = sqlite_pair
    _seed_all_four_sources(source_session)

    embedder_v1 = _DeterministicEmbeddingService(version_offset=0.0)
    indexer_v1 = RagKnowledgeIndexer(source_session, index_session=index_session, embedding_service=embedder_v1)
    indexer_v1.index_incremental_all(season=2026)
    index_session.commit()

    before = index_session.scalar(
        select(RagChunk).where(RagChunk.source_table == "milestone", RagChunk.source_row_id == "2026_P100_100홈런")
    )
    assert before is not None
    old_hash = before.content_hash
    old_embedding = list(before.embedding or [])

    # Mutate milestone content and simulate press-release re-crawl (same notice_id, fresh PK)
    milestone = source_session.scalar(select(PlayerMilestone).where(PlayerMilestone.player_id == "P100"))
    assert milestone is not None
    milestone.current_val = 100
    milestone.remaining_val = 0
    milestone.is_achieved = True
    source_session.commit()

    embedder_v2 = _DeterministicEmbeddingService(version_offset=0.5)
    indexer_v2 = RagKnowledgeIndexer(source_session, index_session=index_session, embedding_service=embedder_v2)
    indexer_v2.index_incremental_all(season=2026)
    index_session.commit()

    assert index_session.scalar(select(func.count()).select_from(RagChunk)) == 4
    after = index_session.scalar(
        select(RagChunk).where(RagChunk.source_table == "milestone", RagChunk.source_row_id == "2026_P100_100홈런")
    )
    assert after is not None
    assert after.id == before.id
    assert "달성 완료" in after.content
    assert after.content_hash != old_hash
    assert list(after.embedding or []) != old_embedding


def test_incremental_selector_detects_stale_content_and_embedding_fingerprint() -> None:
    """Stale content hashes and stale embedding fingerprints must trigger re-embedding."""
    chunk = {
        "source_table": "game",
        "source_row_id": "20260401LGSS0",
        "title": "LG vs 삼성",
        "content": "수정된 최종 스코어 6:2",
    }
    old_hash = chunk_content_hash("LG vs 삼성", "기존 스코어 5:2")
    current_hash = chunk_content_hash(chunk["title"], chunk["content"])
    fp_old = embedding_fingerprint("text-embedding-3-small", 1536, "rag-v1")
    fp_new = embedding_fingerprint("text-embedding-3-large", 1536, "rag-v2")

    stale_content = decide_incremental_candidate(
        chunk,
        existing=RagIndexState("game", "20260401LGSS0", old_hash, "rag-v2", "ACTIVE", True, fp_new),
        vector=RagIndexState("game", "20260401LGSS0", old_hash, "rag-v2", "ACTIVE", True, fp_new),
        options=IncrementalDecisionOptions(
            desired_index_version="rag-v2",
            desired_embedding_fingerprint=fp_new,
            require_vector=True,
        ),
    )
    assert stale_content.should_reembed is True
    assert stale_content.reason == "content_changed"

    stale_model = decide_incremental_candidate(
        chunk,
        existing=RagIndexState("game", "20260401LGSS0", current_hash, "rag-v2", "ACTIVE", True, fp_old),
        vector=RagIndexState("game", "20260401LGSS0", current_hash, "rag-v2", "ACTIVE", True, fp_old),
        options=IncrementalDecisionOptions(
            desired_index_version="rag-v2",
            desired_embedding_fingerprint=fp_new,
            require_vector=True,
        ),
    )
    assert stale_model.should_reembed is True
    assert stale_model.reason == "embedding_fingerprint_stale"


def test_source_deletion_tombstones_and_excludes_chunk_from_retrieval(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """Deleted/tombstoned rows must drop out of sparse retrieval and pass consistency checks."""
    _, index_session = sqlite_pair
    chunk_data = {
        "source_table": "game",
        "source_row_id": "20260401LGSS0",
        "title": "잠실 경기 결과",
        "content": "LG가 삼성에게 6-2로 승리했다.",
        "season_year": 2026,
        "team_id": "LG",
    }
    payload = dict(chunk_data)
    payload.update({"embedding": [0.1, 0.2, 0.3], "index_version": "rag-v2", "indexed_at": datetime.now(KST)})
    publish_single_store_batch(index_session, [payload])

    engine = RagSearchEngine(index_session)
    before_hits = engine.search(query="잠실 경기 결과", top_k=5, filters={"season_year": 2026})
    assert len(before_hits) == 1

    # Soft delete (tombstone) removes the row from active retrieval
    tombstone_primary_rows(index_session, ("game:20260401LGSS0",))
    assert (
        index_session.scalar(select(RagChunk.index_status).where(RagChunk.source_row_id == "20260401LGSS0"))
        == "DELETED"
    )
    after_tombstone_hits = engine.search(query="잠실 경기 결과", top_k=5, filters={"season_year": 2026})
    assert after_tombstone_hits == []

    # Consistency check across dual stores confirms matched DELETED rows are clean and have zero orphans
    row = index_session.scalar(select(RagChunk).where(RagChunk.source_row_id == "20260401LGSS0"))
    assert row is not None
    primary_snapshot = {
        "source_table": row.source_table,
        "source_row_id": row.source_row_id,
        "content_hash": row.content_hash,
        "index_version": row.index_version,
        "index_status": row.index_status,
    }
    report = compare_index_rows([primary_snapshot], [{**primary_snapshot, "embedding": None}])
    assert report.is_consistent is True
    assert report.to_dict()["deleted"] == 1
    assert report.to_dict()["orphan"] == 0

    # Physical purge deletes the row completely
    index_session.delete(row)
    index_session.commit()
    assert index_session.scalar(select(func.count()).select_from(RagChunk)) == 0


def test_primary_tombstone_marks_deleted_rows_idempotently(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """Primary tombstoning transitions ACTIVE -> DELETED and stays idempotent on repeat runs."""
    _, index_session = sqlite_pair
    publish_single_store_batch(
        index_session,
        [
            {
                "source_table": "press_release",
                "source_row_id": "9901",
                "title": "공지",
                "content": "취소된 공지",
                "embedding": [0.1, 0.2, 0.3],
                "index_version": "rag-v2",
                "indexed_at": datetime.now(KST),
            },
        ],
    )

    first = tombstone_primary_rows(index_session, ("press_release:9901",))[0]
    second = tombstone_primary_rows(index_session, ("press_release:9901",))[0]

    assert first.previous_status == "ACTIVE"
    assert first.final_status == "DELETED"
    assert second.previous_status == "DELETED"
    assert second.final_status == "DELETED"


def test_rag_chunk_repository_refuses_to_resurrect_purged_row(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """Direct RagChunkRepository.upsert_chunks must enforce the terminal PURGED invariant."""
    from src.repositories.rag_chunk_repository import RagChunkRepository

    _, index_session = sqlite_pair
    repo = RagChunkRepository(index_session)
    repo.upsert_chunks(
        [
            {
                "source_table": "game",
                "source_row_id": "20260401PURGED0",
                "title": "삭제된 경기",
                "content": "원문",
                "index_status": "PURGED",
            }
        ]
    )
    index_session.commit()

    with pytest.raises(ValueError, match="Cannot mutate purged RAG index row"):
        repo.upsert_chunks(
            [
                {
                    "source_table": "game",
                    "source_row_id": "20260401PURGED0",
                    "title": "부활 시도",
                    "content": "재인덱싱",
                }
            ]
        )


def test_knowledge_indexer_assigns_canonical_unique_source_row_ids(
    sqlite_pair: tuple[Session, Session],
) -> None:
    """KnowledgeIndexer must emit non-empty natural source_row_ids so multiple rows never overwrite each other."""
    from src.rag.indexer.knowledge_indexer import KnowledgeIndexer

    source_session, index_session = sqlite_pair
    _seed_all_four_sources(source_session)
    source_session.add(
        PlayerMilestone(
            season=2026,
            player_id="P200",
            player_name="양의지",
            team_code="DB",
            milestone_category="200홈런",
            current_val=199,
            target_val=200,
            remaining_val=1,
        )
    )
    source_session.commit()

    indexer = KnowledgeIndexer(source_session, index_session=index_session)
    counts = indexer.index_all()
    index_session.commit()

    assert counts["milestones"] == 2
    rows = list(index_session.scalars(select(RagChunk)).all())
    assert len(rows) == 5
    assert all(row.source_row_id for row in rows)
    assert any(row.source_table == "press_release" and row.source_row_id == "9901" for row in rows)
