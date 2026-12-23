"""pgvector 코사인 유사도 검색 레포지토리.

pgvector DB에 저장된 rag_chunks 테이블에서
쿼리 벡터와의 코사인 유사도를 기준으로 상위 K개 청크를 검색합니다.
"""

from __future__ import annotations

import contextlib
import json
import logging
from datetime import date as dt_date
from typing import TYPE_CHECKING, Any

from sqlalchemy import String, bindparam, func, or_, select, text
from sqlalchemy.exc import SQLAlchemyError

from src.constants import (
    RAG_DENSE_DISTANCE_OPERATOR,
    RAG_DENSE_VECTOR_TYPE,
    RAG_EMBEDDING_DIMENSION,
)
from src.db.vector_engine import get_vector_session, is_pgvector_available
from src.models.rag_chunk_vector import RagChunkVector
from src.services.rag_index_identity import (
    ACTIVE_INDEX_STATUS,
    RETRIEVABLE_INDEX_STATUSES,
    chunk_content_hash,
    current_index_version,
)
from src.services.rag_vector_reactivation import (
    CLEANUP_TOMBSTONE_META_KEY,
    get_reactivation_columns,
)

if TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import BinaryExpression, TextClause

logger = logging.getLogger(__name__)

_SEARCH_EXCEPTIONS = (SQLAlchemyError, RuntimeError, ValueError, TypeError)

#: How many ids an ``IN`` narrowing may carry. Above this the scalar filter is not
#: selective enough for the list to help: the approximate index has plenty of
#: candidates that satisfy it, and a 20k-element ``IN`` costs more than it saves.
_MAX_EXACT_ID_FILTER = 20_000

#: How many IVF lists a search visits. pgvector's default is 1 -- one list out of
#: the 100 the index is built with. Measured against the live index (377k rows,
#: lists=100) on 2026-10-29: probes=1 returned the wrong chunks and missed the
#: season-stat row entirely at 1,684ms, while probes=5 found it in the top 3 at
#: 1,663ms -- the same cost. probes=10 and 20 cost 6-7x more for one place of
#: ranking. Recall is the point of a search; the default was sampling.
#:
#: This is the operative knob: after the 2026-12-13 restore the production dense
#: index is the ivfflat index ``idx_rag_chunks_embedding_ivfflat`` (lists=100,
#: 2,959MB), and the value is calibrated for that list count. Raising ``lists``
#: lowers the fraction of the index one probe visits, so a rebuild has to
#: re-measure this rather than carry the number over.
ANN_PROBES = 5

#: How many candidates the HNSW graph search explores. This is the HNSW equivalent of
#: ``ANN_PROBES`` and it has to be set for the same reason: pgvector's default is 40,
#: and on the index built 2026-10-31 (m=8, ef_construction=32, 2.9 GB) that default
#: returned **0 of the exact top 15** for a real query. Measured on the same query:
#: default 40 -> 0/15 at 66 ms; 100 -> 0/15; **200 -> 15/15 at 88 ms**; 400 -> 15/15.
#: The two index kinds are chosen by the planner, so both parameters are set -- a
#: search that silently runs on HNSW's default is a search that returns the wrong
#: rows quickly, which is worse than the slow one it replaced.
#:
#: The planner currently has no HNSW index to pick, so this is not the operative
#: knob -- it is retained because the parameter is cheap to set and because the
#: next index experiment must not silently inherit pgvector's default if it builds
#: one.
ANN_EF_SEARCH = 200


def _configure_ann_probes(session: Session) -> None:
    """Raise this transaction's ANN search effort for whichever index is used.

    ``SET`` is only accepted once the vector extension is loaded in the session, so
    the first statement on a fresh connection can be rejected. That is not fatal --
    the query still runs with the server default -- but the server default is *not*
    a safe fallback: ``ivfflat.probes=1`` visits one list out of a hundred, and
    ``hnsw.ef_search=40`` returned none of the correct rows in the measurement above.
    Loading a value first registers the GUCs, and then both settings apply to the
    query that follows.

    Args:
        session: The session the search will run on.

    """
    try:
        session.execute(text("SELECT NULL::vector"))
    except SQLAlchemyError:
        logger.warning("vector extension not loadable in this session; ANN settings not applied")
        return
    for setting, value in (("ivfflat.probes", ANN_PROBES), ("hnsw.ef_search", ANN_EF_SEARCH)):
        try:
            session.execute(text(f"SET LOCAL {setting} = {value}"))
        except SQLAlchemyError:
            logger.warning("%s not applied; the search will use pgvector's default", setting)


def _dense_distance_expr(query_vector: list[float]) -> TextClause:
    """Return the cosine distance expression the dense index was built for.

    pgvector matches a query to an index by expression, and the expression
    includes the cast applied to the indexed column. The production index is
    ``idx_rag_chunks_embedding_ivfflat (embedding vector_cosine_ops)``, so the
    query has to order by the *bare* column: ``embedding <=> <vector>``.

    The 2026-12-07 D-1 fix cast both sides to ``halfvec`` because the only
    index at the time was a halfvec HNSW expression index. The database was
    then restored to its 2026-11-02 snapshot on 2026-12-13, which left the
    catalog with the plain vector index only -- and the halfvec cast became the
    thing that disabled it (``EXPLAIN``: ``Parallel Seq Scan`` over the 2.9 GB
    heap where the plain form was an ``Index Scan``). Both directions of that
    disagreement look the same from the outside: a query that answers, slowly.

    The query vector travels as a text bind parameter and is cast by the
    server rather than through pgvector's bind processor, which keeps the
    right-hand side a plain vector value and the index usable.

    The cast type and the distance operator are read from ``src.constants``
    because the index audit derives its requirement from the same declaration;
    a shape change there moves both at once instead of leaving one behind.

    Args:
        query_vector: Query embedding components (1536 dims in production).

    Returns:
        A text clause computing cosine distance (0 = identical, 2 = opposite).

    """
    vector_text = "[" + ",".join(repr(float(value)) for value in query_vector) + "]"
    return text(
        f"rag_chunks.embedding {RAG_DENSE_DISTANCE_OPERATOR} "
        f"CAST(:qv_text AS {RAG_DENSE_VECTOR_TYPE}({RAG_EMBEDDING_DIMENSION}))"
    ).bindparams(bindparam("qv_text", value=vector_text, type_=String))


def _game_date_condition(game_date: dt_date) -> BinaryExpression:
    """Condition matching a chunk by game date, from column or metadata.

    Game-based chunks built before the date column was populated carry the
    date only in ``meta`` (measured 2026-12-07: PBP 0/158,857 in the column,
    158,857/158,857 in meta; game 31/25,314 vs 25,314 in meta). Accepting
    either source keeps those rows reachable without a data backfill; newly
    built chunks populate both.
    """
    return or_(
        RagChunkVector.game_date == game_date,
        RagChunkVector.meta["game_date"].as_string() == game_date.isoformat(),
    )


def _team_condition(team_id: str) -> BinaryExpression:
    """Condition matching a chunk by team, from column or game metadata.

    ``game`` chunks represent both teams and leave ``team_id`` NULL by
    construction, carrying ``home_team``/``away_team`` in meta instead.
    Matching any of the three keeps a one-team filter from silently
    returning zero dense candidates for game questions.
    """
    return or_(
        RagChunkVector.team_id == team_id,
        RagChunkVector.meta["home_team"].as_string() == team_id,
        RagChunkVector.meta["away_team"].as_string() == team_id,
    )


def _scalar_filter_conditions(source_table: str | None, game_date: str | None) -> list[object] | None:
    """Return the conditions an ``IN`` narrowing would read ids through, or None.

    ``None`` means there is no scalar filter, so there is nothing to narrow by and
    the caller should run its statement unchanged.

    Args:
        source_table: Source-table filter, if the search carried one.
        game_date: Game-date filter, if the search carried one.

    Returns:
        Bound conditions for ``select(RagChunkVector.id)``, or None.

    """
    if source_table is None:
        return None
    conditions: list[object] = [
        RagChunkVector.source_table == source_table,
        RagChunkVector.embedding.is_not(None),
    ]
    if game_date:
        parsed = _coerce_game_date(game_date)
        if parsed is not None:
            conditions.append(_game_date_condition(parsed))
    return conditions


def _filtered_ids(session: Session, conditions: list[object]) -> list[int] | None:
    """Return the ids the conditions select, or None when they select too many.

    Args:
        session: Session the ids are read from.
        conditions: Conditions built by :func:`_scalar_filter_conditions`.

    Returns:
        The matching ids; an empty list when nothing matches (the caller
        short-circuits instead of running the approximate query, audit D-9),
        or None when the filter is not selective enough for an IN list.

    """
    total = int(session.execute(select(func.count()).select_from(RagChunkVector).where(*conditions)).scalar() or 0)
    if total == 0:
        return []
    if total > _MAX_EXACT_ID_FILTER:
        return None
    return list(session.execute(select(RagChunkVector.id).where(*conditions)).scalars().all())


def _coerce_game_date(value: object) -> dt_date | None:
    """Turn a ``game_date`` filter value into the date the column stores.

    The parameter is documented and typed as a ``YYYY-MM-DD`` string, but the
    column is ``DATE`` -- so binding the string straight into the comparison
    produced ``operator does not exist: date = character varying`` and every
    search failed, exactly as the missing-column error had before it. The
    string form is kept at the API boundary because that is what callers pass;
    the conversion belongs here, next to the column.

    An unusable value returns ``None`` so the caller can drop the filter rather
    than fail the whole search: a mistyped date should narrow the results, not
    turn a working query into an error. The caller warns when it drops one.

    Args:
        value: A ``date``, a ``YYYY-MM-DD`` string (optionally with a time), or None.

    Returns:
        The date, or None when it cannot be read as one.

    """
    if value is None:
        return None
    if isinstance(value, dt_date):
        return value
    text_value = str(value).strip()
    if not text_value:
        return None
    try:
        return dt_date.fromisoformat(text_value[:10])
    except ValueError:
        return None


def _has_tombstone_marker(existing: RagChunkVector | None) -> bool:
    """Return whether an existing vector chunk carries the cleanup tombstone marker."""
    if existing is None or not existing.meta:
        return False
    if isinstance(existing.meta, dict):
        return bool(existing.meta.get(CLEANUP_TOMBSTONE_META_KEY))
    if isinstance(existing.meta, str):
        with contextlib.suppress(json.JSONDecodeError, ValueError):
            parsed = json.loads(existing.meta)
            if isinstance(parsed, dict):
                return bool(parsed.get(CLEANUP_TOMBSTONE_META_KEY))
    return False


def _build_upsert_meta(chunk_data: dict[str, Any], *, has_marker: bool, index_status: str) -> dict[str, Any]:
    """Build metadata dict preserving or stripping the cleanup tombstone marker."""
    new_meta = dict(chunk_data.get("meta") or {})
    if has_marker:
        if index_status != ACTIVE_INDEX_STATUS:
            new_meta[CLEANUP_TOMBSTONE_META_KEY] = True
        else:
            new_meta.pop(CLEANUP_TOMBSTONE_META_KEY, None)
    return new_meta


def _apply_chunk_tombstone_reactivation(session: Session, existing_id: int) -> None:
    """Reactivate tombstoned chunk columns after an ACTIVE flush."""
    session.flush()
    target_cols = get_reactivation_columns(session)
    set_clauses: list[str] = []
    if "is_active" in target_cols:
        set_clauses.append("is_active = true")
    if "valid_to" in target_cols:
        set_clauses.append("valid_to = NULL")
    if set_clauses:
        stmt = text(
            f"UPDATE rag_chunks SET {', '.join(set_clauses)} "  # noqa: S608
            f"WHERE id = :id AND index_status = 'ACTIVE'"
        )
        session.execute(stmt, {"id": existing_id})


class VectorSearchRepository:
    """pgvector 코사인 유사도 기반 청크 검색 및 upsert."""

    @staticmethod
    def _update_existing_chunk(  # noqa: PLR0913
        existing: RagChunkVector,
        chunk_data: dict[str, Any],
        title: str | None,
        content: str,
        content_hash: str,
        index_version: str,
        index_status: str,
        indexed_at: datetime | None,
        meta: dict[str, Any],
    ) -> None:
        existing.title = title
        existing.content = content
        existing.embedding = chunk_data.get("embedding")
        existing.meta = meta
        existing.team_id = chunk_data.get("team_id")
        existing.player_id = chunk_data.get("player_id")
        existing.season_year = chunk_data.get("season_year")
        existing.document_type = chunk_data.get("document_type")
        existing.game_date = chunk_data.get("game_date")
        existing.published_at = chunk_data.get("published_at")
        existing.source_url = chunk_data.get("source_url")
        existing.language = chunk_data.get("language")
        existing.league_type_code = chunk_data.get("league_type_code")
        existing.content_hash = content_hash
        existing.index_version = index_version
        existing.index_status = index_status
        existing.indexed_at = indexed_at

    @staticmethod
    def _insert_new_chunk(  # noqa: PLR0913
        session: Session,
        chunk_data: dict[str, Any],
        source_table: str,
        source_row_id: str,
        title: str | None,
        content: str,
        content_hash: str,
        index_version: str,
        index_status: str,
        indexed_at: datetime | None,
        meta: dict[str, Any],
    ) -> None:
        session.add(
            RagChunkVector(
                source_table=source_table,
                source_row_id=source_row_id,
                title=title,
                content=content,
                embedding=chunk_data.get("embedding"),
                meta=meta,
                team_id=chunk_data.get("team_id"),
                player_id=chunk_data.get("player_id"),
                season_year=chunk_data.get("season_year"),
                document_type=chunk_data.get("document_type"),
                game_date=chunk_data.get("game_date"),
                published_at=chunk_data.get("published_at"),
                source_url=chunk_data.get("source_url"),
                language=chunk_data.get("language"),
                league_type_code=chunk_data.get("league_type_code"),
                content_hash=content_hash,
                index_version=index_version,
                index_status=index_status,
                indexed_at=indexed_at,
            )
        )

    def search_by_cosine(  # noqa: PLR0913 (public 검색 API 호환성 유지)
        self,
        query_vector: list[float],
        top_k: int = 5,
        team_id: str | None = None,
        season_year: int | None = None,
        source_table: str | None = None,
        league_type_code: int | None = None,
        document_type: str | None = None,
        game_date: str | None = None,
        player_id: str | None = None,
        index_version: str | None = None,
    ) -> list[dict[str, Any]]:
        """코사인 거리 기준으로 유사한 청크를 검색합니다.

        Args:
            query_vector: 검색 쿼리의 1536차원 임베딩.
            top_k: 반환할 최대 결과 수.
            team_id: 팀 코드 필터 (선택).
            season_year: 시즌 연도 필터 (선택).
            source_table: 소스 테이블 필터 (선택).
            player_id: 선수 ID 필터 (선택).
            league_type_code: 리그 레벨 코드 필터 (선택).
            document_type: 문서 유형 필터 (선택).
            game_date: 대상 날짜 필터, YYYY-MM-DD 문자열 (선택).
            index_version: 인덱스 버전 필터 (선택).

        Returns:
            유사도 점수(score, 높을수록 유사)와 청크 데이터를 담은 dict 리스트.

        """
        if not is_pgvector_available():
            logger.warning("pgvector not available — returning empty results")
            return []
        try:
            with get_vector_session() as session:
                return self._execute_search(
                    session,
                    query_vector,
                    top_k,
                    team_id,
                    season_year,
                    source_table,
                    league_type_code,
                    document_type,
                    game_date,
                    player_id,
                    index_version,
                )
        except _SEARCH_EXCEPTIONS:
            logger.exception("Vector similarity search failed")
            return []

    def _execute_search(  # noqa: PLR0913 (search_by_cosine과 동일 서명 유지)
        self,
        session: Session,
        query_vector: list[float],
        top_k: int,
        team_id: str | None,
        season_year: int | None,
        source_table: str | None,
        league_type_code: int | None,
        document_type: str | None,
        game_date: str | None,
        player_id: str | None,
        index_version: str | None,
    ) -> list[dict[str, Any]]:
        _configure_ann_probes(session)

        # Cosine distance in the shape the dense index covers: 0 = identical,
        # 2 = opposite. The score exposed to callers is 1 - distance, derived
        # in _load_search_results.
        distance_expr = _dense_distance_expr(query_vector)

        stmt = select(RagChunkVector, distance_expr)

        if team_id:
            stmt = stmt.where(_team_condition(team_id))
        if season_year:
            stmt = stmt.where(RagChunkVector.season_year == season_year)
        if source_table:
            stmt = stmt.where(RagChunkVector.source_table == source_table)
        if player_id:
            stmt = stmt.where(RagChunkVector.player_id == player_id)
        if league_type_code is not None:
            stmt = stmt.where(RagChunkVector.league_type_code == league_type_code)
        if document_type:
            stmt = stmt.where(RagChunkVector.document_type == document_type)
        if game_date:
            parsed_game_date = _coerce_game_date(game_date)
            if parsed_game_date is None:
                # Drop the filter rather than fail the search: a mistyped date
                # should narrow results, not turn a working query into an error.
                logger.warning("Ignoring unusable game_date filter: %r", game_date)
            else:
                stmt = stmt.where(_game_date_condition(parsed_game_date))
        if index_version:
            stmt = stmt.where(RagChunkVector.index_version == index_version)

        stmt = stmt.where(
            or_(
                RagChunkVector.index_status.is_(None),
                RagChunkVector.index_status.in_(tuple(RETRIEVABLE_INDEX_STATUSES)),
            )
        )

        # 임베딩이 NULL인 행 제외
        stmt = stmt.where(RagChunkVector.embedding.is_not(None))
        stmt = stmt.order_by(distance_expr).limit(top_k)

        return self._load_filtered_search_results(session, stmt, source_table, game_date)

    @staticmethod
    def _load_search_results(session: Session, stmt: object) -> list[dict[str, Any]]:
        """Load vector rows from a prepared statement (entity, distance) pairs."""
        results: list[dict[str, Any]] = []
        for chunk, distance in session.execute(stmt):
            results.append(
                {
                    "id": chunk.id,
                    "chunk_id": f"{chunk.source_table}:{chunk.source_row_id}",
                    "title": chunk.title,
                    "content": chunk.content,
                    "source_table": chunk.source_table,
                    "source_row_id": chunk.source_row_id,
                    "team_id": chunk.team_id,
                    "player_id": chunk.player_id,
                    "season_year": chunk.season_year,
                    "document_type": chunk.document_type,
                    "game_date": str(chunk.game_date) if chunk.game_date else None,
                    "published_at": chunk.published_at.isoformat() if chunk.published_at else None,
                    "source_url": chunk.source_url,
                    "language": chunk.language,
                    "content_hash": chunk.content_hash,
                    "index_version": chunk.index_version,
                    "index_status": chunk.index_status,
                    "indexed_at": chunk.indexed_at.isoformat() if chunk.indexed_at else None,
                    "score": round(1 - float(distance), 4),
                    "meta": chunk.meta or {},
                }
            )
        return results

    @classmethod
    def _load_filtered_search_results(
        cls,
        session: Session,
        stmt: object,
        source_table: str | None,
        game_date: str | None,
    ) -> list[dict[str, Any]]:
        """Load the rows a filtered vector search selects, without disabling indexes.

        This used to run ``SET LOCAL enable_indexscan = off`` when the filter was a
        date-scoped source with a ``game_date``, so that the day's rows were scanned
        exactly instead of approximately. Measured 2026-10-30, that trade was worse
        than the approximation it avoided:

        * the same predicate through ``idx_rag_chunks_game_date`` costs **0.049 ms**
          with index scans on and **91.7 ms** with them off -- ``enable_indexscan``
          does not stop a bitmap scan, so the day still came through
          ``idx_rag_chunks_game_date``, just through the slower path;
        * when the filter carried no ``game_date``, nothing could be bitmapped and
          the scan became a sequential read of the whole 3.1 GB heap: measured
          **300 s timeout** on the production table.

        The exactness it was buying is available by a cheaper route: read the ids the
        scalar predicate selects (through the same B-tree, ~0.05 ms), then hand them
        to the distance query as an ``IN`` list. The planner keeps every index, the
        distance is computed only for rows the filter actually admits, and no
        approximation is involved -- so the fallback retry is gone with it.

        A filter that admits more rows than ``_MAX_EXACT_ID_FILTER`` is not selective
        enough for an ``IN`` list to help; the statement runs unchanged and the
        approximate index chooses among enough candidates for that to be fine.
        """
        conditions = _scalar_filter_conditions(source_table, game_date)
        if conditions is not None:
            ids = _filtered_ids(session, conditions)
            if ids is not None:
                stmt = stmt.where(RagChunkVector.id.in_(ids))
        return cls._load_search_results(session, stmt)

    def upsert_chunk(self, session: Session, chunk_data: dict[str, Any]) -> None:
        """단일 RAG 청크를 upsert합니다 (source_table + source_row_id 기준).

        Args:
            session: pgvector DB 세션.
            chunk_data: 청크 데이터 dict (content, source_table, source_row_id 필수).

        """
        source_table = chunk_data["source_table"]
        source_row_id = chunk_data["source_row_id"]
        title = chunk_data.get("title")
        content = chunk_data["content"]
        content_hash = chunk_data.get("content_hash") or chunk_content_hash(title, content)
        index_version = chunk_data.get("index_version") or current_index_version()
        index_status = chunk_data.get("index_status") or ACTIVE_INDEX_STATUS
        indexed_at = chunk_data.get("indexed_at")

        existing = session.scalar(
            select(RagChunkVector)
            .where(
                RagChunkVector.source_table == source_table,
                RagChunkVector.source_row_id == source_row_id,
            )
            .with_for_update()
        )

        has_marker = _has_tombstone_marker(existing)
        new_meta = _build_upsert_meta(chunk_data, has_marker=has_marker, index_status=index_status)

        if existing:
            self._update_existing_chunk(
                existing,
                chunk_data=chunk_data,
                title=title,
                content=content,
                content_hash=content_hash,
                index_version=index_version,
                index_status=index_status,
                indexed_at=indexed_at,
                meta=new_meta,
            )
        else:
            self._insert_new_chunk(
                session,
                chunk_data=chunk_data,
                source_table=source_table,
                source_row_id=source_row_id,
                title=title,
                content=content,
                content_hash=content_hash,
                index_version=index_version,
                index_status=index_status,
                indexed_at=indexed_at,
                meta=new_meta,
            )

        if has_marker and index_status == ACTIVE_INDEX_STATUS and existing and existing.id:
            _apply_chunk_tombstone_reactivation(session, existing.id)

    def count_chunks(self, source_table: str | None = None) -> int:
        """저장된 청크 수를 반환합니다.

        Args:
            source_table: 특정 소스 테이블로 제한 (선택).

        Returns:
            청크 총 개수.

        """
        try:
            with get_vector_session() as session:
                stmt = select(RagChunkVector)
                if source_table:
                    stmt = stmt.where(RagChunkVector.source_table == source_table)
                return (
                    session.execute(select(RagChunkVector.id).select_from(stmt.subquery())).rowcount
                    or session.query(RagChunkVector)
                    .filter(
                        RagChunkVector.source_table == source_table if source_table else RagChunkVector.id.is_not(None)
                    )
                    .count()
                )
        except _SEARCH_EXCEPTIONS:
            return 0

    def search_similar(
        self,
        query_vector: list[float],
        top_k: int = 5,
        category: str | None = None,  # noqa: ARG002 (compat with dense retriever)
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Compatibility wrapper for dense retriever - delegates to search_by_cosine."""
        if filters is None:
            filters = {}
        return self.search_by_cosine(
            query_vector=query_vector,
            top_k=top_k,
            source_table=filters.get("source_table"),
            team_id=filters.get("team_id"),
            season_year=filters.get("season_year"),
            player_id=filters.get("player_id"),
            league_type_code=filters.get("league_type_code"),
            document_type=filters.get("document_type"),
            game_date=filters.get("game_date"),
        )
