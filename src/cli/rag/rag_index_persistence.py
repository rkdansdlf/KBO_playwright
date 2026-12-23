"""Embedding validation, incremental index state loading, and batch persistence for RAG builds.

Extracted from :mod:`src.cli.rag.build_rag_index`. The PostgreSQL stores are the
only targets: there is no Oracle branch here, so a batch is published either
through the shared ``rag_chunks`` table or through a paired vector session.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import select

from src.cli.rag.build_rag_targets import IncrementalSelectionOptions
from src.constants import KST, RAG_EMBEDDING_DIMENSION
from src.services.rag_incremental_selection import (
    IncrementalDecisionOptions,
    RagIndexState,
    decide_incremental_candidate,
    embedding_fingerprint,
    index_state_from_projection,
)
from src.services.rag_index_identity import chunk_content_hash, current_index_version

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

# 임베딩 배치 크기: API 호출 당 처리할 청크 수.
_BATCH_SIZE = max(1, int(os.getenv("RAG_EMBED_BATCH_SIZE", "50")))
# DB 커밋 간격
_COMMIT_EVERY = 100


def _embedding_service(mode: str, *, cache_enabled: bool = True) -> object:
    """Build the configured or offline deterministic embedding provider."""
    if mode == "deterministic":
        from src.services.rag_eval_corpus import DeterministicEmbeddingService

        return DeterministicEmbeddingService()
    if mode != "configured":
        err_mode = f"Unsupported embedding mode: {mode}"
        raise ValueError(err_mode)
    from src.services.embedding_service import EmbeddingService

    return EmbeddingService(cache_enabled=cache_enabled)


def _validate_embeddings(embeddings: list[list[float]], expected_count: int) -> None:
    """Reject incomplete or zero-vector batches before index persistence."""
    if len(embeddings) != expected_count:
        message = (
            f"Embedding provider returned {len(embeddings)} vectors for {expected_count} chunks; refusing to index."
        )
        raise RuntimeError(message)
    if any(not embedding or all(value == 0.0 for value in embedding) for embedding in embeddings):
        message = "Embedding provider returned an empty or zero vector; refusing to index."
        raise RuntimeError(message)


def _dedupe_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """배치 내 동일 키(source_table + source_row_id) 중복을 제거합니다 (마지막 항목 유지)."""
    deduped: dict[tuple[str, str], dict[str, Any]] = {}
    for chunk in batch:
        deduped[(chunk["source_table"], chunk["source_row_id"])] = chunk
    return list(deduped.values())


def _state_from_index_row(row: Sequence[object]) -> RagIndexState:
    """Normalize a sparse or vector index projection."""
    return index_state_from_projection(row)


def _load_index_states(index_session: Session, source_table: str | None) -> dict[tuple[str, str], RagIndexState]:
    """Load canonical sparse states used by incremental selection."""
    from src.models.rag_chunk import RagChunk

    statement = select(
        RagChunk.source_table,
        RagChunk.source_row_id,
        RagChunk.content_hash,
        RagChunk.index_version,
        RagChunk.index_status,
        RagChunk.embedding.is_not(None).label("embedding_present"),
        RagChunk.meta,
    )
    if source_table:
        statement = statement.where(RagChunk.source_table == source_table)
    return {
        state.key: state for state in (_state_from_index_row(row) for row in index_session.execute(statement).all())
    }


def _load_vector_play_identities(vector_session: Session, source_table: str) -> frozenset:
    """Load the play identities of ACTIVE vector rows, whatever key or team code they were stored under."""
    from src.models.rag_chunk_vector import RagChunkVector
    from src.services.rag_play_identity import play_identity

    statement = (
        select(RagChunkVector.content)
        .where(RagChunkVector.source_table == source_table)
        .where(RagChunkVector.index_status == "ACTIVE")
    )
    identities = (play_identity(text_value or "") for text_value in vector_session.execute(statement).scalars())
    return frozenset(identity for identity in identities if identity is not None)


def _load_vector_content_hashes(vector_session: Session, source_table: str) -> frozenset[str]:
    """Load the content hashes the vector store holds as ACTIVE rows, across every identity key.

    Keyed by content rather than identity, so a play embedded under a legacy key still counts.
    """
    from src.models.rag_chunk_vector import RagChunkVector

    statement = (
        select(RagChunkVector.content_hash)
        .where(RagChunkVector.source_table == source_table)
        .where(RagChunkVector.index_status == "ACTIVE")
        .where(RagChunkVector.content_hash.is_not(None))
        .distinct()
    )
    return frozenset(hash_ for hash_ in vector_session.execute(statement).scalars().all() if hash_ is not None)


def _load_vector_states(vector_session: Session, source_table: str | None) -> dict[tuple[str, str], RagIndexState]:
    """Load vector states used when sparse and vector stores are separated."""
    from src.models.rag_chunk_vector import RagChunkVector

    statement = select(
        RagChunkVector.source_table,
        RagChunkVector.source_row_id,
        RagChunkVector.content_hash,
        RagChunkVector.index_version,
        RagChunkVector.index_status,
        RagChunkVector.embedding.is_not(None).label("embedding_present"),
        RagChunkVector.meta,
    )
    if source_table:
        statement = statement.where(RagChunkVector.source_table == source_table)
    return {
        state.key: state for state in (_state_from_index_row(row) for row in vector_session.execute(statement).all())
    }


def load_incremental_index_states(
    index_session: Session,
    source_table: str | None,
) -> dict[tuple[str, str], RagIndexState]:
    """Load canonical states for a read-only planner."""
    return _load_index_states(index_session, source_table)


def load_incremental_vector_states(
    vector_session: Session,
    source_table: str | None,
) -> dict[tuple[str, str], RagIndexState]:
    """Load vector states for a read-only planner."""
    return _load_vector_states(vector_session, source_table)


def _embedding_fingerprint_for_service(embedding_service: object) -> str | None:
    """Return the configured embedding fingerprint when all contract fields exist."""
    model = getattr(embedding_service, "model_name", None)
    if callable(model):
        model = model()
    if not model:
        from src.services.embedding_service import DEFAULT_OPENROUTER_EMBEDDING_MODEL

        model = os.getenv("EMBEDDING_MODEL", DEFAULT_OPENROUTER_EMBEDDING_MODEL)
    dimension = getattr(embedding_service, "dimension", RAG_EMBEDDING_DIMENSION)
    chunking_version = os.getenv("RAG_CHUNKING_VERSION", "rag-v1")
    return embedding_fingerprint(model, dimension, chunking_version)


def _load_presence_sets(selection: IncrementalSelectionOptions) -> tuple[frozenset[str] | None, frozenset | None]:
    """Load the content hashes and play identities the vector store already holds, when requested."""
    if not (selection.content_presence or selection.play_presence):
        return None, None
    # Read the attributes once: mypy narrows a local, not an attribute, so the
    # guard below would otherwise not narrow the arguments that follow it.
    vector_session = selection.vector_session
    source_table = selection.source_table
    if vector_session is None or source_table is None:
        message = "content presence needs a vector session and a single source table"
        raise ValueError(message)
    present_content_hashes = (
        _load_vector_content_hashes(vector_session, source_table) if selection.content_presence else None
    )
    present_play_identities = (
        _load_vector_play_identities(vector_session, source_table) if selection.play_presence else None
    )
    return present_content_hashes, present_play_identities


def _skip_existing_index_rows(
    chunk_iter: Iterator[dict[str, Any]],
    index_session: Session,
    options: IncrementalSelectionOptions | None = None,
    *,
    source_table: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield chunks whose content, version, lifecycle, or vector state is stale."""
    if options is not None and source_table is not None:
        message = "source_table cannot be combined with selection options"
        raise ValueError(message)
    selection = options or IncrementalSelectionOptions(source_table=source_table)
    canonical_states = _load_index_states(index_session, selection.source_table)
    vector_states = (
        _load_vector_states(selection.vector_session, selection.source_table)
        if selection.vector_session is not None
        else {}
    )
    present_content_hashes, present_play_identities = _load_presence_sets(selection)
    version = selection.desired_index_version or current_index_version()
    metadata_gap_count = 0
    repaired_count = 0
    blocked_count = 0
    for chunk in chunk_iter:
        key = (str(chunk.get("source_table") or ""), str(chunk.get("source_row_id") or ""))
        decision = decide_incremental_candidate(
            chunk,
            canonical_states.get(key),
            vector_states.get(key),
            IncrementalDecisionOptions(
                desired_index_version=version,
                desired_embedding_fingerprint=selection.desired_embedding_fingerprint,
                require_vector=selection.vector_session is not None,
                require_primary_embedding=selection.vector_session is None,
                vector_key_presence=selection.vector_key_presence,
                present_content_hashes=present_content_hashes,
                present_play_identities=present_play_identities,
            ),
        )
        if decision.blocked:
            blocked_count += 1
            logger.debug("RAG incremental candidate blocked: %s (%s)", decision.source_key, decision.reason)
            continue
        if decision.metadata_repair and not decision.should_reembed:
            if not selection.repair_legacy_fingerprint:
                metadata_gap_count += 1
                continue
            # The approved repair is a re-embed, not a metadata stamp. The row's
            # content, version, and vector are healthy, so the fingerprint is the
            # one thing nobody measured; writing the desired value into meta
            # without producing that embedding would assert a provenance the
            # store never had. Yielding routes the row through the ordinary
            # write path, which is where both stores learn the truth.
            repaired_count += 1
            yield chunk
            continue
        if decision.should_reembed or selection.include_healthy:
            yield chunk
    if metadata_gap_count:
        logger.warning(
            "RAG incremental selection found %d legacy rows without embedding fingerprint; "
            "metadata repair was not applied (pass --repair-legacy-fingerprint to re-embed them)",
            metadata_gap_count,
        )
    if repaired_count:
        logger.info("RAG incremental selection re-embedded %d legacy rows to record their fingerprint", repaired_count)
    if blocked_count:
        logger.info("RAG incremental selection blocked %d terminal identities", blocked_count)


def _vector_store_is_the_index_store(index_session: Session) -> bool:
    """Return whether the dense index is the very table this build writes.

    ``PGVECTOR_URL`` may name the operational database, and then ``rag_chunks``
    is one table serving both roles. Publishing that batch through the dense
    row builder fails on the first insert: it writes five display columns
    (``document_type``, ``game_date``, ``published_at``, ``source_url``,
    ``language``) that the shared table keeps in ``meta`` instead.
    """
    from src.db.vector_engine import vector_store_shares_database_with

    return vector_store_shares_database_with(index_session.get_bind())


def _persist_index_batch(batch: list[dict[str, Any]], index_session: Session) -> None:
    """Publish one batch through pending and final sparse/vector states."""
    if _vector_store_is_the_index_store(index_session):
        from src.services.rag_index_propagation import publish_single_store_batch

        publish_single_store_batch(index_session, batch)
        return

    from src.db.vector_engine import get_vector_session
    from src.services.rag_index_propagation import publish_index_batch

    with get_vector_session() as vsession:
        publish_index_batch(index_session, vsession, batch)


def _process_source(  # noqa: PLR0913 -- the batch writer is injected, not global
    source_name: str,
    chunk_iter: Iterator[dict[str, Any]],
    embedding_service: object,
    index_session: Session,
    *,
    dry_run: bool,
    persist_index_batch_fn: Callable[[list[dict[str, Any]], Session], None] = _persist_index_batch,
) -> int:
    """단일 소스의 청크를 sparse/vector 인덱스에 동일하게 저장합니다."""
    total = 0
    batch: list[dict[str, Any]] = []
    embedding_fingerprint_value = _embedding_fingerprint_for_service(embedding_service)

    def _flush_batch(batch: list[dict[str, Any]]) -> None:
        nonlocal total
        if not batch:
            return
        batch = _dedupe_batch(batch)
        texts = [c["content"] for c in batch]
        embeddings = embedding_service.get_embeddings_batch(texts)  # type: ignore[attr-defined]
        _validate_embeddings(embeddings, len(batch))
        for chunk, emb in zip(batch, embeddings, strict=False):
            chunk["content_hash"] = chunk_content_hash(chunk.get("title"), str(chunk.get("content") or ""))
            if embedding_fingerprint_value:
                metadata = dict(chunk.get("meta") or {})
                metadata["embedding_fingerprint"] = embedding_fingerprint_value
                chunk["meta"] = metadata
            chunk["embedding"] = emb
            chunk["index_version"] = current_index_version()
            chunk["indexed_at"] = datetime.now(KST)

        if not dry_run:
            persist_index_batch_fn(batch, index_session)
            total += len(batch)
            if total % _COMMIT_EVERY == 0:
                logger.info("  [%s] %d 청크 저장 완료...", source_name, total)
        else:
            total += len(batch)

    for chunk in chunk_iter:
        batch.append(chunk)
        if len(batch) >= _BATCH_SIZE:
            _flush_batch(batch)
            batch = []

    if batch:
        _flush_batch(batch)

    return total


def _prepare_source_chunks(
    source_name: str,
    chunk_fn: Callable[[Session, int | None, int | None], Iterator[dict[str, Any]]],
    source_session: Session,
    season: int | None,
    limit: int | None,
) -> Iterator[dict[str, Any]]:
    """Materialize long database-backed sources before slow API calls.

    The source connection can idle out while a generator is paused between
    embedding batches. Materializing the large streaming sources first lets
    the source session release its connection before OpenRouter work begins.
    """
    chunk_iter = chunk_fn(source_session, season, limit)
    if source_name in {"markdown_docs", "kbo_definitions", "kbo_regulations", "staging_rag_chunks"}:
        return chunk_iter

    chunks = _dedupe_chunks(list(chunk_iter))
    source_session.close()
    return iter(chunks)


def _dedupe_chunks(chunks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop later chunks sharing a ``(source_table, source_row_id)`` identity.

    Source tables can hold two rows for one identity when a key column is
    NULL on both (``team_code`` on season batting rows is the observed
    case); emitting both chunks aborts the build on the unique index.
    The first emission wins, matching the order generators already use.
    """
    seen: set[tuple[Any, Any]] = set()
    unique: list[dict[str, Any]] = []
    dropped = 0
    for chunk in chunks:
        identity = (chunk.get("source_table"), chunk.get("source_row_id"))
        if identity[0] is not None and identity[1] is not None:
            if identity in seen:
                dropped += 1
                continue
            seen.add(identity)
        unique.append(chunk)
    if dropped:
        logger.warning("duplicate chunk identities dropped during preparation: %s", dropped)
    return unique


class RagIndexUnavailableError(RuntimeError):
    """A build stopped because a store it needs cannot be used.

    ``RuntimeError`` rather than ``SystemExit`` on purpose. ``SystemExit`` derives
    from ``BaseException``, so ``except SCHEDULER_JOB_EXCEPTIONS`` cannot catch
    it and a scheduler job calling :func:`main` in-process would die holding its
    tier lock with no traceback logged and no failure alert. The exit code is
    carried here and translated back to a process exit by :func:`cli_main`, so
    the CLI contract is unchanged.
    """

    def __init__(self, message: str, *, exit_code: int = 1) -> None:
        """Keep the CLI exit code alongside the reason."""
        super().__init__(message)
        self.exit_code = exit_code
