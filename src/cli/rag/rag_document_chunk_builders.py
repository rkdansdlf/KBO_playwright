"""Local Markdown and staging rag_chunks builders for RAG index construction."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from src.parsers.text_transformer import TextTransformer
from src.services.markdown_document_loader import load_local_markdown_docs, markdown_source_table

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

_DEFAULT_LANGUAGE = "ko"
_MARKDOWN_SOURCE_TABLES = ("markdown_docs", "kbo_definitions", "kbo_regulations")

# staging keyset 커서: 마지막으로 처리한 rag_chunks.id (재개용)
_STAGING_CURSOR_MAX_ID = [0]

_STAGING_COLUMNS = (
    "id, source_table, source_row_id, title, content, team_id, player_id, season_year, "
    "season_id, league_type_code, game_date, published_at, source_url, language, "
    "content_hash, index_status, is_active, meta"
)

_STAGING_LIGHTWEIGHT_QUERY = f"SELECT {_STAGING_COLUMNS} FROM rag_chunks ORDER BY id"  # noqa: S608


def _markdown_docs_root() -> Path:
    """Return the local Markdown root, allowing Docker deployments to override it."""
    default_root = Path(__file__).resolve().parents[3] / "Docs" / "baseball"
    return Path(os.getenv("KBO_MARKDOWN_DOCS_DIR", str(default_root)))


def _iter_local_markdown_chunks(
    source_table: str,
    limit: int | None,
) -> Iterator[dict[str, Any]]:
    """Yield local Markdown chunks in the shape expected by the vector repository."""
    if source_table not in _MARKDOWN_SOURCE_TABLES:
        return

    transformer = TextTransformer()
    yielded = 0
    for doc in load_local_markdown_docs(_markdown_docs_root()):
        if markdown_source_table(doc) != source_table:
            continue

        for chunk in transformer.chunk_document(doc):
            meta = dict(chunk.get("meta", {}))
            source_path = str(meta.get("source_path") or "").replace("\\", "/")
            chunk_index = meta.get("chunk_index")
            source_row_id = (
                f"{source_path}_{chunk_index - 1}"
                if source_path and isinstance(chunk_index, int)
                else str(meta.get("source_row_id", ""))
            )
            if not source_row_id:
                continue
            meta["source_table"] = source_table
            meta["document_type"] = "markdown_doc"
            yield {
                "source_table": source_table,
                "source_row_id": source_row_id,
                "title": chunk.get("title"),
                "content": chunk["content"],
                "team_id": None,
                "player_id": None,
                "season_year": None,
                "document_type": "markdown_doc",
                "game_date": None,
                "published_at": None,
                "source_url": None,
                "language": _DEFAULT_LANGUAGE,
                "league_type_code": None,
                "meta": meta,
            }
            yielded += 1
            if limit and yielded >= limit:
                return


def _iter_markdown_chunks(_session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Yield general local Markdown knowledge chunks."""
    yield from _iter_local_markdown_chunks("markdown_docs", limit)


def _iter_definition_chunks(_session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Yield local Markdown chunks containing KBO definitions."""
    yield from _iter_local_markdown_chunks("kbo_definitions", limit)


def _iter_regulation_chunks(_session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Yield local Markdown chunks containing KBO regulations."""
    yield from _iter_local_markdown_chunks("kbo_regulations", limit)


def _row_value(row: Mapping[Any, Any], *keys: str) -> object:
    """Return the first non-null value from a source row."""
    for key in keys:
        value = row.get(key)
        if value is not None:
            return value
    return None


def _row_metadata(row: Mapping[Any, Any]) -> dict[str, Any]:
    """Normalize metadata from either KBO RAG schema variant."""
    value = _row_value(row, "meta", "metadata")
    if isinstance(value, dict):
        metadata = dict(value)
    elif isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = {}
        metadata = dict(parsed) if isinstance(parsed, dict) else {}
    else:
        metadata = {}
    for key in (
        "source_type",
        "source_uri",
        "embedding_model",
        "embedding_dim",
        "embedding_version",
        "chunking_version",
        "quality_score",
    ):
        value = row.get(key)
        if value is not None:
            metadata.setdefault(key, value)
    return metadata


def _staging_query(*, skip_populated: bool, lightweight: bool, last_id: int = 0) -> str:
    """Build the staging query for the requested payload mode."""
    cursor_clause = f" AND id > {int(last_id)}" if last_id > 0 else ""
    if skip_populated:
        return f"SELECT {_STAGING_COLUMNS} FROM rag_chunks WHERE embedding IS NULL{cursor_clause} ORDER BY id"  # noqa: S608
    if lightweight:
        if last_id > 0:
            return f"SELECT {_STAGING_COLUMNS} FROM rag_chunks WHERE id > {int(last_id)} ORDER BY id"  # noqa: S608
        return _STAGING_LIGHTWEIGHT_QUERY
    if last_id > 0:
        return f"SELECT {_STAGING_COLUMNS} FROM rag_chunks WHERE id > {int(last_id)} ORDER BY id"  # noqa: S608
    return f"SELECT {_STAGING_COLUMNS} FROM rag_chunks ORDER BY id"  # noqa: S608


def _read_staging_cursor() -> int:
    """Read the staging keyset cursor from env or file."""
    cursor_env = os.getenv("RAG_STAGING_LAST_ID")
    if cursor_env:
        try:
            return int(cursor_env)
        except ValueError, TypeError:
            return 0
    cursor_file = os.getenv("RAG_STAGING_CURSOR_FILE", "data/rag/staging_cursor.json")
    try:
        path = Path(cursor_file)
        with path.open(encoding="utf-8") as f:
            cursor_data = json.load(f)
            return int(cursor_data.get("last_id", 0))
    except FileNotFoundError, json.JSONDecodeError, ValueError, TypeError, OSError:
        return 0


def _save_staging_cursor(last_id: int) -> None:
    """Persist the staging keyset cursor to file."""
    cursor_file = os.getenv("RAG_STAGING_CURSOR_FILE", "data/rag/staging_cursor.json")
    try:
        path = Path(cursor_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as f:
            json.dump({"last_id": last_id}, f)
    except OSError, TypeError, ValueError:
        logger.warning("staging 커서 저장 실패: %s", cursor_file)


def _iter_staging_rag_chunks(
    session: Session,
    _season: int | None,
    limit: int | None,
    *,
    skip_populated: bool = False,
    lightweight: bool = False,
    last_id: int = 0,
) -> Iterator[dict[str, Any]]:
    """Yield staging RAG content while deliberately discarding old vectors."""
    query = _staging_query(skip_populated=skip_populated, lightweight=lightweight, last_id=last_id)
    try:
        rows = session.execute(text(query)).mappings()
    except SQLAlchemyError:
        session.rollback()
        raise
    yielded = 0
    max_id_seen = last_id
    for row in rows:
        row_id = row.get("id")
        if isinstance(row_id, int) and row_id > max_id_seen:
            max_id_seen = row_id
        if row.get("is_active") is False or row.get("is_active") == 0:
            continue
        if str(row.get("index_status") or "").upper() in {"DELETED", "TOMBSTONED", "PURGED"}:
            continue
        content = str(row.get("content") or "").strip()
        if not content:
            continue
        metadata = _row_metadata(row)
        source_table = str(_row_value(row, "source_table", "source_type") or "rag_chunks")
        source_row_id = str(_row_value(row, "source_row_id", "chunk_hash", "id") or "")
        if not source_row_id:
            continue
        document_type = _row_value(row, "document_type") or metadata.get("document_type")
        source_url = _row_value(row, "source_url", "source_uri") or metadata.get("source_url")
        yield {
            "source_table": source_table,
            "source_row_id": source_row_id,
            "title": _row_value(row, "title") or "",
            "content": content,
            "team_id": _row_value(row, "team_id") or metadata.get("team_id"),
            "player_id": _row_value(row, "player_id") or metadata.get("player_id"),
            "season_year": _row_value(row, "season_year") or metadata.get("season_year"),
            "season_id": _row_value(row, "season_id") or metadata.get("season_id"),
            "league_type_code": _row_value(row, "league_type_code") or metadata.get("league_type_code"),
            "document_type": document_type,
            "game_date": _row_value(row, "game_date") or metadata.get("game_date"),
            "published_at": _row_value(row, "published_at", "valid_from") or metadata.get("published_at"),
            "source_url": source_url,
            "language": _row_value(row, "language") or metadata.get("language") or _DEFAULT_LANGUAGE,
            "content_hash": row.get("content_hash"),
            "meta": metadata,
        }
        yielded += 1
        if limit and yielded >= limit:
            break
    _STAGING_CURSOR_MAX_ID[0] = max(_STAGING_CURSOR_MAX_ID[0], max_id_seen)


def _iter_staging_missing_rag_chunks(
    session: Session,
    season: int | None,
    limit: int | None,
) -> Iterator[dict[str, Any]]:
    """Yield only staging rows without a populated vector in the same store."""
    last_id = _read_staging_cursor()
    # Re-seed the accumulator from the real cursor on every call. The holder is
    # module-level so a generator can record its high-water mark, which means a
    # second call in the same process would otherwise inherit the first one's
    # value and, after a short run, save that larger number -- skipping the rows
    # in between without ever having processed them.
    _STAGING_CURSOR_MAX_ID[0] = last_id
    return _iter_staging_rag_chunks(session, season, limit, skip_populated=True, last_id=last_id)


def _iter_staging_candidate_chunks(
    session: Session,
    season: int | None,
    limit: int | None,
) -> Iterator[dict[str, Any]]:
    """Yield staging chunks without loading vector payloads during selection."""
    last_id = _read_staging_cursor()
    # See ``_iter_staging_missing_rag_chunks``: the holder is module-level, so it
    # has to be re-seeded per call or a later short run inherits an earlier run's
    # high-water mark and skips the rows it never touched.
    _STAGING_CURSOR_MAX_ID[0] = last_id
    return _iter_staging_rag_chunks(session, season, limit, lightweight=True, last_id=last_id)
