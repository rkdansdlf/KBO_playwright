"""Shared identity helpers for the sparse and vector RAG indexes."""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from datetime import date

DEFAULT_RAG_INDEX_VERSION = "rag-v1"
ACTIVE_INDEX_STATUS = "ACTIVE"
STALE_INDEX_STATUS = "STALE"
DELETED_INDEX_STATUS = "DELETED"
REINDEX_REQUIRED_STATUS = "REINDEX_REQUIRED"
RETRIEVABLE_INDEX_STATUSES = frozenset({"ACTIVE", "INDEXED"})


def current_index_version() -> str:
    """Return the configured RAG index version."""
    return os.getenv("RAG_INDEX_VERSION", DEFAULT_RAG_INDEX_VERSION)


def normalize_chunk_text(title: str | None, content: str) -> str:
    """Normalize title and content before hashing a canonical chunk."""
    return " ".join(f"{title or ''}\n{content}".split()).strip()


def chunk_content_hash(title: str | None, content: str) -> str:
    """Return the stable SHA-256 identity for a canonical chunk."""
    normalized = normalize_chunk_text(title, content)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


_BEGA_SOURCE_LINE_RE = re.compile(r"(?m)^\s*(?:출처|source)\s*:.*$")


def ai_service_content_hash(content: str) -> str:
    """Return the content hash bega_AI's ingest path stores for the same text.

    ``bega_AI/app/core/rag_storage.py:content_hash`` normalizes differently
    from :func:`chunk_content_hash` (content only, source lines stripped,
    casefolded), so rows written through the AI ingest router carry hashes
    the canonical function cannot reproduce. Readers that re-verify stored
    hashes must accept either algorithm or they drop healthy AI-written
    chunks (contract matrix in ``BEGA_CROSS_REPO_AUDIT_20261207.md``).
    """
    without_source = _BEGA_SOURCE_LINE_RE.sub("", content or "")
    normalized = " ".join(without_source.split()).casefold()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def stored_content_hash_matches(title: str | None, content: str, stored: str | None) -> bool:
    """Return True when a stored hash matches the content under either writer's algorithm.

    An empty stored hash never matches; callers that treat a missing hash as
    "cannot verify" keep their own ``if stored`` guard before calling.
    """
    if not stored:
        return False
    return stored == chunk_content_hash(title, content) or stored == ai_service_content_hash(content)


# Column-stamp scheme version mirrored with bega_AI's
# ``DEFAULT_RAG_EMBEDDING_VERSION`` (app/core/rag_storage.py). The generation
# gate in bega_AI filters on (embedding_model, embedding_dim,
# embedding_version); KBO writers stamp the same triple so both stamp systems
# converge on the columns (see BEGA_CROSS_REPO_AUDIT_20261207.md, D-10).
CANONICAL_EMBEDDING_VERSION = 2


def embedding_stamp_fields(meta: object) -> dict[str, Any]:
    """Derive column stamps from a chunk payload's meta fingerprint.

    Parses ``{model}:{dim}:{chunking}`` (the format KBO builders stamp into
    meta; bega_AI's ingest path never writes it) into the
    ``embedding_model`` / ``embedding_dim`` / ``embedding_version`` columns.
    Returns all-None fields when the fingerprint is absent or malformed, so
    unstamped payloads stay unstamped instead of claiming a scheme.
    """
    empty: dict[str, Any] = {"embedding_model": None, "embedding_dim": None, "embedding_version": None}
    if not isinstance(meta, dict):
        return empty
    fingerprint = meta.get("embedding_fingerprint")
    if not isinstance(fingerprint, str) or not fingerprint:
        return empty
    try:
        model, dim_text, _chunking = fingerprint.rsplit(":", 2)
    except ValueError:
        return empty
    try:
        dim = int(dim_text)
    except ValueError:
        return empty
    if not model or dim <= 0:
        return empty
    return {
        "embedding_model": model,
        "embedding_dim": dim,
        "embedding_version": CANONICAL_EMBEDDING_VERSION,
    }


def _identity_part(value: object | None) -> str:
    """Normalize one source identity component before composing a key."""
    return str(value).strip() if value is not None else ""


def _identity_digest(parts: tuple[str, ...]) -> str:
    """Return a collision-resistant digest for source identity components."""
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def stable_award_source_row_id(
    year: int,
    award_type: str,
    category: str | None,
    player_name: str,
) -> str:
    """Build deterministic content-derived natural key for an award chunk."""
    category_part = _identity_part(category) or "NONE"
    return f"{year}_{award_type.strip()}_{category_part}_{player_name.strip()}"


def stable_team_history_source_row_id(season: int, team_code: str) -> str:
    """Build deterministic natural key for a team history chunk."""
    return f"{season}_{team_code.strip()}"


def stable_milestone_source_row_id(
    season: int,
    player_id: int | str | None,
    category: str,
) -> str:
    """Build deterministic natural key for a player milestone chunk."""
    pid = str(player_id).strip() if player_id is not None else "UNKNOWN"
    return f"{season}_{pid}_{category.strip()}"


def stable_futures_source_row_id(game_id: str) -> str:
    """Build deterministic natural key for a Futures schedule chunk."""
    return game_id.strip()


def stable_splits_source_row_id(
    season: int,
    player_id: int | str | None,
    split_type: str,
    split_key: str,
) -> str:
    """Build deterministic natural key for a player situational split chunk."""
    pid = str(player_id).strip() if player_id is not None else "UNKNOWN"
    return f"{season}_{pid}_{split_type.strip()}_{split_key.strip()}"


def stable_player_movement_source_row_id(
    movement_date: date | str,
    team_code: str,
    player_name: str,
    section: str,
) -> str:
    """Build a natural key from the player movement source unique tuple.

    ``team_code`` must be the **canonical** club code (``player_movements.canonical_team_id``),
    not the raw ``team_code`` column. That column holds Korean names (``롯데``, ``삼성``) and
    era codes (``HT``, ``SK``) as well, so reading it directly spread one fact across three
    spellings of the same key -- measured 2026-11-05, the 6,401 movement chunks used 2,922
    canonical keys, 2,724 Korean-name keys and 755 era-code keys, and 1,504 of them were the
    same movement stored twice. Callers that read the raw column should pass
    ``canonical_team_id or team_code``.
    """
    parts = tuple(_identity_part(value) for value in (movement_date, team_code, player_name, section))
    readable = "_".join(parts)
    return f"{readable}_{_identity_digest(parts)[:16]}"


def _player_season_source_row_id(
    player_id: int | str,
    season: int,
    team_code: str | None,
    league: str | None,
) -> str:
    """Compose a season-aggregate key exactly as the generator always has.

    This deliberately does **not** normalise its parts through ``_identity_part``
    the way the other ``stable_*`` helpers do. The key has been written by
    ``build_rag_index`` as an inline expression all along, and a re-key only
    works when the census recomputes it byte for byte — normalising here would
    move every key rather than swap the legacy ones. ``team_code or 'NA'`` and
    ``league or 'UNKNOWN'`` are part of that formula, empty string included.
    """
    return f"{player_id}_{season}_{team_code or 'NA'}_{league or 'UNKNOWN'}"


def stable_player_season_batting_source_row_id(
    player_id: int | str,
    season: int,
    team_code: str | None,
    league: str | None,
) -> str:
    """Build the natural key for one player-season batting chunk (``level='KBO1'``)."""
    return _player_season_source_row_id(player_id, season, team_code, league)


def stable_player_season_pitching_source_row_id(
    player_id: int | str,
    season: int,
    team_code: str | None,
    league: str | None,
) -> str:
    """Build the natural key for one player-season pitching chunk (``level='KBO1'``)."""
    return _player_season_source_row_id(player_id, season, team_code, league)


@dataclass(frozen=True, slots=True)
class PbpSourceIdentity:
    """Source fields used to derive a stable play-by-play identity."""

    game_id: str
    source_row_index: int | None
    inning: int | None
    inning_half: str | None
    pitcher_name: str | None
    batter_name: str | None
    play_description: str | None
    event_type: str | None
    result: str | None
    source_name: str | None = None


def stable_pbp_source_row_id(identity: PbpSourceIdentity) -> str:
    """Build a stable PBP key using source position or content fallback."""
    clean_game_id = _identity_part(identity.game_id)
    if identity.source_row_index is not None:
        return f"{clean_game_id}_{identity.source_row_index}"
    parts = tuple(
        _identity_part(value)
        for value in (
            identity.game_id,
            identity.inning,
            identity.inning_half,
            identity.pitcher_name,
            identity.batter_name,
            identity.play_description,
            identity.event_type,
            identity.result,
            identity.source_name,
        )
    )
    return f"{clean_game_id}_content_{_identity_digest(parts)}"


def stable_highlight_source_row_id(
    game_id: str,
    highlight_type: str,
    event_seq: int | None,
    description: str | None = None,
) -> str:
    """Build a stable highlight key from its game event identity."""
    clean_game_id = _identity_part(game_id)
    clean_type = _identity_part(highlight_type)
    if event_seq is not None:
        return f"{clean_game_id}_{clean_type}_{event_seq}"
    parts = (clean_game_id, clean_type, _identity_part(description))
    return f"{clean_game_id}_{clean_type}_summary_{_identity_digest(parts)}"


def stable_team_event_source_row_id(
    event_scope: str | None,
    team_code: str | None,
    event_type: str | None,
    title: str | None,
    published_at: date | str | None,
) -> str:
    """Build a deterministic natural key for a team event chunk.

    Team events are the one source whose own ``id`` is a plain sequence that a
    re-crawl can renumber, and whose title carries the distinguishing detail --
    "엘린이 하이파이브 (7월 5일)" and "(7월 4일)" are the same promotion on
    different days, and an id-derived key would merge them while a title-only key
    would collide on a re-published notice. Scope, team, type and publication
    date keep those apart.
    """
    parts = (
        _identity_part(event_scope),
        _identity_part(team_code),
        _identity_part(event_type),
        _identity_part(published_at),
    )
    readable = "_".join(parts)
    return f"{readable}_{_identity_digest((*parts, _identity_part(title)))[:16]}"


def stable_press_release_source_row_id(notice_id: int | str | None) -> str:
    """Build a deterministic natural key for a KBO press release chunk.

    The source table's own ``id`` is a plain sequence that changes whenever the
    crawler re-loads the list, but KBO's notice number is published business data
    -- it appears in the title and URL of the actual notice -- so it survives a
    re-crawl unchanged. Not a date+title composite, because the same notice can be
    re-listed under a corrected title, and that would rename the chunk.
    """
    return str(notice_id).strip() if notice_id is not None else "UNKNOWN"
