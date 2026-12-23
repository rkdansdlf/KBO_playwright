"""KBO 전체 데이터를 청킹하여 pgvector RAG 인덱스를 구축합니다.

운영 데이터베이스에서 데이터를 읽어 임베딩을 생성하고 PostgreSQL pgvector
``rag_chunks`` 테이블의 native VECTOR column에 저장합니다.
챗봇이 KBO 관련 모든 질문에 답할 수 있도록 포괄적인 소스를 커버합니다.

지원 소스:
  players     — 선수 프로필 (player_basic)
  batting     — 타자 시즌 기록 (player_season_batting)
  pitching    — 투수 시즌 기록 (player_season_pitching)
  games       — 경기 결과 (game)
  standings   — 팀 순위 (team_standings_daily, 전체 날짜)
  events      — 구단 이벤트/뉴스 (team_events)
  movements   — 선수 이동/트레이드 (player_movements)
  awards      — KBO 시상 (awards)
  lineups     — 경기별 라인업 (game_lineups)
  rankings    — 시즌별 통계 순위 (stat_rankings)
  teams       — 구단 정보 (teams)
   team_history — 구단 변천사 (team_history)
   highlights  — 경기 하이라이트/명장면 (game_highlights)
   markdown_docs — 일반 로컬 Markdown 문서 (Docs/baseball)
   kbo_definitions — KBO 용어/지표 정의 Markdown 문서
   kbo_regulations — KBO 규정/규칙 Markdown 문서
   staging_rag_chunks — 기존 staging rag_chunks 본문 (재임베딩)
   all         — 위 소스 전체

사용법:
    python -m src.cli.build_rag_index --source all
    python -m src.cli.build_rag_index --source players --season 2025
    python -m src.cli.build_rag_index --source games --limit 500 --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, Any

from src.cli.rag.build_rag_chunk_formatting import (
    _REGULAR_SEASON_CODE,
    _build_aliases,
    _colliding_player_labels,
    _derive_batting_metrics,
    _derive_pitching_metrics,
    _format_batting_content,
    _format_pitching_content,
    _format_team_with_code,
    _non_none_entries,
    _real_text,
    _season_league_metadata,
    _SeasonRecordContext,
    _team_label_map,
    _team_name_map,
)
from src.cli.rag.build_rag_source_iterators import (
    _iter_award_chunks,
    _iter_event_chunks,
    _iter_movement_chunks,
    _iter_standings_chunks,
    _iter_team_history_chunks,
)
from src.cli.rag.build_rag_targets import (
    RAG_INDEX_URL_ENV_VAR,
    SOURCE_URL_ENV_VARS,
    VECTOR_URL_ENV_VARS,
    BuildSourceOptions,
    BuildTargets,
    IncrementalSelectionOptions,
    ResolvedTargetDatabases,
    _index_target_errors,
    _provider_target_errors,
    _redact_url,
    _resolve_build_targets,
    _resolve_target_databases,
    _sparse_vector_target_errors,
    _write_target_errors,
    planned_rag_target_urls,
)
from src.cli.rag.rag_document_chunk_builders import (
    _DEFAULT_LANGUAGE,
    _MARKDOWN_SOURCE_TABLES,
    _STAGING_COLUMNS,
    _STAGING_CURSOR_MAX_ID,
    _STAGING_LIGHTWEIGHT_QUERY,
    _iter_definition_chunks,
    _iter_local_markdown_chunks,
    _iter_markdown_chunks,
    _iter_regulation_chunks,
    _iter_staging_candidate_chunks,
    _iter_staging_missing_rag_chunks,
    _iter_staging_rag_chunks,
    _markdown_docs_root,
    _read_staging_cursor,
    _row_metadata,
    _row_value,
    _save_staging_cursor,
    _staging_query,
)
from src.cli.rag.rag_game_chunk_builders import (
    _INDEXED_SEASON_TYPE_CODES,
    _PBP_KEYWORDS,
    _PBP_SCAN_BATCH_SIZE,
    _RANKING_TOP_N,
    _REGULATION_INNINGS,
    _SEASON_ID_YEAR_MULTIPLIER,
    _SEASON_ID_YEAR_THRESHOLD,
    _SHORT_GAME_MINUTES,
    _decided_inning,
    _game_season_codes,
    _iter_game_chunks,
    _iter_highlight_chunks,
    _iter_lineup_chunks,
    _iter_pbp_chunks,
    _iter_pbp_chunks_keyset,
    _iter_rankings_chunks,
    _iter_team_chunks,
    _line_score_notes,
    _played_innings,
    _season_ids,
    _season_year_from_id,
)
from src.cli.rag.rag_game_chunk_builders import (
    _iter_inning_score_chunks as _game_iter_inning_score_chunks,
)
from src.cli.rag.rag_index_persistence import (
    _BATCH_SIZE,
    _COMMIT_EVERY,
    RagIndexUnavailableError,
    _dedupe_batch,
    _dedupe_chunks,
    _embedding_fingerprint_for_service,
    _embedding_service,
    _load_index_states,
    _load_presence_sets,
    _load_vector_content_hashes,
    _load_vector_play_identities,
    _load_vector_states,
    _persist_index_batch,
    _prepare_source_chunks,
    _skip_existing_index_rows,
    _state_from_index_row,
    _validate_embeddings,
    _vector_store_is_the_index_store,
    load_incremental_index_states,
    load_incremental_vector_states,
)
from src.cli.rag.rag_index_persistence import (
    _process_source as _persistence_process_source,
)
from src.services.rag_index_identity import (
    current_index_version,
    stable_player_season_batting_source_row_id,
    stable_player_season_pitching_source_row_id,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping
    from contextlib import AbstractContextManager

    from sqlalchemy.orm import Session

    from src.models.player import PlayerBasic

from src.config.env_loader import load_project_env

__all__ = [
    "RAG_INDEX_URL_ENV_VAR",
    "SOURCE_URL_ENV_VARS",
    "VECTOR_URL_ENV_VARS",
    "_BATCH_SIZE",
    "_COMMIT_EVERY",
    "_INDEXED_SEASON_TYPE_CODES",
    "_MARKDOWN_SOURCE_TABLES",
    "_PBP_KEYWORDS",
    "_PBP_SCAN_BATCH_SIZE",
    "_RANKING_TOP_N",
    "_REGULATION_INNINGS",
    "_SEASON_ID_YEAR_MULTIPLIER",
    "_SEASON_ID_YEAR_THRESHOLD",
    "_SHORT_GAME_MINUTES",
    "_STAGING_COLUMNS",
    "_STAGING_CURSOR_MAX_ID",
    "_STAGING_LIGHTWEIGHT_QUERY",
    "BuildSourceOptions",
    "BuildTargets",
    "IncrementalSelectionOptions",
    "RagIndexUnavailableError",
    "ResolvedTargetDatabases",
    "_decided_inning",
    "_dedupe_batch",
    "_dedupe_chunks",
    "_embedding_fingerprint_for_service",
    "_embedding_service",
    "_game_season_codes",
    "_index_target_errors",
    "_iter_definition_chunks",
    "_iter_game_chunks",
    "_iter_highlight_chunks",
    "_iter_inning_score_chunks",
    "_iter_lineup_chunks",
    "_iter_local_markdown_chunks",
    "_iter_markdown_chunks",
    "_iter_pbp_chunks",
    "_iter_pbp_chunks_keyset",
    "_iter_rankings_chunks",
    "_iter_regulation_chunks",
    "_iter_staging_candidate_chunks",
    "_iter_staging_missing_rag_chunks",
    "_iter_staging_rag_chunks",
    "_iter_team_chunks",
    "_line_score_notes",
    "_load_index_states",
    "_load_presence_sets",
    "_load_vector_content_hashes",
    "_load_vector_play_identities",
    "_load_vector_states",
    "_markdown_docs_root",
    "_persist_index_batch",
    "_played_innings",
    "_prepare_source_chunks",
    "_process_source",
    "_provider_target_errors",
    "_read_staging_cursor",
    "_redact_url",
    "_resolve_build_targets",
    "_resolve_target_databases",
    "_row_metadata",
    "_row_value",
    "_save_staging_cursor",
    "_season_ids",
    "_season_year_from_id",
    "_skip_existing_index_rows",
    "_sparse_vector_target_errors",
    "_staging_query",
    "_state_from_index_row",
    "_validate_embeddings",
    "_vector_store_is_the_index_store",
    "_write_target_errors",
    "load_incremental_index_states",
    "load_incremental_vector_states",
    "planned_rag_target_urls",
]

logger = logging.getLogger(__name__)

load_project_env()


_VALID_SOURCES = (
    "players",
    "batting",
    "pitching",
    "games",
    "standings",
    "events",
    "movements",
    "awards",
    "lineups",
    "rankings",
    "teams",
    "team_history",
    "highlights",
    "inning_scores",
    "pbp",
    "markdown_docs",
    "kbo_definitions",
    "kbo_regulations",
    "staging_rag_chunks",
    "all",
)
# 용도: 시즌 단위 집계 소스(player_season_*, team_standings_daily, stat_rankings,
# team_history, player_movements, team_events, awards). 이들의 행은 정규시즌
# 누적이므로 0을 쓰는 것은 추측이 아니라 그 행이 무엇인지 말하는 것이다.
# 경기 단위 소스(game, game_inning_scores, game_lineups, game_highlights,
# game_play_by_play)는 여기 해당하지 않는다 — 그쪽은 경기의 시즌에서 코드를
# 읽는다(rag_game_chunk_builders._game_season_codes). 팀 정보(teams)는 리그
# 종류가 없는 데이터라 None이다.


#: ``player_basic.status`` records crawl outcomes, not player facts. ``NOT_FOUND``
#: (1,615 rows), ``PSEUDO`` and ``Unknown/Runtime`` are how the crawler says it could
#: not find the record; rendering them states something the row does not support.
_SENTINEL_STATUS_VALUES = frozenset({"not_found", "pseudo", "unknown/runtime"})

#: ``bats``/``throws`` are single letters. The index is searched in Korean, and
#: ``타석: R`` is not reachable by a reader who would type ``우타``.
_BATS_LABELS = {"R": "우타", "L": "좌타", "S": "양타"}
_THROWS_LABELS = {"R": "우투", "L": "좌투"}


def _player_label(player: object | None, player_id: object | None) -> str:
    """Name for a chunk title, falling back to the id when the name is unusable."""
    name = _real_text(getattr(player, "name", None))
    if name is not None and name.lower().startswith("unknown"):
        # ``player_basic`` stores ``Unknown 74164`` when the crawl matched nothing
        # but a placeholder. The name is the lookup key, so a filler that merely
        # starts with "Unknown" is as useless as the bare sentinel.
        name = None
    return name or f"ID:{player_id}"


def _iter_player_chunks(session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """player_basic 테이블에서 선수 프로파일 청크를 생성합니다."""
    from src.models.player import PlayerBasic

    team_labels = _team_label_map(session)
    colliding_labels = _colliding_player_labels(session, team_labels)

    query = session.query(PlayerBasic).filter(PlayerBasic.name.is_not(None)).order_by(PlayerBasic.player_id)
    if limit:
        query = query.limit(limit)

    for player in query.yield_per(200):
        chunk = _build_player_chunk(player, team_labels, colliding_labels)
        if chunk is not None:
            yield chunk


def _build_player_chunk(
    player: PlayerBasic,
    team_labels: Mapping[str, str],
    colliding_labels: set[tuple[str, str]],
) -> dict[str, Any] | None:
    """Build one player profile chunk, or ``None`` when the row carries no attribute."""
    team_label = team_labels.get(player.team or "") or _real_text(player.team)

    label = _player_label(player, player.player_id)
    if (player.name, team_label or "") in colliding_labels:
        # Two players sharing a name *and* a club would otherwise produce the
        # same title; the id is the only thing that separates them.
        label = f"{label} #{player.player_id}"
    status = _real_text(player.status)
    if status is not None and status.lower() in _SENTINEL_STATUS_VALUES:
        status = None

    parts = [f"선수: {label}"]
    details = [
        ("팀", team_label),
        ("포지션", _real_text(player.position)),
        ("생년월일", _real_text(player.birth_date)),
        ("신장", f"{player.height_cm}cm" if player.height_cm else None),
        ("체중", f"{player.weight_kg}kg" if player.weight_kg else None),
        ("타석", _BATS_LABELS.get(player.bats or "") or _real_text(player.bats)),
        ("투구", _THROWS_LABELS.get(player.throws or "") or _real_text(player.throws)),
        ("데뷔", f"{player.debut_year}년" if player.debut_year else None),
        ("출신교", _real_text(player.career)),
        ("상태", status),
        ("드래프트", _real_text(player.draft_info)),
        ("연봉", _real_text(player.salary_original)),
    ]
    parts.extend(f"{field_name}: {value}" for field_name, value in details if value)
    if len(parts) == 1:
        # 1,062 players carry no attribute at all -- not team, position, birth
        # date, physicals, career, draft or salary. The chunk would say nothing
        # but a name: a weak match for every player question and a poor answer
        # to any of them. The row stays in player_basic.
        return None

    content = ", ".join(parts)
    return {
        "source_table": "player_basic",
        "source_row_id": str(player.player_id),
        # ``무소속`` used to be rendered for the 2,119 players whose team is
        # unknown, which states a fact the row does not support.
        "title": f"{label} ({team_label})" if team_label else label,
        "content": content,
        "team_id": player.team,
        "player_id": str(player.player_id),
        "season_year": None,
        "document_type": "player_profile",
        "game_date": None,
        "published_at": None,
        "source_url": None,
        "language": "ko",
        "league_type_code": _REGULAR_SEASON_CODE,
        "meta": {"player_id": player.player_id, "position": player.position, "status": player.status},
    }


def _resolve_season_context(
    record: object,
    player: object | None,
    team_names: Mapping[str, str],
) -> _SeasonRecordContext:
    """Resolve display labels and league code for one season batting/pitching row."""
    player_name = _player_label(player, getattr(record, "player_id", None))
    league_label, league_code = _season_league_metadata(getattr(record, "league", None))
    team_name, team_display = _format_team_with_code(team_names, getattr(record, "team_code", None))
    return _SeasonRecordContext(
        player_name=player_name,
        league_label=league_label,
        league_code=league_code,
        team_name=team_name,
        team_display=team_display,
    )


def _build_batting_chunk(
    batting: object,
    player: object | None,
    team_names: Mapping[str, str],
) -> dict[str, Any]:
    """Build one rich RAG payload for a ``PlayerSeasonBatting`` record."""
    player_id = getattr(batting, "player_id", None)
    season = getattr(batting, "season", None)
    if player_id is None or season is None:
        message = "player_season_batting row without player_id/season cannot have a stable source id"
        raise ValueError(message)
    team_code = getattr(batting, "team_code", None)
    league = getattr(batting, "league", None)
    context = _resolve_season_context(batting, player, team_names)
    metrics = _derive_batting_metrics(batting)
    content = _format_batting_content(batting, context, metrics)
    title = (
        f"{context.player_name} {season}시즌 타격기록"
        if context.league_code == _REGULAR_SEASON_CODE
        else f"{context.player_name} {season}시즌 {context.league_label} 타격기록"
    )
    meta: dict[str, Any] = {
        "kind": "batting_season",
        "season": season,
        "league": league,
        "team": context.team_name,
        "team_code": team_code,
        "player_id": player_id,
        "player_name": context.player_name,
        "aliases": _build_aliases(context.player_name, context.team_name, team_code, player_id),
        "avg": getattr(batting, "avg", None) if getattr(batting, "avg", None) is not None else metrics["avg"],
        "hr": getattr(batting, "home_runs", None),
        "rbi": getattr(batting, "rbi", None),
        "ops": getattr(batting, "ops", None) if getattr(batting, "ops", None) is not None else metrics["ops"],
        "hits": getattr(batting, "hits", None),
        "runs": getattr(batting, "runs", None),
        "steals": getattr(batting, "stolen_bases", None),
        "walks": getattr(batting, "walks", None),
        "strikeouts": getattr(batting, "strikeouts", None),
    }
    optional_fields = {
        "pa": getattr(batting, "plate_appearances", None),
        "ab": getattr(batting, "at_bats", None),
        "obp": metrics["obp"],
        "slg": metrics["slg"],
        "iso": metrics["iso"],
        "babip": metrics["babip"],
        "xr": metrics["xr"],
        "doubles": getattr(batting, "doubles", None),
        "triples": getattr(batting, "triples", None),
        "intentional_walks": getattr(batting, "intentional_walks", None),
        "hbp": getattr(batting, "hbp", None),
        "sacrifice_flies": getattr(batting, "sacrifice_flies", None),
        "wrc_plus": metrics["wrc_plus"],
        "ops_plus": metrics["ops_plus"],
        "war": metrics["war"],
        "woba": metrics["woba"],
    }
    meta.update(_non_none_entries(optional_fields))
    return {
        "source_table": "player_season_batting",
        "source_row_id": stable_player_season_batting_source_row_id(player_id, season, team_code, league),
        "title": title,
        "content": content,
        "team_id": team_code,
        "player_id": str(player_id),
        "season_year": season,
        "document_type": "season_batting",
        "game_date": None,
        "published_at": None,
        "source_url": None,
        "language": _DEFAULT_LANGUAGE,
        "league_type_code": context.league_code,
        "meta": meta,
    }


def _iter_batting_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """player_season_batting에서 타자 시즌 기록 청크를 생성합니다."""
    from src.models.player import PlayerBasic, PlayerSeasonBatting

    team_names = _team_name_map(session)
    query = session.query(PlayerSeasonBatting, PlayerBasic).join(
        PlayerBasic, PlayerSeasonBatting.player_id == PlayerBasic.player_id, isouter=True
    )
    if season:
        query = query.filter(PlayerSeasonBatting.season == season)
    query = query.filter(PlayerSeasonBatting.level == "KBO1")
    if limit:
        query = query.limit(limit)

    for batting, player in query.yield_per(200):
        yield _build_batting_chunk(batting, player, team_names)


def _build_pitching_chunk(
    pitching: object,
    player: object | None,
    team_names: Mapping[str, str],
) -> dict[str, Any]:
    """Build one rich RAG payload for a ``PlayerSeasonPitching`` record."""
    player_id = getattr(pitching, "player_id", None)
    season = getattr(pitching, "season", None)
    if player_id is None or season is None:
        message = "player_season_pitching row without player_id/season cannot have a stable source id"
        raise ValueError(message)
    team_code = getattr(pitching, "team_code", None)
    league = getattr(pitching, "league", None)
    context = _resolve_season_context(pitching, player, team_names)
    metrics = _derive_pitching_metrics(pitching)
    content = _format_pitching_content(pitching, context, metrics)
    title = (
        f"{context.player_name} {season}시즌 투구기록"
        if context.league_code == _REGULAR_SEASON_CODE
        else f"{context.player_name} {season}시즌 {context.league_label} 투구기록"
    )
    meta: dict[str, Any] = {
        "kind": "pitching_season",
        "season": season,
        "league": league,
        "team": context.team_name,
        "team_code": team_code,
        "player_id": player_id,
        "player_name": context.player_name,
        "aliases": _build_aliases(context.player_name, context.team_name, team_code, player_id),
        "era": getattr(pitching, "era", None),
        "wins": getattr(pitching, "wins", None),
        "losses": getattr(pitching, "losses", None),
        "saves": getattr(pitching, "saves", None),
        "games": getattr(pitching, "games", None),
        "games_started": getattr(pitching, "games_started", None),
        "holds": getattr(pitching, "holds", None),
        "ip": getattr(pitching, "innings_pitched", None),
        "strikeouts": getattr(pitching, "strikeouts", None),
        "walks_allowed": getattr(pitching, "walks_allowed", None),
    }
    optional_fields = {
        "role": metrics["role"],
        "whip": metrics["whip"],
        "fip": metrics["fip"],
        "k_per_nine": metrics["k_per_nine"],
        "bb_per_nine": metrics["bb_per_nine"],
        "k_bb_ratio": metrics["k_bb_ratio"],
        "kbb_pct": metrics["kbb_pct"],
        "hit_batters": getattr(pitching, "hit_batters", None),
        "home_runs_allowed": getattr(pitching, "home_runs_allowed", None),
        "tbf": getattr(pitching, "tbf", None),
        "era_minus": metrics["era_minus"],
        "fip_minus": metrics["fip_minus"],
        "war": metrics["war"],
    }
    meta.update(_non_none_entries(optional_fields))
    return {
        "source_table": "player_season_pitching",
        "source_row_id": stable_player_season_pitching_source_row_id(player_id, season, team_code, league),
        "title": title,
        "content": content,
        "team_id": team_code,
        "player_id": str(player_id),
        "season_year": season,
        "document_type": "season_pitching",
        "game_date": None,
        "published_at": None,
        "source_url": None,
        "language": _DEFAULT_LANGUAGE,
        "league_type_code": context.league_code,
        "meta": meta,
    }


def _iter_pitching_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """player_season_pitching에서 투수 시즌 기록 청크를 생성합니다."""
    from src.models.player import PlayerBasic, PlayerSeasonPitching

    team_names = _team_name_map(session)
    query = session.query(PlayerSeasonPitching, PlayerBasic).join(
        PlayerBasic, PlayerSeasonPitching.player_id == PlayerBasic.player_id, isouter=True
    )
    if season:
        query = query.filter(PlayerSeasonPitching.season == season)
    query = query.filter(PlayerSeasonPitching.level == "KBO1")
    if limit:
        query = query.limit(limit)

    for pitching, player in query.yield_per(200):
        yield _build_pitching_chunk(pitching, player, team_names)


# ─── 소스 매핑 ────────────────────────────────────────────────────────────────


def _iter_inning_score_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Delegate to the game chunk builders while keeping the team map patchable here.

    Tests (and operators) patch ``build_rag_index._team_name_map``; a builder that
    imported the function directly would quietly stop honoring that patch.
    """
    yield from _game_iter_inning_score_chunks(session, season, limit, team_name_map_fn=_team_name_map)


_SOURCE_MAP = {
    "players": _iter_player_chunks,
    "batting": _iter_batting_chunks,
    "pitching": _iter_pitching_chunks,
    "games": _iter_game_chunks,
    "standings": _iter_standings_chunks,
    "events": _iter_event_chunks,
    "movements": _iter_movement_chunks,
    "awards": _iter_award_chunks,
    "lineups": _iter_lineup_chunks,
    "rankings": _iter_rankings_chunks,
    "teams": _iter_team_chunks,
    "team_history": _iter_team_history_chunks,
    "highlights": _iter_highlight_chunks,
    "inning_scores": _iter_inning_score_chunks,
    "pbp": _iter_pbp_chunks_keyset,
    "markdown_docs": _iter_markdown_chunks,
    "kbo_definitions": _iter_definition_chunks,
    "kbo_regulations": _iter_regulation_chunks,
    "staging_rag_chunks": _iter_staging_candidate_chunks,
}

_SOURCE_TABLE_BY_SOURCE = {
    "players": "player_basic",
    "batting": "player_season_batting",
    "pitching": "player_season_pitching",
    "games": "game",
    "standings": "team_standings_daily",
    "events": "team_events",
    "movements": "player_movements",
    "awards": "awards",
    "lineups": "game_lineups",
    "rankings": "stat_rankings",
    "teams": "teams",
    "team_history": "team_history",
    "highlights": "game_highlights",
    "inning_scores": "game_inning_scores",
    "pbp": "game_play_by_play",
    "markdown_docs": "markdown_docs",
    "kbo_definitions": "kbo_definitions",
    "kbo_regulations": "kbo_regulations",
}


# ─── 임베딩 + 저장 ─────────────────────────────────────────────────────────────


def rag_source_table_names() -> frozenset[str]:
    """Return the sources that map to a source table, so the presence filters can key on it."""
    return frozenset(_SOURCE_TABLE_BY_SOURCE)


def rag_all_source_names() -> tuple[str, ...]:
    """Return the sources ``--source all`` runs, in the order it runs them."""
    return tuple(_SOURCE_MAP.keys())


def rag_source_choices() -> tuple[str, ...]:
    """Return the supported source names for read-only planners."""
    return _VALID_SOURCES


def rag_source_map() -> Mapping[str, Callable[[Session, int | None, int | None], Iterator[dict[str, Any]]]]:
    """Return the source iterator registry for planners."""
    return _SOURCE_MAP


def source_table_for_source(source_name: str) -> str | None:
    """Return the canonical table name for one source iterator."""
    return _SOURCE_TABLE_BY_SOURCE.get(source_name)


#: Reasons the build cannot proceed, kept here so the raise sites stay readable.
_VECTOR_STORE_UNREACHABLE = "vector DB에 연결할 수 없습니다. pgvector 설정과 PGVECTOR_URL을 확인하세요."


def _process_source(
    source_name: str,
    chunk_iter: Iterator[dict[str, Any]],
    embedding_service: object,
    index_session: Session,
    *,
    dry_run: bool,
) -> int:
    """단일 소스의 청크를 sparse/vector 인덱스에 동일하게 저장합니다.

    The batch writer is passed in rather than imported by the persistence module
    so tests that patch ``build_rag_index._persist_index_batch`` keep working.
    """
    return _persistence_process_source(
        source_name,
        chunk_iter,
        embedding_service,
        index_session,
        dry_run=dry_run,
        persist_index_batch_fn=_persist_index_batch,
    )


def _iter_candidate_chunks(
    source_name: str,
    source_session: Session,
    index_session: Session,
    vector_session: Session | None,
    options: BuildSourceOptions,
) -> Iterator[dict[str, Any]]:
    """Build one source iterator and apply incremental candidate selection."""
    chunk_iter = _prepare_source_chunks(
        source_name,
        _SOURCE_MAP[source_name],
        source_session,
        options.season,
        options.limit,
    )
    if options.offset:
        chunk_iter = islice(chunk_iter, options.offset, None)
    selected = _skip_existing_index_rows(
        chunk_iter,
        index_session,
        IncrementalSelectionOptions(
            source_table=_SOURCE_TABLE_BY_SOURCE.get(source_name),
            vector_session=vector_session,
            desired_index_version=current_index_version(),
            desired_embedding_fingerprint=options.desired_embedding_fingerprint,
            include_healthy=not options.skip_existing,
            repair_legacy_fingerprint=options.repair_legacy_fingerprint,
            vector_key_presence=options.vector_key_presence,
            content_presence=options.content_presence,
            play_presence=options.play_presence,
        ),
    )
    return _drop_excluded(selected, options.exclude_ids)


def _vector_session_context() -> AbstractContextManager[Session | None]:
    """Open the vector store session used by this build."""
    from src.db.vector_engine import get_vector_session

    return get_vector_session()


# ─── 메인 CLI ─────────────────────────────────────────────────────────────────


def _read_exclude_ids(path: str | None) -> frozenset[str]:
    """Read source_row_ids to leave out, one per line; ``-`` reads standard input.

    Blank lines and ``#`` comments are ignored. ``None`` excludes nothing.
    """
    if path is None:
        return frozenset()
    text_source = sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8")
    return frozenset(
        line.strip() for line in text_source.splitlines() if line.strip() and not line.lstrip().startswith("#")
    )


def _drop_excluded(chunk_iter: Iterator[dict[str, Any]], exclude_ids: frozenset[str]) -> Iterator[dict[str, Any]]:
    """Yield chunks whose source_row_id is not in the exclusion list."""
    for chunk in chunk_iter:
        if str(chunk.get("source_row_id") or "") not in exclude_ids:
            yield chunk


def _count_candidates(chunk_iter: Iterator[dict[str, Any]], list_path: Path | None) -> int:
    """Count candidate chunks; with ``list_path``, also write one JSON line per candidate.

    Read-only: no embedding call and no database write. The file is for sampling the candidates
    by hand before an apply run.
    """
    if list_path is None:
        return sum(1 for _ in chunk_iter)
    count = 0
    with list_path.open("w", encoding="utf-8") as handle:
        for chunk in chunk_iter:
            record = {
                "source_table": chunk.get("source_table"),
                "source_row_id": chunk.get("source_row_id"),
                "title": chunk.get("title"),
                "content": str(chunk.get("content") or "")[:300],
            }
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            count += 1
    return count


def _add_presence_flags(parser: argparse.ArgumentParser) -> None:
    """Register the presence filters that skip identities the vector store already holds."""
    parser.add_argument(
        "--content-presence",
        action="store_true",
        help="정본에 없어도 벡터에 같은 본문 해시(ACTIVE)가 있으면 갭에서 뺀다 (--skip-existing과 단일 --source 필요)",
    )
    parser.add_argument(
        "--play-presence",
        action="store_true",
        help="벡터에 같은 플레이(날짜·팀쌍·이닝·타자·내용)가 있으면 갭에서 뺀다 (--skip-existing, --source pbp)",
    )


def _prepare_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Apply count-only's dry-run implication and refuse flag combinations that are not meaningful."""
    args.dry_run = args.dry_run or args.count_only
    """Refuse presence filters that only mean something on the skip-existing path."""
    if (args.vector_presence or args.content_presence) and not args.skip_existing:
        parser.error("--vector-presence and --content-presence require --skip-existing")
    if args.list_candidates is not None and not args.count_only:
        parser.error("--list-candidates requires --count-only")
    if args.exclude_file is not None and args.source != "pbp":
        parser.error("--exclude-file is only supported with --source pbp")
    if args.play_presence and (not args.skip_existing or args.source != "pbp"):
        parser.error("--play-presence requires --skip-existing and --source pbp")


def _completion_suffix(args: argparse.Namespace) -> str:
    """Name the mode in the final log line so a count is never mistaken for a write."""
    if args.count_only:
        return " (count-only, 임베딩 호출 없음, 저장 없음)"
    if args.dry_run:
        return " (dry-run, 저장 없음)"
    return ""


def main(argv: list[str] | None = None) -> None:  # noqa: PLR0915
    """KBO RAG 인덱스를 구축합니다."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="KBO 데이터를 청킹해 pgvector RAG 인덱스에 저장")
    parser.add_argument(
        "--source",
        choices=_VALID_SOURCES,
        default="all",
        help="임베딩할 데이터 소스 (기본값: all)",
    )
    parser.add_argument(
        "--season",
        type=int,
        default=None,
        help="특정 시즌만 처리 (예: 2025)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="소스당 최대 처리 행 수 (테스트용)",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="소스 iterator에서 건너뛸 행 수 (중단된 staged run 재개용)",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="신규·변경·stale version·누락 vector만 처리하고 정상 identity는 건너뜀",
    )
    parser.add_argument(
        "--repair-legacy-fingerprint",
        action="store_true",
        help=(
            "내용·버전·vector는 정상이나 embedding_fingerprint가 없는 legacy 행을 "
            "재임베딩해 fingerprint를 기록 (기본 비활성, 승인 게이트)"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="임베딩만 생성하고 DB에 저장하지 않음",
    )
    parser.add_argument(
        "--embedding-mode",
        choices=("configured", "deterministic"),
        default="configured",
        help="임베딩 provider; deterministic는 staging 검증 전용",
    )
    parser.add_argument(
        "--count-only",
        action="store_true",
        help="임베딩 API를 호출하지 않고 처리 대상 청크 수만 센다 (dry-run을 포함한다)",
    )
    parser.add_argument(
        "--vector-presence",
        action="store_true",
        help="정본에 없어도 벡터 저장소에 같은 키가 있으면 갭에서 뺀다 (--skip-existing 필요, 키 존재만 비교)",
    )
    parser.add_argument(
        "--list-candidates",
        type=Path,
        default=None,
        help="--count-only와 함께: 후보를 JSON Lines 파일로 내보낸다 (쓰기·임베딩 없음)",
    )
    parser.add_argument(
        "--exclude-file",
        default=None,
        help="제외할 source_row_id 목록 파일 (한 줄에 하나, '-'는 표준 입력, --source pbp 전용)",
    )
    _add_presence_flags(parser)
    args = parser.parse_args(argv)
    _prepare_args(parser, args)

    from src.db.engine import DATABASE_URL
    from src.db.vector_engine import init_vector_db, is_pgvector_available

    try:
        source_db_url = os.getenv(SOURCE_URL_ENV_VARS[0]) or DATABASE_URL
        targets = _resolve_build_targets(
            source_db_url,
            target_db_url=DATABASE_URL,
            embedding_mode=args.embedding_mode,
            dry_run=args.dry_run,
        )
    except ValueError as exc:
        raise RagIndexUnavailableError(str(exc), exit_code=2) from exc

    target_display = targets.display()
    logger.info(
        "RAG targets | source=%s sparse=%s vector=%s environment=%s embedding=%s write_enabled=%s",
        target_display["source_db"],
        target_display["sparse_index_db"],
        target_display["vector_db"],
        targets.target_environment or "unset",
        args.embedding_mode,
        targets.write_enabled,
    )

    if not is_pgvector_available():
        raise RagIndexUnavailableError(_VECTOR_STORE_UNREACHABLE)

    if not args.dry_run:
        logger.info("pgvector 테이블 초기화 확인 중...")
        init_vector_db()

    # 서비스 초기화
    embedding_service = _embedding_service(args.embedding_mode, cache_enabled=not args.dry_run)

    # 소스 선택
    # staging_rag_chunks는 일회성 대규모 백필 성격이므로 야간 --source all에서 제외.
    # 수동 실행: --source staging_rag_chunks (keyset 커서로 재개 가능)
    sources = [s for s in _SOURCE_MAP if s != "staging_rag_chunks"] if args.source == "all" else [args.source]

    logger.info(
        "RAG 인덱스 빌드 시작 | 소스: %s | 시즌: %s | 제한: %s | dry-run: %s | embedding: %s",
        args.source,
        args.season or "전체",
        args.limit or "없음",
        args.dry_run,
        args.embedding_mode,
    )

    # Source와 sparse index는 별도 DB 세션을 사용한다.
    from src.db.engine import get_rag_index_session, get_rag_source_session, init_rag_index_db

    grand_total = 0
    if not args.dry_run:
        init_rag_index_db()
    vector_session_context = _vector_session_context()
    build_source_options = BuildSourceOptions(
        season=args.season,
        limit=args.limit,
        offset=args.offset,
        skip_existing=args.skip_existing,
        desired_embedding_fingerprint=_embedding_fingerprint_for_service(embedding_service),
        repair_legacy_fingerprint=args.repair_legacy_fingerprint,
        vector_key_presence=args.vector_presence,
        content_presence=args.content_presence,
        play_presence=args.play_presence,
        exclude_ids=_read_exclude_ids(args.exclude_file),
    )
    with (
        get_rag_source_session() as source_session,
        get_rag_index_session() as index_session,
        vector_session_context as vector_session,
    ):
        failed_sources: list[str] = []
        for source_name in sources:
            logger.info("▶ [%s] 처리 시작...", source_name)
            try:
                chunk_iter = _iter_candidate_chunks(
                    source_name,
                    source_session,
                    index_session,
                    vector_session,
                    build_source_options,
                )
                # count-only는 임베딩 전 단계에서 세기만 한다. 제공자 호출과 저장이 모두 없다.
                count = (
                    _count_candidates(chunk_iter, args.list_candidates)
                    if args.count_only
                    else _process_source(
                        source_name,
                        chunk_iter,
                        embedding_service,
                        index_session,
                        dry_run=args.dry_run,
                    )
                )
            except Exception:
                failed_sources.append(source_name)
                logger.exception("❌ [%s] 처리 실패 — 다음 소스로 계속합니다", source_name)
                continue
            logger.info("✅ [%s] %d 청크 완료", source_name, count)
            grand_total += count
        if failed_sources:
            logger.error("RAG 빌드에서 실패한 소스: %s", ", ".join(failed_sources))

        # staging keyset 커서 저장 (dry-run이 아닌 경우)
        if not args.dry_run and "staging_rag_chunks" in sources:
            _save_staging_cursor(_STAGING_CURSOR_MAX_ID[0])
            logger.info("staging 커서 저장: last_id=%d", _STAGING_CURSOR_MAX_ID[0])

    if failed_sources:
        failed_message = "RAG 빌드 실패 소스: " + ", ".join(failed_sources)
        raise RagIndexUnavailableError(
            failed_message,
            exit_code=1,
        )

    logger.info("🎉 RAG 인덱스 빌드 완료 — 총 %d 청크 처리%s", grand_total, _completion_suffix(args))


def cli_main(argv: list[str] | None = None) -> int:
    """Process entrypoint: translate a store failure back into an exit code.

    :func:`main` raises instead of exiting so an in-process caller -- the
    ``sync_rag_incremental_job`` scheduler job -- can catch it inside its own
    handler. Only this boundary converts it back to the documented exit code.
    """
    try:
        main(argv)
    except RagIndexUnavailableError as exc:
        # Not logging.exception: the traceback adds nothing here, because every
        # raise site is a single documented precondition check with no recovery
        # path to inspect. The reason itself is the diagnostic.
        logger.error("%s", exc)  # noqa: TRY400
        return exc.exit_code
    return 0


if __name__ == "__main__":
    sys.exit(cli_main())
