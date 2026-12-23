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
from datetime import datetime
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import select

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
    _clean_aliases,
    _game_minutes_by_id,
    _game_result_text,
    _iter_award_chunks,
    _iter_event_chunks,
    _iter_movement_chunks,
    _iter_standings_chunks,
    _iter_team_history_chunks,
    _last_scoring_inning,
    _pbp_inning_evidence,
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
from src.constants import KST, RAG_EMBEDDING_DIMENSION
from src.services.rag_incremental_selection import (
    IncrementalDecisionOptions,
    RagIndexState,
    decide_incremental_candidate,
    embedding_fingerprint,
    index_state_from_projection,
)
from src.services.rag_index_identity import (
    PbpSourceIdentity,
    chunk_content_hash,
    current_index_version,
    stable_highlight_source_row_id,
    stable_pbp_source_row_id,
    stable_player_season_batting_source_row_id,
    stable_player_season_pitching_source_row_id,
)
from src.utils.season_classification import (
    POSTSEASON_STAGES,
    REGULAR,
    SEASON_TYPE_TO_LEAGUE_CODE,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence
    from contextlib import AbstractContextManager

    from sqlalchemy.orm import Session
    from sqlalchemy.sql import Select

    from src.models.player import PlayerBasic

from src.config.env_loader import load_project_env

__all__ = [
    "RAG_INDEX_URL_ENV_VAR",
    "SOURCE_URL_ENV_VARS",
    "VECTOR_URL_ENV_VARS",
    "_MARKDOWN_SOURCE_TABLES",
    "_STAGING_COLUMNS",
    "_STAGING_CURSOR_MAX_ID",
    "_STAGING_LIGHTWEIGHT_QUERY",
    "BuildSourceOptions",
    "BuildTargets",
    "IncrementalSelectionOptions",
    "ResolvedTargetDatabases",
    "_index_target_errors",
    "_iter_definition_chunks",
    "_iter_local_markdown_chunks",
    "_iter_markdown_chunks",
    "_iter_regulation_chunks",
    "_iter_staging_candidate_chunks",
    "_iter_staging_missing_rag_chunks",
    "_iter_staging_rag_chunks",
    "_markdown_docs_root",
    "_provider_target_errors",
    "_read_staging_cursor",
    "_redact_url",
    "_resolve_build_targets",
    "_resolve_target_databases",
    "_row_metadata",
    "_row_value",
    "_save_staging_cursor",
    "_sparse_vector_target_errors",
    "_staging_query",
    "_write_target_errors",
    "planned_rag_target_urls",
]

logger = logging.getLogger(__name__)

load_project_env()

# 임베딩 배치 크기: API 호출 당 처리할 청크 수.
_BATCH_SIZE = max(1, int(os.getenv("RAG_EMBED_BATCH_SIZE", "50")))
# DB 커밋 간격
_COMMIT_EVERY = 100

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
# 읽는다(_game_season_codes). 팀 정보(teams)는 리그 종류가 없는 데이터라 None이다.
#: Season types a ``--season`` build reads: the regular season and every
#: postseason round. Derived from the canonical map rather than written as
#: ``(0, 2, 3, 4, 5)`` so a round added there is picked up here instead of
#: silently never being indexed -- which is how the postseason was missed.
#: Exhibition play (code 1) is left out on purpose: 886 spring-training games
#: are not what a season query asks about.
_INDEXED_SEASON_TYPE_CODES: tuple[int, ...] = (
    SEASON_TYPE_TO_LEAGUE_CODE[REGULAR],
    *(SEASON_TYPE_TO_LEAGUE_CODE[stage] for stage in POSTSEASON_STAGES),
)
# 순위 청크당 상위 N위까지만 포함
_RANKING_TOP_N = 20
_PBP_SCAN_BATCH_SIZE = 5_000
_SEASON_ID_YEAR_THRESHOLD = 100_000
_SEASON_ID_YEAR_MULTIPLIER = 100
_PBP_KEYWORDS = (
    "홈런",
    "적시타",
    "안타",
    "삼진",
    "병살타",
    "도루",
    "결승타",
    "타점",
    "끝내기",
    "만루홈런",
    "역전타",
    "득점권",
)


def _season_ids(season: int) -> Select:
    """Return every stored season ID for a year, postseason rounds included.

    A ``--season 2026`` build has to see the Korean Series. The filter used to
    keep only ``league_type_code == 0``, so the postseason rounds were never
    read: 2026's 14 postseason games held 32 chunks between them while the
    regular season held 140,000. The audits could not see the loss, because they
    compare the index against itself rather than against the calendar -- which
    is why the gap survived until someone counted the games by hand.

    """
    from src.models.season import KboSeason

    return select(KboSeason.season_id).where(
        KboSeason.season_year == season,
        KboSeason.league_type_code.in_(_INDEXED_SEASON_TYPE_CODES),
    )


def _game_season_codes(session: Session) -> dict[str, int]:
    """Return ``game_id -> league_type_code`` for every stored game.

    A chunk's ``league_type_code`` is what a search filters on to tell a Korean
    Series game from a regular-season one. Every game-level generator wrote the
    regular-season constant instead, so the field was a constant: a postseason
    chunk could not be told apart from a regular-season one, and
    ``WHERE league_type_code = 5`` returned nothing at all.

    Keyed on the game because most of these sources only know the game they came
    from, and one lookup here is cheaper than joining ``kbo_seasons`` into six
    separate queries.

    Returns:
        A mapping of game id to its season's league type code. A game missing
        from the map has no code, and callers must not substitute 0: "I do not
        know" and "this is the regular season" are different claims.

    """
    from src.models.game import Game
    from src.models.season import KboSeason

    rows = (
        session.query(Game.game_id, KboSeason.league_type_code)
        .join(KboSeason, Game.season_id == KboSeason.season_id)
        .all()
    )
    return {str(game_id): int(code) for game_id, code in rows}


def _season_year_from_id(season_id: int | None) -> int | None:
    """Return the calendar year represented by a canonical season ID."""
    if season_id is None:
        return None
    return season_id // _SEASON_ID_YEAR_MULTIPLIER if season_id >= _SEASON_ID_YEAR_THRESHOLD else season_id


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


def _iter_game_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Game 테이블에서 경기 결과 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game
    from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES

    query = session.query(Game).filter(Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)))
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))
    query = query.order_by(Game.game_date.desc())
    if limit:
        query = query.limit(limit)

    for game in query.yield_per(500):
        date_str = str(game.game_date) if game.game_date else "날짜불명"
        home = game.home_team or "?"
        away = game.away_team or "?"
        home_score = game.home_score if game.home_score is not None else "?"
        away_score = game.away_score if game.away_score is not None else "?"
        result_text = _game_result_text(game)
        stadium = game.stadium or "-"

        content = (
            f"{date_str} KBO 경기: {away} {away_score} - {home} {home_score} (구장: {stadium}, 결과: {result_text})"
        )
        yield {
            "source_table": "game",
            "source_row_id": game.game_id,
            "title": f"{date_str} {away} vs {home}",
            "content": content,
            "team_id": None,
            "player_id": None,
            "season_year": (
                game.game_date.year if game.game_date else _season_year_from_id(cast("int | None", game.season_id))
            ),
            "document_type": "game_result",
            "game_date": game.game_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "home_team": home,
                "away_team": away,
                "home_score": game.home_score,
                "away_score": game.away_score,
                # The column's own value, not the rendered phrase: a caller that
                # filters on this wants the name the source gave, and None where
                # it gave none.
                "winner": game.winning_team,
                "stadium": stadium,
            },
        }


#: 9회 경기는 통상 170분 이상 걸린다. 130분 이하는 조기 종료로 본다.
_SHORT_GAME_MINUTES = 130
#: 무승부가 아니면 경기가 반드시 치르는 이닝 수.
_REGULATION_INNINGS = 9


def _decided_inning(by_inning: dict[int, dict[str, int]]) -> int | None:
    """Return the inning a game was decided in, or ``None`` when it ended tied.

    A game cannot end before the ninth, and the home team does not bat once it is
    already ahead in the top half. Both facts are needed: without the first, the
    earliest lead would end the game; without the second, a 3-2 game would look
    undecided only because the bottom of the ninth was never recorded.
    """
    away = home = 0
    for inning in range(1, max(by_inning, default=0) + 1):
        halves = by_inning.get(inning, {})
        away += halves.get("away", 0)
        if inning >= _REGULATION_INNINGS and home > away:
            return inning
        home += halves.get("home", 0)
        if inning >= _REGULATION_INNINGS and away != home:
            return inning
    return None


def _played_innings(
    by_inning: dict[int, dict[str, int]],
    *,
    domain_max: int,
    pbp_max: int,
    game_minutes: int | None,
    curtailed: bool,
) -> tuple[int, str]:
    """Return how many innings were played, with the evidence behind that number.

    ``game_inning_scores`` fills every game out to 12 innings in 2002~2019 and
    2024~2025 — 0-0 rows for innings nobody played — and stops at the real inning in
    2021~2023, so the table alone cannot say how far a game went. Believing it either
    way has already put false text in the index: ``20240630SSKT1`` was called after
    nine innings and its chunk read ``연장 3회``. Two things settle it instead. The
    score ends a game exactly when the game ends, which trims the filling; and a
    curtailment caption or a running time no full game fits in says play stopped early,
    which trims the innings nobody played at all.
    """
    if curtailed or (game_minutes is not None and game_minutes <= _SHORT_GAME_MINUTES):
        if pbp_max:
            return min(pbp_max, domain_max), "curtailed"
        # 조기 종료는 확실하지만 몇 회까지 치렀는지 기록이 없다. 득점이 확인된
        # 마지막 이닝까지만 적으면 적힌 모든 줄이 실제로 치른 이닝이 된다.
        return _last_scoring_inning(by_inning), "curtailed_unknown"
    decided = _decided_inning(by_inning)
    if decided:
        return decided, "decided"
    if pbp_max >= _REGULATION_INNINGS:
        return pbp_max, "pbp"
    return domain_max, "domain"


def _line_score_notes(innings: int, away_score: int | None, home_score: int | None, evidence: str) -> str:
    """Add only the notes the innings count and the score support.

    A tie is a fact of the score, not of ``game_status``: ``20210529NCLT1`` is stored
    ``COMPLETED`` at 10-10 and would otherwise read like a win.
    """
    notes: list[str] = []
    if innings > _REGULATION_INNINGS:
        notes.append(f"연장 {innings - _REGULATION_INNINGS}회")
    if away_score is not None and home_score is not None and away_score == home_score:
        notes.append("무승부")
    elif evidence == "curtailed_unknown":
        notes.append("조기 종료")
    elif innings < _REGULATION_INNINGS:
        notes.append(f"{innings}회 종료")
    return f" ({', '.join(notes)})" if notes else ""


def _iter_inning_score_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_inning_scores에서 경기 라인스코어 청크를 생성합니다 (경기당 1청크)."""
    season_codes = _game_season_codes(session)
    from itertools import groupby

    from sqlalchemy import or_

    from src.models.game import Game, GameInningScore

    query = (
        session.query(GameInningScore, Game)
        .join(Game, GameInningScore.game_id == Game.game_id)
        .filter(or_(Game.game_status.is_(None), Game.game_status.notin_(("CANCELLED", "POSTPONED"))))
        .order_by(
            Game.game_date,
            Game.game_id,
            GameInningScore.inning,
            GameInningScore.team_side,
        )
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    pbp_maxima, curtailed_games = _pbp_inning_evidence(session)
    minutes_by_game = _game_minutes_by_id(session)
    team_names = _team_name_map(session)

    for count, (game_id, group) in enumerate(
        groupby(query.yield_per(5000), key=lambda row: row[0].game_id),
        start=1,
    ):
        if limit and count > limit:
            break
        by_inning: dict[int, dict[str, int]] = {}
        game = None
        for inning_row, game_row in group:
            game = game_row
            by_inning.setdefault(inning_row.inning, {})[inning_row.team_side] = inning_row.runs or 0
        if game is None or not by_inning:
            continue

        innings, evidence = _played_innings(
            by_inning,
            domain_max=max(by_inning),
            pbp_max=pbp_maxima.get(game_id, 0),
            game_minutes=minutes_by_game.get(game_id),
            curtailed=game_id in curtailed_games,
        )
        away = team_names.get(game.away_team or "", game.away_team or "?")
        home = team_names.get(game.home_team or "", game.home_team or "?")
        date_str = str(game.game_date) if game.game_date else "날짜불명"
        away_score = game.away_score if game.away_score is not None else "?"
        home_score = game.home_score if game.home_score is not None else "?"
        notes = _line_score_notes(innings, game.away_score, game.home_score, evidence)
        inning_runs = [
            (number, by_inning.get(number, {}).get("away", 0), by_inning.get(number, {}).get("home", 0))
            for number in range(1, innings + 1)
        ]
        content = "\n".join(
            [
                "경기 라인스코어",
                f"경기: {game_id}",
                f"경기일: {date_str}",
                f"{away} {away_score} - {home_score} {home}{notes}",
                "이닝별: " + ", ".join(f"{number}회 {a}-{h}" for number, a, h in inning_runs),
            ]
        )
        yield {
            "source_table": "game_inning_scores",
            "source_row_id": f"{game_id}_line",
            "title": f"[{date_str}] {away} vs {home} 라인스코어",
            "content": content,
            "team_id": game.home_team,
            "player_id": None,
            "season_year": (
                game.game_date.year if game.game_date else _season_year_from_id(cast("int | None", game.season_id))
            ),
            "document_type": "game_line_score",
            "game_date": game.game_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game_id)),
            "meta": {
                "kind": "game_line_score",
                "game_id": game_id,
                "innings_played": innings,
                "innings_evidence": evidence,
                "innings": [
                    {"inning": number, "away_runs": runs_away, "home_runs": runs_home}
                    for number, runs_away, runs_home in inning_runs
                ],
            },
        }


def _iter_lineup_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_lineups에서 경기 라인업 청크를 생성합니다 (게임+팀별 1청크)."""
    season_codes = _game_season_codes(session)
    from itertools import groupby

    from src.models.game import Game, GameLineup

    query = (
        session.query(GameLineup, Game)
        .join(Game, GameLineup.game_id == Game.game_id)
        .order_by(
            Game.game_date,
            GameLineup.game_id,
            GameLineup.team_side,
            GameLineup.batting_order,
            GameLineup.appearance_seq,
        )
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    for count, (key, group) in enumerate(
        groupby(query.yield_per(2000), key=lambda row: (row[0].game_id, row[0].team_side)),
        start=1,
    ):
        game_id, team_side = key
        lines: list[str] = []
        game_date = None
        season_id = None
        team_code = None
        for lineup, game in group:
            game_date = game.game_date
            season_id = game.season_id
            team_code = lineup.team_code or game.home_team if lineup.team_side == "home" else game.away_team
            pos = _real_text(lineup.standard_position) or _real_text(lineup.position) or ""
            # A missing batting order is a source-data gap, not a substitution. Rendering it as
            # "None번" and tagging it "[교체]" states two facts the row does not support: every
            # one of the 2,278 such rows (2,201 of them in 2001) carries neither a slot nor a
            # starter flag, so the index has never seen a real substitute through this branch.
            slot = f"{lineup.batting_order}번 " if lineup.batting_order is not None else ""
            substitute = " [교체]" if lineup.is_starter is False and lineup.batting_order is not None else ""
            lines.append(
                f"{slot}{lineup.player_name} ({pos}){substitute}" if pos else f"{slot}{lineup.player_name}{substitute}"
            )
        content = (
            f"경기일: {game_date}, 경기 ID: {game_id}, "
            f"{'홈' if team_side == 'home' else '원정'}팀 {team_code} 라인업: " + ", ".join(lines)
        )
        yield {
            "source_table": "game_lineups",
            "source_row_id": f"{game_id}_{team_side}",
            "title": f"[{game_date}] {team_code} 라인업 ({game_id})",
            "content": content,
            "team_id": team_code,
            "player_id": None,
            "season_year": game_date.year if game_date else _season_year_from_id(season_id),
            "document_type": "lineup",
            "game_date": str(game_date) if game_date else None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game_id)),
            "meta": {"game_id": game_id, "team_side": team_side, "team_code": team_code},
        }
        if limit and count >= limit:
            break


def _iter_rankings_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """stat_rankings에서 시즌별/지표별 상위 순위 청크를 생성합니다."""
    from itertools import groupby

    from src.models.rankings import StatRanking

    query = session.query(StatRanking)
    if season:
        query = query.filter(StatRanking.season == season)
    query = query.order_by(
        StatRanking.season.desc(),
        StatRanking.metric,
        StatRanking.rank.asc(),
        StatRanking.entity_label,
        StatRanking.entity_id,
        StatRanking.team_id,
    )
    if limit:
        query = query.limit(limit)

    for count, (r_season, metric, group) in enumerate(
        (
            (r_season, metric, tuple(rows))
            for (r_season, metric), rows in groupby(query.yield_per(1000), key=lambda r: (r.season, r.metric))
        ),
        start=1,
    ):
        top = [
            f"{row.rank}위 {row.entity_label}" + (f" ({row.team_id})" if row.team_id else "") + f" {row.value}"
            for row in group
            if row.rank <= _RANKING_TOP_N
        ]
        if not top:
            continue
        content = f"{r_season}시즌 KBO {metric} 순위: " + ", ".join(top)
        yield {
            "source_table": "stat_rankings",
            "source_row_id": f"{r_season}_{metric}",
            "title": f"{r_season}시즌 {metric} 순위",
            "content": content,
            "team_id": None,
            "player_id": None,
            "season_year": r_season,
            "document_type": "ranking",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {"metric": metric, "season": r_season},
        }
        if limit and count >= limit:
            break


def _iter_team_chunks(session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """teams에서 구단 정보 청크를 생성합니다."""
    from src.models.team import Team

    query = session.query(Team)
    if limit:
        query = query.limit(limit)

    for team in query.yield_per(100):
        aliases = _clean_aliases(team.aliases)
        aliases_str = f" (별칭: {', '.join(aliases)})" if aliases else ""
        status_str = "" if team.is_active else " (해체/휴면 구단)"
        content = (
            f"구단: {team.team_name} ({team.team_short_name}){status_str} — "
            f"연고: {team.city}, 창단: {team.founded_year}년"
            + (f", 홈구장: {team.stadium_name}" if team.stadium_name else "")
            + aliases_str
        )
        yield {
            "source_table": "teams",
            "source_row_id": team.team_id,
            "title": f"구단 정보: {team.team_name}",
            "content": content,
            "team_id": team.team_id,
            "player_id": None,
            "season_year": None,
            "document_type": "team_info",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": None,
            "meta": {
                "team_id": team.team_id,
                "team_name": team.team_name,
                "city": team.city,
                "is_active": team.is_active,
            },
        }


def _iter_highlight_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_highlights에서 경기 명장면 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game, GameHighlight

    query = (
        session.query(GameHighlight, Game)
        .join(Game, GameHighlight.game_id == Game.game_id)
        .order_by(Game.game_date.desc(), GameHighlight.wpa.desc())
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))
    if limit:
        query = query.limit(limit)

    for highlight, game in query.yield_per(200):
        tags_str = f" [태그: {', '.join(highlight.tags)}]" if highlight.tags else ""
        wpa_str = f" (WPA {highlight.wpa:+.3f})" if highlight.wpa is not None else ""
        content = (
            f"{game.game_date} {game.away_team} vs {game.home_team} "
            f"{highlight.inning}회{highlight.inning_half or ''} "
            f"{highlight.highlight_type}: {highlight.description}{tags_str}{wpa_str}"
        )
        yield {
            "source_table": "game_highlights",
            "source_row_id": stable_highlight_source_row_id(
                game.game_id,
                highlight.highlight_type,
                highlight.event_seq,
                highlight.description,
            ),
            "title": f"[{game.game_date}] {game.away_team} vs {game.home_team} 하이라이트",
            "content": content,
            "team_id": game.home_team,
            "player_id": None,
            "season_year": game.game_date.year if game.game_date else _season_year_from_id(game.season_id),
            "document_type": "highlight",
            "game_date": str(game.game_date),
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "game_id": game.game_id,
                "highlight_type": highlight.highlight_type,
                "inning": highlight.inning,
                "tags": highlight.tags,
            },
        }


def _iter_pbp_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_play_by_play에서 주요 승부처 및 득점 이벤트 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game, GamePlayByPlay

    query = (
        session.query(GamePlayByPlay, Game)
        .join(Game, GamePlayByPlay.game_id == Game.game_id)
        .filter(GamePlayByPlay.play_description.is_not(None))
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    keywords = [
        "홈런",
        "적시타",
        "안타",
        "삼진",
        "병살타",
        "도루",
        "결승타",
        "타점",
        "끝내기",
        "만루홈런",
        "역전타",
        "득점권",
    ]
    count = 0
    for pbp, game in query.yield_per(500):
        desc = pbp.play_description or ""
        if not any(kw in desc for kw in keywords):
            continue

        content = (
            f"경기일: {game.game_date}, 경기: {game.away_team} vs {game.home_team}, "
            f"이닝: {pbp.inning}회{pbp.inning_half or ''}, "
            f"투수: {pbp.pitcher_name or '미상'}, 타자: {pbp.batter_name or '미상'}, "
            f"내용: {desc}"
        )
        yield {
            "source_table": "game_play_by_play",
            "source_row_id": stable_pbp_source_row_id(
                PbpSourceIdentity(
                    game_id=pbp.game_id,
                    source_row_index=pbp.source_row_index,
                    inning=pbp.inning,
                    inning_half=pbp.inning_half,
                    pitcher_name=pbp.pitcher_name,
                    batter_name=pbp.batter_name,
                    play_description=desc,
                    event_type=pbp.event_type,
                    result=pbp.result,
                    source_name=pbp.source_name,
                )
            ),
            "title": (
                f"[{game.game_date}] {game.away_team} vs {game.home_team} "
                f"{pbp.inning}회{pbp.inning_half or ''} {pbp.batter_name or ''}"
            ),
            "content": content,
            "team_id": game.home_team,
            "player_id": str(pbp.player_id) if pbp.player_id else None,
            "season_year": game.game_date.year if game.game_date else _season_year_from_id(game.season_id),
            "document_type": "game_play_by_play",
            "game_date": str(game.game_date),
            "published_at": None,
            "source_url": None,
            "language": "ko",
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "game_id": game.game_id,
                "inning": pbp.inning,
                "event_type": pbp.event_type,
            },
        }
        count += 1
        if limit and count >= limit:
            break


def _iter_pbp_chunks_keyset(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Stream PBP rows with SQL keyword filtering and an integer keyset."""
    season_codes = _game_season_codes(session)
    from sqlalchemy import or_

    from src.models.game import Game, GamePlayByPlay

    last_id = 0
    emitted = 0
    keyword_filter = or_(*(GamePlayByPlay.play_description.contains(keyword) for keyword in _PBP_KEYWORDS))
    while True:
        query = (
            session.query(
                GamePlayByPlay.id,
                GamePlayByPlay.game_id,
                GamePlayByPlay.inning,
                GamePlayByPlay.inning_half,
                GamePlayByPlay.pitcher_name,
                GamePlayByPlay.batter_name,
                GamePlayByPlay.play_description,
                GamePlayByPlay.event_type,
                GamePlayByPlay.result,
                GamePlayByPlay.player_id,
                GamePlayByPlay.source_row_index,
                GamePlayByPlay.source_name,
                Game.game_date,
                Game.away_team,
                Game.home_team,
                Game.season_id,
            )
            .join(Game, GamePlayByPlay.game_id == Game.game_id)
            .filter(GamePlayByPlay.id > last_id, GamePlayByPlay.play_description.is_not(None), keyword_filter)
        )
        if season:
            query = query.filter(Game.season_id.in_(_season_ids(season)))
        rows = query.order_by(GamePlayByPlay.id.asc()).limit(_PBP_SCAN_BATCH_SIZE).all()
        if not rows:
            return
        for row in rows:
            (
                pbp_id,
                game_id,
                inning,
                inning_half,
                pitcher_name,
                batter_name,
                desc,
                event_type,
                result,
                player_id,
                source_row_index,
                source_name,
                game_date,
                away_team,
                home_team,
                season_id,
            ) = row
            last_id = int(pbp_id)
            content = (
                f"경기일: {game_date}, 경기: {away_team} vs {home_team}, "
                f"이닝: {inning}회{inning_half or ''}, "
                f"투수: {pitcher_name or '미상'}, 타자: {batter_name or '미상'}, 내용: {desc}"
            )
            yield {
                "source_table": "game_play_by_play",
                "source_row_id": stable_pbp_source_row_id(
                    PbpSourceIdentity(
                        game_id=game_id,
                        source_row_index=source_row_index,
                        inning=inning,
                        inning_half=inning_half,
                        pitcher_name=pitcher_name,
                        batter_name=batter_name,
                        play_description=desc,
                        event_type=event_type,
                        result=result,
                        source_name=source_name,
                    )
                ),
                "title": f"[{game_date}] {away_team} vs {home_team} {inning}회{inning_half or ''} {batter_name or ''}",
                "content": content,
                "team_id": home_team,
                "player_id": str(player_id) if player_id else None,
                "season_year": game_date.year if game_date else _season_year_from_id(season_id),
                "document_type": "game_play_by_play",
                "game_date": str(game_date),
                "published_at": None,
                "source_url": None,
                "language": _DEFAULT_LANGUAGE,
                "league_type_code": season_codes.get(str(game_id)),
                "meta": {"game_id": game_id, "inning": inning, "event_type": event_type},
            }
            emitted += 1
            if limit and emitted >= limit:
                return


# ─── 소스 매핑 ────────────────────────────────────────────────────────────────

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


def _process_source(
    source_name: str,
    chunk_iter: Iterator[dict[str, Any]],
    embedding_service: object,
    index_session: Session,
    *,
    dry_run: bool,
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
            _persist_index_batch(batch, index_session)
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


#: Reasons the build cannot proceed, kept here so the raise sites stay readable.
_VECTOR_STORE_UNREACHABLE = "vector DB에 연결할 수 없습니다. pgvector 설정과 PGVECTOR_URL을 확인하세요."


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
