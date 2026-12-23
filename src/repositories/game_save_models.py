"""Context dataclasses and evidence projection helpers for game saving."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from src.repositories.game_helpers import (
    _build_batting_stats,
    _build_lineups,
    _build_pitching_stats,
    _prepare_player_rows,
)

if TYPE_CHECKING:
    from datetime import date

    from sqlalchemy.orm import Session

    from src.services.game_write_contract import GameWriteContract, GameWriteSource


@dataclass(frozen=True)
class DetailSaveContext:
    """DetailSaveContext class."""

    game_id: str
    game_date: date
    source: GameWriteSource
    write_contract: GameWriteContract | None


@dataclass(frozen=True)
class DetailEvidenceContext:
    """Context required to record detail-source evidence."""

    session: Session
    game_data: dict[str, Any]
    detail: DetailSaveContext
    inning_rows: list[dict[str, Any]]
    summary_rows: list[dict[str, Any]]
    allow_partial: bool
    source_crawler: str


@dataclass(frozen=True)
class SnapshotContext:
    """SnapshotContext class."""

    game_data: dict[str, Any]
    game_date: date
    metadata: dict[str, Any]
    away_info: dict[str, Any]
    home_info: dict[str, Any]
    pitchers: dict[str, Any]
    status: str | None


def _has_full_detail_payload(
    hitters: dict[str, list[dict[str, Any]]],
    pitchers: dict[str, list[dict[str, Any]]],
) -> bool:
    """Return whether both teams have hitter and pitcher rows."""
    return all(bool(rows.get(side)) for rows in (hitters, pitchers) for side in ("away", "home"))


def _build_detail_evidence_projection(
    game_data: dict[str, Any],
    game_id: str,
    game_date: date,
    inning_rows: list[dict[str, Any]],
    summary_rows: list[dict[str, Any]],
) -> dict[str, object]:
    """Build the normalized projection used for source-to-DB comparison."""
    teams = game_data.get("teams", {}) or {}
    away_info = teams.get("away", {}) or {}
    home_info = teams.get("home", {}) or {}
    hitters = game_data.get("hitters", {}) or {}
    pitchers = game_data.get("pitchers", {}) or {}
    lineup_rows = _prepare_player_rows(
        game_id,
        "game_lineups",
        _build_lineups(game_id, hitters, season_year=game_date.year),
    )
    batting_rows = _prepare_player_rows(
        game_id,
        "game_batting_stats",
        _build_batting_stats(game_id, hitters, season_year=game_date.year),
    )
    pitching_rows = _prepare_player_rows(
        game_id,
        "game_pitching_stats",
        _build_pitching_stats(game_id, pitchers, season_year=game_date.year),
    )
    return {
        "game": {
            "game_id": game_id,
            "game_date": game_date,
            "home_team": home_info.get("code"),
            "away_team": away_info.get("code"),
            "home_score": home_info.get("score"),
            "away_score": away_info.get("score"),
        },
        "metadata": {
            "stadium_code": game_data.get("metadata", {}).get("stadium_code"),
            "stadium_name": game_data.get("metadata", {}).get("stadium"),
            "attendance": game_data.get("metadata", {}).get("attendance"),
            "game_time_minutes": game_data.get("metadata", {}).get("duration_minutes"),
            "weather": game_data.get("metadata", {}).get("weather"),
        },
        "innings": sorted(inning_rows, key=_projection_sort_key),
        "lineups": sorted(lineup_rows, key=_projection_sort_key),
        "batting": sorted(batting_rows, key=_projection_sort_key),
        "pitching": sorted(pitching_rows, key=_projection_sort_key),
        "summary": sorted(summary_rows, key=_projection_sort_key),
    }


def _projection_sort_key(row: dict[str, Any]) -> tuple[str, ...]:
    return (
        str(row.get("team_side") or ""),
        str(row.get("appearance_seq") or row.get("inning") or ""),
        str(row.get("player_id") or row.get("player_name") or ""),
        str(row.get("summary_type") or ""),
    )


@dataclass(frozen=True)
class PregameContext:
    """PregameContext class."""

    game_id: str
    game_date: date
    away_code: str | None
    home_code: str | None


@dataclass(frozen=True)
class PregameGameFieldInput:
    """PregameGameFieldInput class."""

    game_date: date
    away_code: str | None
    home_code: str | None
    away_starter: str | None
    home_starter: str | None


@dataclass(frozen=True)
class PregameLineupContext:
    """PregameLineupContext class."""

    game_id: str
    season_year: int
    away_code: str | None
    home_code: str | None


@dataclass(frozen=True)
class StartersInfo:
    """StartersInfo class."""

    away_starter: str | None
    away_starter_id: int | None
    home_starter: str | None
    home_starter_id: int | None
    start_pitcher_announced: object
