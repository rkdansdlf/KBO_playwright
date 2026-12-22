"""Pregame preview persistence helpers.

The pregame save writes the announced starters, the ballpark and time, the
lineup and the preview summary. These are the leaf helpers: the entrypoint and
the two functions that touch the patched ``_upsert_metadata`` /
``_new_strict_player_resolver`` stay in :mod:`src.repositories.game_save`.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from src.models.game import Game, GameLineup, GameSummary
from src.repositories.game_helpers import (
    GameSummaryEntry,
    RecordKey,
    _apply_game_team_identity,
    _json_dumps,
    _replace_records_for_side,
    _upsert_game_summary_entry,
)
from src.repositories.game_save_models import PregameGameFieldInput, StartersInfo
from src.utils.game_status import GAME_STATUS_SCHEDULED, is_live_status, is_terminal_status

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from src.repositories.game_save_models import PregameGameFieldInput, StartersInfo


def _clean_pregame_text(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _extract_existing_preview_payload(summary: GameSummary | None) -> dict[str, Any]:
    if not summary or not summary.detail_text:
        return {}
    try:
        payload = json.loads(summary.detail_text)
    except TypeError, json.JSONDecodeError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _resolve_pregame_starter(
    preview_data: dict[str, Any],
    game: Game,
    existing_payload: dict[str, Any],
    side: str,
) -> tuple[str, object | None]:
    starter_key = f"{side}_starter"
    starter_id_key = f"{side}_starter_id"
    pitcher_attr = f"{side}_pitcher"

    raw_starter = _clean_pregame_text(preview_data.get(starter_key))
    existing_game_starter = _clean_pregame_text(getattr(game, pitcher_attr, None))
    existing_payload_starter = _clean_pregame_text(existing_payload.get(starter_key))
    resolved_starter = raw_starter or existing_game_starter or existing_payload_starter

    resolved_starter_id = preview_data.get(starter_id_key)
    if not resolved_starter_id and existing_payload_starter and existing_payload_starter == resolved_starter:
        resolved_starter_id = existing_payload.get(starter_id_key)

    return resolved_starter, resolved_starter_id


def _load_existing_preview_payload(session: Session, game_id: str) -> dict[str, Any]:
    existing_preview_summary = (
        session.query(GameSummary)
        .filter(
            GameSummary.game_id == game_id,
            GameSummary.summary_type == "프리뷰",
            GameSummary.player_name.is_(None),
        )
        .one_or_none()
    )
    return _extract_existing_preview_payload(existing_preview_summary)


def _apply_pregame_game_fields(
    game: Game,
    preview_data: dict[str, Any],
    input_data: PregameGameFieldInput,
) -> None:
    game.game_date = input_data.game_date
    game.away_team = input_data.away_code or game.away_team
    game.home_team = input_data.home_code or game.home_team
    game.stadium = preview_data.get("stadium") or game.stadium
    if input_data.away_starter:
        game.away_pitcher = input_data.away_starter
    if input_data.home_starter:
        game.home_pitcher = input_data.home_starter
    if not is_terminal_status(game.game_status) and not is_live_status(game.game_status):
        game.game_status = GAME_STATUS_SCHEDULED
    _apply_game_team_identity(game, input_data.game_date.year)


def _replace_prepared_lineup_side(
    session: Session,
    game_id: str,
    team_side: str,
    prepared_lineups: list[dict[str, Any]],
) -> None:
    side_rows = [row for row in prepared_lineups if row.get("team_side") == team_side]
    if side_rows:
        _replace_records_for_side(session, RecordKey(GameLineup, game_id, team_side), side_rows)


def _upsert_pregame_summary(
    session: Session,
    preview_data: dict[str, Any],
    game_id: str,
    game_date_str: str,
    starters: StartersInfo,
) -> None:
    preview_payload = {
        "game_id": game_id,
        "game_date": game_date_str,
        "stadium": preview_data.get("stadium"),
        "start_time": preview_data.get("start_time"),
        "away_team_name": preview_data.get("away_team_name"),
        "home_team_name": preview_data.get("home_team_name"),
        "away_starter": starters.away_starter,
        "away_starter_id": starters.away_starter_id,
        "home_starter": starters.home_starter,
        "home_starter_id": starters.home_starter_id,
        "start_pitcher_announced": starters.start_pitcher_announced,
        "lineup_announced": preview_data.get("lineup_announced"),
        "away_lineup": preview_data.get("away_lineup") or [],
        "home_lineup": preview_data.get("home_lineup") or [],
    }
    _upsert_game_summary_entry(
        session,
        GameSummaryEntry(
            game_id=game_id,
            summary_type="프리뷰",
            detail_text=_json_dumps(preview_payload),
        ),
    )
