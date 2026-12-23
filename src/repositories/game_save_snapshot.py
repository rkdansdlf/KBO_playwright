"""Session-scoped snapshot persistence helpers for live scoreboard updates."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from src.repositories.game_helper_normalization import _resolve_winner
from src.repositories.game_season_resolution import _resolve_game_season_id
from src.utils.game_status import (
    GameStatusEvidence,
    derive_stable_game_status,
    is_terminal_status,
    normalize_game_status,
)

if TYPE_CHECKING:
    from datetime import date

    from sqlalchemy.orm import Session

    from src.models.game import Game
    from src.repositories.game_save_models import SnapshotContext


def _apply_snapshot_game_fields(
    session: Session,
    game: Game,
    ctx: SnapshotContext,
) -> None:
    game.game_date = ctx.game_date
    game.stadium = ctx.metadata.get("stadium") or game.stadium
    game.home_team = ctx.home_info.get("code") or game.home_team
    game.away_team = ctx.away_info.get("code") or game.away_team
    _apply_snapshot_scores(game, ctx.away_info, ctx.home_info)
    _apply_snapshot_starting_pitchers(game, ctx.pitchers)

    season_id = _resolve_game_season_id(session, ctx.game_data, ctx.game_date, game.season_id)
    if season_id:
        game.season_id = season_id

    explicit_status = normalize_game_status(ctx.status)
    if explicit_status and (not is_terminal_status(game.game_status) or is_terminal_status(explicit_status)):
        game.game_status = explicit_status


def _apply_snapshot_scores(game: Game, away_info: dict[str, Any], home_info: dict[str, Any]) -> None:
    if home_info.get("score") is not None:
        game.home_score = home_info.get("score")
    if away_info.get("score") is not None:
        game.away_score = away_info.get("score")


def _apply_snapshot_starting_pitchers(game: Game, pitchers: dict[str, Any]) -> None:
    home_pitcher_data = next((p for p in pitchers.get("home", []) if p.get("is_starting")), None)
    away_pitcher_data = next((p for p in pitchers.get("away", []) if p.get("is_starting")), None)
    if home_pitcher_data and home_pitcher_data.get("player_name"):
        game.home_pitcher = home_pitcher_data.get("player_name")
    if away_pitcher_data and away_pitcher_data.get("player_name"):
        game.away_pitcher = away_pitcher_data.get("player_name")


def _apply_snapshot_status_and_winner(
    game: Game,
    game_date: date,
    status: str | None,
    *,
    has_inning_rows: bool,
) -> None:
    has_progress = has_inning_rows or game.home_score is not None or game.away_score is not None
    stable_status = derive_stable_game_status(
        GameStatusEvidence(
            game_date=game_date,
            current_status=game.game_status,
            new_status=status,
            home_score=game.home_score,
            away_score=game.away_score,
            has_progress_evidence=has_progress,
        ),
    )
    game.game_status = stable_status

    if game.home_score is not None and game.away_score is not None and is_terminal_status(stable_status):
        game.winning_team, game.winning_score = _resolve_winner(
            {"code": game.home_team, "score": game.home_score},
            {"code": game.away_team, "score": game.away_score},
        )
