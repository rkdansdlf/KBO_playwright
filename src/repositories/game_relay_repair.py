"""Parent game repair helpers for relay persistence."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy.exc import SQLAlchemyError

from src.constants import KST
from src.models.game import (
    Game,
    GameBattingStat,
    GameInningScore,
    GameLineup,
    GamePitchingStat,
)
from src.repositories.game_helpers import (
    GAME_STATUS_UNRESOLVED,
    _apply_game_team_identity,
    _enrich_existing_child_team_identity,
    _has_game_child_rows,
    _infer_pitcher_from_children,
    _infer_score_from_children,
    _infer_team_code_from_children,
    _resolve_terminal_status,
    _resolve_winner,
)
from src.repositories.game_season_resolution import (
    _resolve_game_season_id,
)
from src.utils.date_helpers import parse_date_str

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import date

    from sqlalchemy.orm import Session

__all__ = [
    "_apply_repaired_game_fields",
    "_apply_repaired_game_pitchers",
    "_apply_repaired_game_scores",
    "_apply_repaired_game_season",
    "_apply_repaired_game_status",
    "_apply_repaired_game_teams",
    "_game_date_from_game_id",
    "_get_or_create_game_parent",
    "_has_repairable_game_children",
]


def _has_repairable_game_children(
    session: Session,
    game_id: str,
    *,
    has_game_child_rows_fn: Callable[..., bool] = _has_game_child_rows,
) -> bool:
    for model in (GameInningScore, GameLineup, GameBattingStat, GamePitchingStat):
        try:
            if has_game_child_rows_fn(session, model, game_id):
                return True
        except SQLAlchemyError:
            continue
    return False


def _game_date_from_game_id(game_id: str) -> date:
    try:
        return parse_date_str(game_id[:8])
    except ValueError:
        return datetime.now(KST).date()


def _get_or_create_game_parent(session: Session, game_id: str, game_date: date) -> Game:
    game = session.query(Game).filter(Game.game_id == game_id).one_or_none()
    if game:
        return game
    game = Game(game_id=game_id, game_date=game_date)
    session.add(game)
    session.flush()
    return game


def _apply_repaired_game_season(
    session: Session,
    game: Game,
    game_date: date,
    season_year: int,
    *,
    resolve_game_season_id_fn: Callable[..., int | None] = _resolve_game_season_id,
) -> None:
    game.game_date = game_date
    season_id = resolve_game_season_id_fn(
        session,
        {"season_year": season_year, "season_type": "regular"},
        game_date,
        game.season_id,
    )
    if season_id:
        game.season_id = season_id


def _apply_repaired_game_teams(
    session: Session,
    game: Game,
    game_id: str,
    season_year: int,
    *,
    infer_team_code_from_children_fn: Callable[..., str | None] = _infer_team_code_from_children,
) -> None:
    away_team = infer_team_code_from_children_fn(session, game_id, "away", season_year)
    home_team = infer_team_code_from_children_fn(session, game_id, "home", season_year)
    if away_team:
        game.away_team = away_team
    if home_team:
        game.home_team = home_team


def _apply_repaired_game_scores(
    session: Session,
    game: Game,
    game_id: str,
    *,
    infer_score_from_children_fn: Callable[..., int | None] = _infer_score_from_children,
) -> None:
    away_score = infer_score_from_children_fn(session, game_id, "away")
    home_score = infer_score_from_children_fn(session, game_id, "home")
    if away_score is not None:
        game.away_score = away_score
    if home_score is not None:
        game.home_score = home_score


def _apply_repaired_game_pitchers(session: Session, game: Game, game_id: str) -> None:
    away_pitcher = _infer_pitcher_from_children(session, game_id, "away")
    home_pitcher = _infer_pitcher_from_children(session, game_id, "home")
    if away_pitcher:
        game.away_pitcher = away_pitcher
    if home_pitcher:
        game.home_pitcher = home_pitcher


def _apply_repaired_game_status(game: Game) -> None:
    if game.home_score is not None and game.away_score is not None:
        game.winning_team, game.winning_score = _resolve_winner(
            {"code": game.home_team, "score": game.home_score},
            {"code": game.away_team, "score": game.away_score},
        )
        game.game_status = _resolve_terminal_status(game.home_score, game.away_score)
    elif not game.game_status:
        game.game_status = GAME_STATUS_UNRESOLVED


def _apply_repaired_game_fields(
    session: Session,
    game_id: str,
    *,
    apply_repaired_game_season_fn: Callable[..., None] = _apply_repaired_game_season,
    apply_repaired_game_teams_fn: Callable[..., None] = _apply_repaired_game_teams,
    apply_repaired_game_scores_fn: Callable[..., None] = _apply_repaired_game_scores,
) -> None:
    game_date = _game_date_from_game_id(game_id)
    season_year = game_date.year
    game = _get_or_create_game_parent(session, game_id, game_date)
    apply_repaired_game_season_fn(session, game, game_date, season_year)
    apply_repaired_game_teams_fn(session, game, game_id, season_year)
    apply_repaired_game_scores_fn(session, game, game_id)
    _apply_repaired_game_pitchers(session, game, game_id)
    _apply_repaired_game_status(game)
    _apply_game_team_identity(game, season_year)
    _enrich_existing_child_team_identity(session, game_id, season_year)
