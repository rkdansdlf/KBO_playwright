"""Regular-season checks for the statistical quality gate."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy import case, func, select

from src.constants import IP_FRAC_THIRD, IP_FRAC_TWO_THIRDS, MAX_OUTS
from src.models.game import Game, GameBattingStat, GamePitchingStat
from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching
from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES
from src.validators.quality_gate_common import (
    PITCHING_OUTS_RELATIVE_TOLERANCE,
    PitchingCumulativeRow,
    _batting_pa_mismatch,
    build_quality_result,
    get_regular_season_ids,
    pitching_decision_issue,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlalchemy.orm import Session


def validate_season_batting(
    session: Session,
    season: int,
    league: str = "REGULAR",
    *,
    cumulative_map_fn: Callable[[Sequence[Any]], dict[Any, Any]],
) -> dict[str, Any]:
    """Compare PlayerSeasonBatting (cumulative) with GameBattingStat sum (transactional).

    Args:
        session: Session.
        season: Season year.
        league: League.
        cumulative_map_fn: Collapses cumulative rows to one per player.

    """
    if league != "REGULAR":
        return build_quality_result(season=season, league=league)

    reg_season_ids = get_regular_season_ids(session, season)
    if not reg_season_ids:
        return build_quality_result(
            season=season,
            league=league,
            error=f"No Regular Season IDs found for {season}",
        )

    # 1. Get cumulative totals per player
    cumulative_stmt = select(
        PlayerSeasonBatting.id,
        PlayerSeasonBatting.player_id,
        PlayerSeasonBatting.plate_appearances,
        PlayerSeasonBatting.hits,
        PlayerSeasonBatting.runs,
        PlayerSeasonBatting.home_runs,
        PlayerSeasonBatting.team_code,
        PlayerSeasonBatting.canonical_team_code,
        PlayerSeasonBatting.source,
    ).where(
        PlayerSeasonBatting.season == season,
        PlayerSeasonBatting.league == league,
    )
    cumulative_data = session.execute(cumulative_stmt).all()
    cumulative_map = cumulative_map_fn(cumulative_data)

    # 2. Get transactional totals per player
    transactional_stmt = (
        select(
            GameBattingStat.player_id,
            func.sum(GameBattingStat.plate_appearances).label("pa"),
            func.sum(GameBattingStat.hits).label("hits"),
            func.sum(GameBattingStat.runs).label("runs"),
            func.sum(GameBattingStat.home_runs).label("hr"),
        )
        .join(
            Game,
            Game.game_id == GameBattingStat.game_id,
        )
        .where(
            Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
            Game.season_id.in_(reg_season_ids),
        )
        .group_by(GameBattingStat.player_id)
    )

    transactional_data = session.execute(transactional_stmt).all()
    mismatches = []
    for row in transactional_data:
        pid = row.player_id
        if pid is None:
            continue
        if pid not in cumulative_map:
            mismatches.append(
                {
                    "player_id": pid,
                    "issue": "Missing cumulative record",
                    "transactional": {"pa": row.pa, "hits": row.hits},
                },
            )
            continue

        cum = cumulative_map[pid]
        # Allow 0.5% tolerance or small absolute diff (1-2 units)
        # because KBO site sometimes has sync delay between summary and detail
        diff = (row.pa or 0) - (cum.plate_appearances or 0)
        if _batting_pa_mismatch(diff, cum.plate_appearances or 0):
            mismatches.append(
                {
                    "player_id": pid,
                    "issue": "Transactional PA > Cumulative PA",
                    "cumulative": cum.plate_appearances,
                    "transactional": row.pa,
                },
            )

    return build_quality_result(
        season=season,
        league=league,
        checked_players=len(transactional_data),
        mismatches=mismatches,
    )


def resolve_pitching_cumulative_outs(cumulative_row: PitchingCumulativeRow) -> int | None:
    """Resolve a cumulative pitching row to outs, or None when it cannot say."""
    cum_outs = cumulative_row.innings_outs
    if cum_outs is not None:
        return int(cum_outs)
    if cumulative_row.extra_stats and "innings_outs" in cumulative_row.extra_stats:
        return int(cumulative_row.extra_stats["innings_outs"])
    if cumulative_row.innings_pitched is None:
        return None
    ip = float(cumulative_row.innings_pitched)
    whole = int(ip)
    frac = round((ip - whole) * 100)
    if frac == IP_FRAC_THIRD:
        return whole * 3 + 1
    if frac == IP_FRAC_TWO_THIRDS:
        return whole * 3 + 2
    return whole * 3


def pitching_outs_mismatch(row: object, cumulative_outs: int | None) -> dict[str, Any] | None:
    """Return a mismatch entry when transactional outs exceed cumulative outs."""
    diff = (row.outs or 0) - (cumulative_outs or 0)  # type: ignore[attr-defined]
    if diff <= MAX_OUTS or (
        cumulative_outs is not None and diff / (cumulative_outs or 1) <= PITCHING_OUTS_RELATIVE_TOLERANCE
    ):
        return None
    return {
        "player_id": row.player_id,  # type: ignore[attr-defined]
        "issue": "Transactional Outs > Cumulative Outs",
        "cumulative": cumulative_outs,
        "transactional": row.outs,  # type: ignore[attr-defined]
    }


def missing_pitching_cumulative_record(row: object) -> dict[str, Any]:
    """Return the mismatch entry for a player with no cumulative pitching row."""
    return {
        "player_id": row.player_id,  # type: ignore[attr-defined]
        "issue": "Missing cumulative record",
        "transactional": {"outs": row.outs, "wins": row.wins},  # type: ignore[attr-defined]
    }


def validate_season_pitching(
    session: Session,
    season: int,
    league: str = "REGULAR",
    *,
    cumulative_map_fn: Callable[[Sequence[Any]], dict[Any, Any]],
) -> dict[str, Any]:
    """Compare PlayerSeasonPitching (cumulative) with GamePitchingStat sum (transactional).

    Args:
        session: Session.
        season: Season year.
        league: League.
        cumulative_map_fn: Collapses cumulative rows to one per player.

    """
    if league != "REGULAR":
        return build_quality_result(season=season, league=league)

    reg_season_ids = get_regular_season_ids(session, season)
    if not reg_season_ids:
        return build_quality_result(
            season=season,
            league=league,
            error=f"No Regular Season IDs found for {season}",
        )

    cumulative_stmt = select(
        PlayerSeasonPitching.id,
        PlayerSeasonPitching.player_id,
        PlayerSeasonPitching.innings_outs,
        PlayerSeasonPitching.innings_pitched,
        PlayerSeasonPitching.extra_stats,
        PlayerSeasonPitching.wins,
        PlayerSeasonPitching.losses,
        PlayerSeasonPitching.saves,
        PlayerSeasonPitching.holds,
        PlayerSeasonPitching.games,
        PlayerSeasonPitching.games_started,
        PlayerSeasonPitching.strikeouts,
        PlayerSeasonPitching.team_code,
        PlayerSeasonPitching.canonical_team_code,
        PlayerSeasonPitching.source,
    ).where(
        PlayerSeasonPitching.season == season,
        PlayerSeasonPitching.league == league,
    )
    cumulative_data = session.execute(cumulative_stmt).all()
    cumulative_map = cumulative_map_fn(cumulative_data)

    # Wins come from the per-game decision column, never from summing
    # GamePitchingStat.wins: that column holds the season-to-date snapshot
    # printed on the boxscore at crawl time, so summing it counts the same
    # win once per appearance after it happened.
    transactional_stmt = (
        select(
            GamePitchingStat.player_id,
            func.sum(GamePitchingStat.innings_outs).label("outs"),
            func.sum(case((GamePitchingStat.decision == "W", 1), else_=0)).label("wins"),
            func.sum(GamePitchingStat.strikeouts).label("so"),
        )
        .join(
            Game,
            Game.game_id == GamePitchingStat.game_id,
        )
        .where(
            Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
            Game.season_id.in_(reg_season_ids),
        )
        .group_by(GamePitchingStat.player_id)
    )

    transactional_data = session.execute(transactional_stmt).all()
    mismatches = []
    for row in transactional_data:
        pid = row.player_id
        if pid is None:
            continue
        if pid not in cumulative_map:
            mismatches.append(missing_pitching_cumulative_record(row))
            continue

        cum = cumulative_map[pid]
        # The row the source-priority collapse selected is the row downstream
        # readers aggregate, so its decisions must be physically possible:
        # at most one of W/L/S/H and at most one start per appearance. Rows
        # the collapse did not select are the regression pack's concern.
        decision_issue = pitching_decision_issue(
            (
                getattr(cum, "wins", None),
                getattr(cum, "losses", None),
                getattr(cum, "saves", None),
                getattr(cum, "holds", None),
                getattr(cum, "games", None),
                getattr(cum, "games_started", None),
            ),
        )
        if decision_issue:
            mismatches.append({"player_id": pid, "issue": f"Impossible pitching decisions: {decision_issue}"})
        cum_outs = resolve_pitching_cumulative_outs(cum)
        mismatch = pitching_outs_mismatch(row, cum_outs)
        if mismatch:
            mismatches.append(mismatch)

    return build_quality_result(
        season=season,
        league=league,
        checked_players=len(transactional_data),
        mismatches=mismatches,
    )


def validate_season_pa_formula(session: Session, season: int, league: str = "REGULAR") -> dict[str, Any]:
    """Validate PA = AB + BB + HBP + SH + SF consistency for game batting stats.

    Args:
        session: Session.
        season: Season year.
        league: League.

    """
    if league != "REGULAR":
        return build_quality_result(season=season, league=league)

    reg_season_ids = get_regular_season_ids(session, season)
    if not reg_season_ids:
        return build_quality_result(
            season=season,
            league=league,
            error=f"No Regular Season IDs found for {season}",
        )

    # Get transactional totals per player from game_batting_stats
    transactional_stmt = (
        select(
            GameBattingStat.player_id,
            func.sum(GameBattingStat.plate_appearances).label("pa"),
            func.sum(GameBattingStat.at_bats).label("ab"),
            func.sum(GameBattingStat.walks).label("bb"),
            func.sum(GameBattingStat.hbp).label("hbp"),
            func.sum(GameBattingStat.sacrifice_hits).label("sh"),
            func.sum(GameBattingStat.sacrifice_flies).label("sf"),
        )
        .join(
            Game,
            Game.game_id == GameBattingStat.game_id,
        )
        .where(
            Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
            Game.season_id.in_(reg_season_ids),
        )
        .group_by(GameBattingStat.player_id)
    )

    transactional_data = session.execute(transactional_stmt).all()
    mismatches = []
    for row in transactional_data:
        pid = row.player_id
        if pid is None:
            continue

        # Calculate expected PA from components
        expected_pa = (row.ab or 0) + (row.bb or 0) + (row.hbp or 0) + (row.sh or 0) + (row.sf or 0)
        actual_pa = row.pa or 0

        if actual_pa != expected_pa:
            mismatches.append(
                {
                    "player_id": pid,
                    "issue": "PA formula mismatch",
                    "expected_pa": expected_pa,
                    "actual_pa": actual_pa,
                    "difference": actual_pa - expected_pa,
                },
            )

    return build_quality_result(
        season=season,
        league=league,
        checked_players=len(transactional_data),
        mismatches=mismatches,
    )
