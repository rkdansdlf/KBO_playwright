"""Futures league checks for the statistical quality gate."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy.orm import load_only

from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching
from src.validators.quality_gate_common import (
    FUTURES_BATTING_TOLERANCE,
    FUTURES_FIP_TOLERANCE,
    FUTURES_PITCHING_TOLERANCE,
    _round_stat_half_up,
    build_quality_result,
    pitching_decision_issue,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


def check_futures_batting_impossible(player: PlayerSeasonBatting) -> str | None:
    """Return why a Futures batting line is physically impossible, or None."""
    pa = player.plate_appearances or 0
    ab = player.at_bats or 0
    hits = player.hits or 0
    doubles = player.doubles or 0
    triples = player.triples or 0
    hr = player.home_runs or 0
    so = player.strikeouts or 0
    walks = player.walks or 0

    if ab > pa:
        return f"AB ({ab}) > PA ({pa})"
    if hits > ab:
        return f"Hits ({hits}) > AB ({ab})"
    if doubles + triples + hr > hits:
        return f"Extra-base hits ({doubles + triples + hr}) > Hits ({hits})"
    if so > pa:
        return f"Strikeouts ({so}) > PA ({pa})"
    if walks > pa:
        return f"Walks ({walks}) > PA ({pa})"
    return None


def check_futures_batting_rates(player: PlayerSeasonBatting) -> list[str]:
    """Return rate-field differences for a Futures batting line."""
    ab = player.at_bats or 0
    hits = player.hits or 0
    doubles = player.doubles or 0
    triples = player.triples or 0
    hr = player.home_runs or 0
    walks = player.walks or 0
    hbp = player.hbp or 0
    sf = player.sacrifice_flies or 0
    avg = player.avg
    obp = player.obp
    slg = player.slg

    diffs = []
    if ab > 0 and avg is not None:
        expected_avg = round(hits / ab, 3)
        if abs(avg - expected_avg) > FUTURES_BATTING_TOLERANCE:
            diffs.append(f"AVG mismatch: recorded={avg}, expected={expected_avg}")

    obp_denom = ab + walks + hbp + sf
    if player.sacrifice_flies is not None and obp_denom > 0 and obp is not None:
        expected_obp = round((hits + walks + hbp) / obp_denom, 3)
        if abs(obp - expected_obp) > FUTURES_BATTING_TOLERANCE:
            diffs.append(f"OBP mismatch: recorded={obp}, expected={expected_obp}")

    if ab > 0 and slg is not None:
        singles = hits - doubles - triples - hr
        tb = singles + 2 * doubles + 3 * triples + 4 * hr
        expected_slg = round(tb / ab, 3)
        if abs(slg - expected_slg) > FUTURES_BATTING_TOLERANCE:
            diffs.append(f"SLG mismatch: recorded={slg}, expected={expected_slg}")
    return diffs


def validate_futures_batting(session: Session, season: int) -> dict[str, Any]:
    """Validate Futures batting stats for impossible values and wOBA consistency.

    Args:
        session: Session.
        season: Season year.

    """
    import contextlib

    from sqlalchemy.exc import SQLAlchemyError

    from src.aggregators.sabermetrics_calculator import SabermetricsCalculator

    players = (
        session.query(PlayerSeasonBatting)
        .options(
            load_only(
                PlayerSeasonBatting.player_id,
                PlayerSeasonBatting.plate_appearances,
                PlayerSeasonBatting.at_bats,
                PlayerSeasonBatting.hits,
                PlayerSeasonBatting.doubles,
                PlayerSeasonBatting.triples,
                PlayerSeasonBatting.home_runs,
                PlayerSeasonBatting.strikeouts,
                PlayerSeasonBatting.walks,
                PlayerSeasonBatting.intentional_walks,
                PlayerSeasonBatting.hbp,
                PlayerSeasonBatting.sacrifice_flies,
                PlayerSeasonBatting.avg,
                PlayerSeasonBatting.obp,
                PlayerSeasonBatting.slg,
                PlayerSeasonBatting.extra_stats,
            ),
        )
        .filter(
            PlayerSeasonBatting.season == season,
            PlayerSeasonBatting.league == "FUTURES",
        )
        .all()
    )

    if not players:
        return build_quality_result(season=season, league="FUTURES")

    lg_constants = None
    with contextlib.suppress(SQLAlchemyError, ValueError):
        lg_constants = SabermetricsCalculator.get_league_constants(session, season, level="KBO2")

    mismatches = []
    for player in players:
        pid = player.player_id

        impossible_issue = check_futures_batting_impossible(player)
        if impossible_issue:
            mismatches.append({"player_id": pid, "issue": f"Impossible batting stats: {impossible_issue}"})
            continue

        rate_diffs = check_futures_batting_rates(player)
        mismatches.extend({"player_id": pid, "issue": diff} for diff in rate_diffs)

        if lg_constants and player.extra_stats and "woba" in player.extra_stats:
            woba = player.extra_stats["woba"]
            metrics = SabermetricsCalculator.calculate_batting_metrics(player, lg_constants)
            expected_woba = metrics["woba"]
            if abs(woba - expected_woba) > FUTURES_BATTING_TOLERANCE:
                mismatches.append(
                    {
                        "player_id": pid,
                        "issue": f"wOBA mismatch: recorded={woba}, calculated={expected_woba}",
                    }
                )

    return build_quality_result(
        season=season,
        league="FUTURES",
        checked_players=len(players),
        mismatches=mismatches,
    )


def check_futures_pitching_impossible(player: PlayerSeasonPitching) -> str | None:
    """Return why a Futures pitching line is physically impossible, or None."""
    outs = player.innings_outs or 0
    er = player.earned_runs or 0
    r_allowed = player.runs_allowed or 0
    walks_allowed = player.walks_allowed or 0
    so = player.strikeouts or 0

    if er > r_allowed:
        return f"Earned Runs ({er}) > Runs Allowed ({r_allowed})"
    decision_issue = pitching_decision_issue(
        (player.wins, player.losses, player.saves, player.holds, player.games, player.games_started),
    )
    if decision_issue:
        return decision_issue
    if outs < 0 or walks_allowed < 0 or so < 0:
        return f"Negative values found (outs={outs}, bb={walks_allowed}, so={so})"
    return None


def check_futures_pitching_rates(player: PlayerSeasonPitching) -> list[str]:
    """Return rate-field differences for a Futures pitching line."""
    outs = player.innings_outs or 0
    er = player.earned_runs or 0
    hits_allowed = player.hits_allowed or 0
    walks_allowed = player.walks_allowed or 0
    era = player.era
    whip = player.whip

    diffs = []
    if outs > 0 and era is not None:
        expected_era = _round_stat_half_up((er * 27) / outs)
        if abs(era - expected_era) > FUTURES_PITCHING_TOLERANCE:
            diffs.append(f"ERA mismatch: recorded={era}, expected={expected_era}")

    if outs > 0 and whip is not None:
        expected_whip = round(((walks_allowed + hits_allowed) * 3) / outs, 2)
        if abs(whip - expected_whip) > FUTURES_PITCHING_TOLERANCE:
            diffs.append(f"WHIP mismatch: recorded={whip}, expected={expected_whip}")
    return diffs


def validate_futures_pitching(session: Session, season: int) -> dict[str, Any]:
    """Validate Futures pitching stats for impossible values and FIP consistency.

    Args:
        session: Session.
        season: Season year.

    """
    import contextlib

    from sqlalchemy.exc import SQLAlchemyError

    from src.aggregators.sabermetrics_calculator import SabermetricsCalculator

    players = (
        session.query(PlayerSeasonPitching)
        .options(
            load_only(
                PlayerSeasonPitching.player_id,
                PlayerSeasonPitching.games,
                PlayerSeasonPitching.innings_outs,
                PlayerSeasonPitching.innings_pitched,
                PlayerSeasonPitching.wins,
                PlayerSeasonPitching.losses,
                PlayerSeasonPitching.saves,
                PlayerSeasonPitching.holds,
                PlayerSeasonPitching.runs_allowed,
                PlayerSeasonPitching.earned_runs,
                PlayerSeasonPitching.hits_allowed,
                PlayerSeasonPitching.home_runs_allowed,
                PlayerSeasonPitching.walks_allowed,
                PlayerSeasonPitching.strikeouts,
                PlayerSeasonPitching.games_started,
                PlayerSeasonPitching.hit_batters,
                PlayerSeasonPitching.era,
                PlayerSeasonPitching.whip,
                PlayerSeasonPitching.fip,
                PlayerSeasonPitching.extra_stats,
            ),
        )
        .filter(
            PlayerSeasonPitching.season == season,
            PlayerSeasonPitching.league == "FUTURES",
        )
        .all()
    )

    if not players:
        return build_quality_result(season=season, league="FUTURES")

    lg_constants = None
    with contextlib.suppress(SQLAlchemyError, ValueError):
        lg_constants = SabermetricsCalculator.get_league_constants(session, season, level="KBO2")

    mismatches = []
    for player in players:
        pid = player.player_id

        impossible_issue = check_futures_pitching_impossible(player)
        if impossible_issue:
            mismatches.append({"player_id": pid, "issue": f"Impossible pitching stats: {impossible_issue}"})
            continue

        rate_diffs = check_futures_pitching_rates(player)
        mismatches.extend({"player_id": pid, "issue": diff} for diff in rate_diffs)

        if lg_constants and player.fip is not None:
            fip = player.fip
            metrics = SabermetricsCalculator.calculate_pitching_metrics(player, lg_constants)
            expected_fip = metrics["fip_adj"]
            if abs(fip - expected_fip) > FUTURES_FIP_TOLERANCE:
                mismatches.append(
                    {
                        "player_id": pid,
                        "issue": f"FIP mismatch: recorded={fip}, calculated={expected_fip}",
                    }
                )

    return build_quality_result(
        season=season,
        league="FUTURES",
        checked_players=len(players),
        mismatches=mismatches,
    )
