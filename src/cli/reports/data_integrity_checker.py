"""Data integrity checker for post-crawl validation.

Run after the main daily update pipeline to verify that the collected data
meets quality standards. Checks for:
- Game rows exist for the target date
- All games have terminal status (COMPLETED, DRAW, CANCELLED, POSTPONED)
- Batting and pitching stats exist for completed games
- No unresolved player_id gaps in critical tables
- Every game of the season has a valid season_id, and each date's played
  games carry a plausible season type (exhibition / regular / postseason)

Exits with code 0 on success, code 1 on failure (to fail CI pipeline).

"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy.exc import SQLAlchemyError

from src.aggregators.sabermetrics_calculator import SabermetricsCalculator

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from sqlalchemy.orm import InstrumentedAttribute

from sqlalchemy import func

from src.constants import DATE_STR_LEN, KST
from src.db.engine import SessionLocal
from src.models.game import Game
from src.utils.date_helpers import parse_date_str
from src.utils.game_status import (
    GAME_STATUS_CANCELLED,
    GAME_STATUS_POSTPONED,
    GAME_STATUS_UNRESOLVED,
    is_terminal_status,
)
from src.utils.team_codes import normalize_kbo_game_id
from src.validators.season_team_code import audit_season_team_codes

FUTURES_BATTING_TOLERANCE = 0.005
FUTURES_PITCHING_TOLERANCE = 0.01
FUTURES_FIP_TOLERANCE = 0.02

#: Environment switch deciding whether a date with zero game rows is a failure.
#:
#: The KBO calendar has no games on a large share of days -- weekly rest days,
#: the All-Star break, holiday suspensions and the whole Nov-Feb off-season.
#: Measured against 1982-2026 game data, 34-84% of in-season (Mar-Nov) dates carry
#: no game at all, so treating "no rows" as a hard failure produces a permanent
#: false alarm and trains operators to ignore this check. The default therefore
#: mirrors the sibling checks (``check_all_terminal_status``,
#: ``check_child_stats_exist``), which all pass vacuously when there is nothing to
#: inspect. Operators holding an authoritative schedule can restore strict
#: behaviour with ``INTEGRITY_EXPECT_GAMES=1`` or ``--expect-games``.
EXPECT_GAMES_ENV = "INTEGRITY_EXPECT_GAMES"

_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})


def games_are_expected() -> bool:
    """Return whether a date with no game rows should be treated as a failure."""
    return os.getenv(EXPECT_GAMES_ENV, "0").strip().lower() in _TRUTHY_ENV_VALUES


if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement

    from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching

logger = logging.getLogger(__name__)

PLAYER_ID_TABLES = [
    ("game_batting_stats", "player_id"),
    ("game_pitching_stats", "player_id"),
    ("game_lineups", "player_id"),
]


def _is_oracle_session(session: Session) -> bool:
    """Return whether a session is bound to an Oracle engine."""
    bind = getattr(session, "bind", None)
    dialect = getattr(bind, "dialect", None)
    return getattr(dialect, "name", None) == "oracle"


def _primary_game_predicate(
    session: Session,
    column: ColumnElement[bool] | InstrumentedAttribute[bool],
) -> ColumnElement[bool]:
    """Build a cross-dialect predicate for the Oracle NUMBER-backed flag."""
    if _is_oracle_session(session):
        return column == 1
    return column.is_(True)


def _target_date_predicate(
    session: Session,
    column: ColumnElement[object] | InstrumentedAttribute[Any],
    target: date,
) -> ColumnElement[bool]:
    """Build a cross-dialect date comparison for timestamp columns."""
    if _is_oracle_session(session):
        return func.trunc(column) == target
    return func.date(column) == target


@dataclass
class CheckResult:
    """CheckResult class."""

    name: str
    passed: bool
    message: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class IntegrityReport:
    """IntegrityReport class."""

    target_date: str
    timestamp_kst: str
    total_checks: int
    passed_checks: int
    failed_checks: int
    results: list[CheckResult]
    overall_passed: bool


def _parse_target_date(date_str: str) -> date:
    """Parse YYYYMMDD string to date.

    Args:
        date_str: Date Str.

    """
    try:
        return parse_date_str(date_str)
    except ValueError:
        msg = f"Invalid date format: {date_str}. Expected YYYYMMDD."
        raise ValueError(msg) from None


def check_games_exist(session: Session, target: date) -> CheckResult:
    """Verify that game rows exist for the target date.

    Days without games are legitimate, so an empty result only fails when the
    operator declares games were expected (see ``EXPECT_GAMES_ENV``). Otherwise the
    check passes vacuously like its siblings, while still recording the observation.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    count = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).count()
    )
    # Read once and reuse. The environment is process-wide state, and a second
    # read could disagree with the verdict this function already returned.
    enforced = games_are_expected()
    if count == 0:
        if not enforced:
            return CheckResult(
                name="games_exist",
                passed=True,
                message=(
                    f"No game rows for {target.isoformat()}; treated as a scheduled rest day "
                    f"(set {EXPECT_GAMES_ENV}=1 to require games)"
                ),
                details={"count": 0, "enforced": False, "games_expected": False},
            )
        return CheckResult(
            name="games_exist",
            passed=False,
            message=f"No game rows found for {target.isoformat()}",
            details={"count": 0, "enforced": True, "games_expected": False},
        )
    # ``enforced`` is this run's decision about an *empty* date; ``games_expected``
    # reports what the query found. They are not the same question, which is why
    # the keys are not mirrors of each other.
    return CheckResult(
        name="games_exist",
        passed=True,
        message=f"Found {count} game(s) for {target.isoformat()}",
        details={"count": count, "enforced": enforced, "games_expected": True},
    )


def check_all_terminal_status(session: Session, target: date) -> CheckResult:
    """Verify all games for target date have terminal status.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    games = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).all()
    )
    if not games:
        return CheckResult(
            name="all_terminal_status",
            passed=True,
            message="No games to check (vacuously true)",
            details={"non_terminal": []},
        )

    non_terminal = []
    for game in games:
        status = game.game_status
        if not is_terminal_status(status) and status != GAME_STATUS_UNRESOLVED:
            non_terminal.append(
                {
                    "game_id": game.game_id,
                    "status": status,
                    "home_team": game.home_team,
                    "away_team": game.away_team,
                },
            )

    if non_terminal:
        return CheckResult(
            name="all_terminal_status",
            passed=False,
            message=f"{len(non_terminal)} game(s) have non-terminal status",
            details={"non_terminal": non_terminal},
        )

    return CheckResult(
        name="all_terminal_status",
        passed=True,
        message=f"All {len(games)} game(s) have terminal status",
        details={"total": len(games)},
    )


def check_child_stats_exist(session: Session, target: date) -> CheckResult:
    """Verify that completed games have batting and pitching stats.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game, GameBattingStat, GamePitchingStat

    completed_games = (
        session.query(Game)
        .filter(
            Game.game_date == target,
            _primary_game_predicate(session, Game.is_primary),
            Game.game_status.in_(["COMPLETED", "DRAW"]),
        )
        .all()
    )

    if not completed_games:
        return CheckResult(
            name="child_stats_exist",
            passed=True,
            message="No completed games to check for child stats",
            details={"completed_games": 0},
        )

    game_ids = [g.game_id for g in completed_games]
    batting_count = (
        session.query(func.count(func.distinct(GameBattingStat.game_id)))
        .filter(GameBattingStat.game_id.in_(game_ids))
        .scalar()
        or 0
    )
    pitching_count = (
        session.query(func.count(func.distinct(GamePitchingStat.game_id)))
        .filter(GamePitchingStat.game_id.in_(game_ids))
        .scalar()
        or 0
    )

    missing_batting = len(game_ids) - batting_count
    missing_pitching = len(game_ids) - pitching_count

    passed = missing_batting == 0 and missing_pitching == 0
    details = {
        "completed_games": len(game_ids),
        "games_with_batting": batting_count,
        "games_with_pitching": pitching_count,
        "missing_batting": missing_batting,
        "missing_pitching": missing_pitching,
    }

    if passed:
        return CheckResult(
            name="child_stats_exist",
            passed=True,
            message=f"All {len(game_ids)} completed games have batting and pitching stats",
            details=details,
        )

    return CheckResult(
        name="child_stats_exist",
        passed=False,
        message=f"Missing stats: {missing_batting} batting, {missing_pitching} pitching",
        details=details,
    )


def check_no_null_player_ids(session: Session, target: date) -> CheckResult:
    """Check for NULL player_ids in critical tables for target date games.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    games = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).all()
    )
    if not games:
        return CheckResult(
            name="no_null_player_ids",
            passed=True,
            message="No games to check",
            details={"null_counts": {}},
        )

    game_ids = [g.game_id for g in games]
    null_counts: dict[str, int] = {}

    from src.models.game import GameBattingStat, GameLineup, GamePitchingStat

    table_map = {
        "game_batting_stats": GameBattingStat,
        "game_pitching_stats": GamePitchingStat,
        "game_lineups": GameLineup,
    }

    for table_name, model_class in table_map.items():
        null_count = (
            session.query(func.count())
            .filter(
                model_class.game_id.in_(game_ids),  # type: ignore[attr-defined]
                model_class.player_id.is_(None),  # type: ignore[attr-defined]
            )
            .scalar()
            or 0
        )
        if null_count > 0:
            null_counts[table_name] = null_count

    if null_counts:
        total_nulls = sum(null_counts.values())
        return CheckResult(
            name="no_null_player_ids",
            passed=False,
            message=f"Found {total_nulls} NULL player_id rows across tables",
            details={"null_counts": null_counts},
        )

    return CheckResult(
        name="no_null_player_ids",
        passed=True,
        message="No NULL player_id rows found in critical tables",
        details={"null_counts": {}},
    )


def check_game_status_populated(session: Session, target: date) -> CheckResult:
    """Verify all game rows have a non-NULL game_status.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    total = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).count()
    )
    null_status = (
        session.query(Game)
        .filter(
            Game.game_date == target,
            _primary_game_predicate(session, Game.is_primary),
            Game.game_status.is_(None),
        )
        .count()
    )

    if null_status > 0:
        return CheckResult(
            name="game_status_populated",
            passed=False,
            message=f"{null_status} of {total} games have NULL game_status",
            details={"null_status": null_status, "total": total},
        )

    return CheckResult(
        name="game_status_populated",
        passed=True,
        message=f"All {total} games have game_status populated",
        details={"total": total},
    )


def check_scores_populated(session: Session, target: date) -> CheckResult:
    """Verify completed games have scores populated.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    completed = (
        session.query(Game)
        .filter(
            Game.game_date == target,
            _primary_game_predicate(session, Game.is_primary),
            Game.game_status.in_(["COMPLETED", "DRAW"]),
        )
        .all()
    )

    missing_scores = [
        {
            "game_id": game.game_id,
            "home_score": game.home_score,
            "away_score": game.away_score,
        }
        for game in completed
        if game.home_score is None or game.away_score is None
    ]

    if missing_scores:
        return CheckResult(
            name="scores_populated",
            passed=False,
            message=f"{len(missing_scores)} completed games missing scores",
            details={"missing_scores": missing_scores},
        )

    return CheckResult(
        name="scores_populated",
        passed=True,
        message=f"All {len(completed)} completed games have scores",
        details={"completed_games": len(completed)},
    )


def _winner_matches(game: Game, *, expected_team: str, expected_franchise_id: int | None) -> bool:
    """Return whether the recorded winner is the side the score says won.

    The franchise id is the comparison, not the team code. A code is a label
    that changed hands mid-record -- ``SSG`` inherited the ``SK`` slot and
    ``SS`` is a different club created in 2025 -- so any mapping that folds
    those together reports Samsung Lions' games as SSG Landers'. ``game`` rows
    already carry ``home_franchise_id`` / ``away_franchise_id`` /
    ``winning_franchise_id`` for exactly this reason.

    The string comparison is the fallback for rows that were never identified,
    and only for those. Running both unconditionally would let a stale string
    override an id that already said otherwise.

    Args:
        game: The game row being judged.
        expected_team: The team code of the side the score says won.
        expected_franchise_id: That side's franchise id, when it is known.

    Returns:
        True when the recorded winner is the expected side.

    """
    winning_franchise_id = game.winning_franchise_id
    if expected_franchise_id is not None and winning_franchise_id is not None:
        return int(winning_franchise_id) == int(expected_franchise_id)
    # `winning_team` is an untyped `Column`, so the comparison is inferred as a
    # SQL expression; `game` is a loaded row here, so the Python comparison runs.
    return bool(game.winning_team) and bool(game.winning_team == expected_team)


def check_winning_team_consistency(session: Session, target: date) -> CheckResult:
    """Verify winning_team matches home_score vs away_score.

    ``home_team`` and ``winning_team`` are written by different paths and can
    carry different registry eras -- a game whose home side arrived as the
    legacy ``HT`` and whose winner was stored under the canonical ``KIA`` is
    correct data, and comparing the strings called it a defect. The comparison
    is on the franchise id, which holds for both.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    games = (
        session.query(Game)
        .filter(
            Game.game_date == target,
            _primary_game_predicate(session, Game.is_primary),
            Game.game_status.in_(["COMPLETED", "DRAW"]),
        )
        .all()
    )

    mismatches = []
    for game in games:
        if game.home_score is None or game.away_score is None:
            continue
        # The team-code and franchise-id columns are untyped `Column`
        # attributes, so reading them yields SQL expressions to a type
        # checker. These rows are loaded instances, where the attributes hold
        # plain values, so the casts record what is already true at runtime.
        if game.home_score > game.away_score:
            expected = cast("str", game.home_team)
            expected_franchise_id = cast("int | None", game.home_franchise_id)
        elif game.away_score > game.home_score:
            expected = cast("str", game.away_team)
            expected_franchise_id = cast("int | None", game.away_franchise_id)
        else:
            continue

        if not game.winning_team:
            continue
        if _winner_matches(game, expected_team=expected, expected_franchise_id=expected_franchise_id):
            continue

        mismatches.append(
            {
                "game_id": game.game_id,
                "winning_team": game.winning_team,
                "expected": expected,
                "home_score": game.home_score,
                "away_score": game.away_score,
            },
        )

    if mismatches:
        return CheckResult(
            name="winning_team_consistency",
            passed=False,
            message=f"{len(mismatches)} games have inconsistent winning_team",
            details={"mismatches": mismatches},
        )

    return CheckResult(
        name="winning_team_consistency",
        passed=True,
        message=f"All {len(games)} completed games have consistent winning_team",
        details={"total": len(games)},
    )


def check_duplicate_games(session: Session, target: date) -> CheckResult:
    """Detect duplicate canonical game slots without flagging doubleheaders.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game

    games = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).all()
    )
    games_by_slot: dict[str, list[str]] = {}
    for game in games:
        canonical_slot = normalize_kbo_game_id(str(game.game_id))
        games_by_slot.setdefault(canonical_slot, []).append(str(game.game_id))
    duplicate_slots = {slot: game_ids for slot, game_ids in games_by_slot.items() if len(game_ids) > 1}

    if duplicate_slots:
        details = [
            {
                "canonical_slot": slot,
                "game_ids": game_ids,
                "count": len(game_ids),
            }
            for slot, game_ids in sorted(duplicate_slots.items())
        ]
        return CheckResult(
            name="duplicate_games",
            passed=False,
            message=f"{len(duplicate_slots)} duplicate canonical game slot(s) found",
            details={"duplicates": details},
        )

    return CheckResult(
        name="duplicate_games",
        passed=True,
        message="No duplicate games found",
        details={"total": 0},
    )


def _check_futures_batting_row(session: Session, bat: PlayerSeasonBatting) -> list[str]:
    pid = bat.player_id
    pa = bat.plate_appearances or 0
    ab = bat.at_bats or 0
    hits = bat.hits or 0
    doubles = bat.doubles or 0
    triples = bat.triples or 0
    hr = bat.home_runs or 0
    so = bat.strikeouts or 0
    walks = bat.walks or 0
    hbp = bat.hbp or 0
    sf = bat.sacrifice_flies or 0
    avg = bat.avg
    obp = bat.obp
    slg = bat.slg

    errors = []
    if ab > pa or hits > ab or doubles + triples + hr > hits or so > pa or walks > pa:
        msg = (
            f"Player {pid} Batting: Impossible stats (PA={pa}, AB={ab}, H={hits}, "
            f"2B+3B+HR={doubles + triples + hr}, SO={so}, BB={walks})"
        )
        errors.append(msg)

    if ab > 0 and avg is not None:
        expected_avg = round(hits / ab, 3)
        if abs(avg - expected_avg) > FUTURES_BATTING_TOLERANCE:
            errors.append(f"Player {pid} Batting: AVG mismatch: recorded={avg}, expected={expected_avg}")

    obp_denom = ab + walks + hbp + sf
    if obp_denom > 0 and obp is not None:
        expected_obp = round((hits + walks + hbp) / obp_denom, 3)
        if abs(obp - expected_obp) > FUTURES_BATTING_TOLERANCE:
            errors.append(f"Player {pid} Batting: OBP mismatch: recorded={obp}, expected={expected_obp}")

    if ab > 0 and slg is not None:
        singles = hits - doubles - triples - hr
        tb = singles + 2 * doubles + 3 * triples + 4 * hr
        expected_slg = round(tb / ab, 3)
        if abs(slg - expected_slg) > FUTURES_BATTING_TOLERANCE:
            errors.append(f"Player {pid} Batting: SLG mismatch: recorded={slg}, expected={expected_slg}")

    if bat.extra_stats and "woba" in bat.extra_stats:
        with contextlib.suppress(SQLAlchemyError, ValueError):
            lg_constants = SabermetricsCalculator.get_league_constants(session, bat.season, level="KBO2")
            metrics = SabermetricsCalculator.calculate_batting_metrics(bat, lg_constants)
            expected_woba = metrics["woba"]
            woba = bat.extra_stats["woba"]
            if abs(woba - expected_woba) > FUTURES_BATTING_TOLERANCE:
                errors.append(f"Player {pid} Batting: wOBA mismatch: recorded={woba}, expected={expected_woba}")

    return errors


def _check_futures_pitching_row(session: Session, pit: PlayerSeasonPitching) -> list[str]:
    pid = pit.player_id
    games = pit.games or 0
    wins = pit.wins or 0
    losses = pit.losses or 0
    saves = pit.saves or 0
    holds = pit.holds or 0
    outs = pit.innings_outs or 0
    er = pit.earned_runs or 0
    r_allowed = pit.runs_allowed or 0
    hits_allowed = pit.hits_allowed or 0
    walks_allowed = pit.walks_allowed or 0
    so = pit.strikeouts or 0
    era = pit.era
    whip = pit.whip

    errors = []
    if er > r_allowed or wins + losses + saves + holds > games or outs < 0 or walks_allowed < 0 or so < 0:
        msg = (
            f"Player {pid} Pitching: Impossible stats (ER={er}, R={r_allowed}, "
            f"W+L+S+H={wins + losses + saves + holds}, IP_outs={outs}, BB={walks_allowed}, SO={so})"
        )
        errors.append(msg)

    if outs > 0 and era is not None:
        expected_era = round((er * 27) / outs, 2)
        if abs(era - expected_era) > FUTURES_PITCHING_TOLERANCE:
            errors.append(f"Player {pid} Pitching: ERA mismatch: recorded={era}, expected={expected_era}")

    if outs > 0 and whip is not None:
        expected_whip = round(((walks_allowed + hits_allowed) * 3) / outs, 2)
        if abs(whip - expected_whip) > FUTURES_PITCHING_TOLERANCE:
            errors.append(f"Player {pid} Pitching: WHIP mismatch: recorded={whip}, expected={expected_whip}")

    if pit.fip is not None:
        with contextlib.suppress(SQLAlchemyError, ValueError):
            lg_constants = SabermetricsCalculator.get_league_constants(session, pit.season, level="KBO2")
            metrics = SabermetricsCalculator.calculate_pitching_metrics(pit, lg_constants)
            expected_fip = metrics["fip_adj"]
            if abs(pit.fip - expected_fip) > FUTURES_FIP_TOLERANCE:
                errors.append(f"Player {pid} Pitching: FIP mismatch: recorded={pit.fip}, expected={expected_fip}")

    return errors


def check_futures_daily_integrity(session: Session, target: date) -> CheckResult:
    """Check that Futures batting/pitching stats updated on target date are consistent.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.player import PlayerSeasonBatting, PlayerSeasonPitching

    batting_records = (
        session.query(PlayerSeasonBatting)
        .filter(
            PlayerSeasonBatting.league == "FUTURES",
            _target_date_predicate(session, PlayerSeasonBatting.updated_at, target),
        )
        .all()
    )

    pitching_records = (
        session.query(PlayerSeasonPitching)
        .filter(
            PlayerSeasonPitching.league == "FUTURES",
            _target_date_predicate(session, PlayerSeasonPitching.updated_at, target),
        )
        .all()
    )

    if not batting_records and not pitching_records:
        return CheckResult(
            name="futures_daily_integrity",
            passed=True,
            message=f"No Futures records updated on {target.isoformat()}",
            details={"checked_batting": 0, "checked_pitching": 0},
        )

    errors = []

    for bat in batting_records:
        errors.extend(_check_futures_batting_row(session, bat))

    for pit in pitching_records:
        errors.extend(_check_futures_pitching_row(session, pit))

    if errors:
        return CheckResult(
            name="futures_daily_integrity",
            passed=False,
            message=f"Found {len(errors)} Futures integrity issues",
            details={
                "checked_batting": len(batting_records),
                "checked_pitching": len(pitching_records),
                "errors": errors[:5],
            },
        )

    return CheckResult(
        name="futures_daily_integrity",
        passed=True,
        message=f"Verified {len(batting_records)} batting and {len(pitching_records)} pitching Futures records",
        details={
            "checked_batting": len(batting_records),
            "checked_pitching": len(pitching_records),
        },
    )


def check_pa_formula_integrity(session: Session, target: date) -> CheckResult:
    """Verify PA = AB + BB + HBP + SH + SF formula for game_batting_stats on target date."""
    from src.models.game import Game, GameBattingStat

    games = (
        session.query(Game).filter(Game.game_date == target, _primary_game_predicate(session, Game.is_primary)).all()
    )
    if not games:
        return CheckResult(
            name="pa_formula_integrity",
            passed=True,
            message="No games to check (vacuously true)",
            details={"violations": 0},
        )

    game_ids = [g.game_id for g in games]
    rows = (
        session.query(GameBattingStat)
        .filter(
            GameBattingStat.game_id.in_(game_ids),
            GameBattingStat.plate_appearances.isnot(None),
            GameBattingStat.plate_appearances
            != (
                func.coalesce(GameBattingStat.at_bats, 0)
                + func.coalesce(GameBattingStat.walks, 0)
                + func.coalesce(GameBattingStat.hbp, 0)
                + func.coalesce(GameBattingStat.sacrifice_hits, 0)
                + func.coalesce(GameBattingStat.sacrifice_flies, 0)
            ),
        )
        .all()
    )

    if rows:
        invalid_game_ids = sorted({r.game_id for r in rows if r.game_id})
        return CheckResult(
            name="pa_formula_integrity",
            passed=False,
            message=f"Found {len(rows)} PA formula violation(s) across {len(invalid_game_ids)} game(s)",
            details={"violations": len(rows), "violating_game_ids": invalid_game_ids},
        )

    return CheckResult(
        name="pa_formula_integrity",
        passed=True,
        message="All game_batting_stats rows satisfy PA formula",
        details={"violations": 0},
    )


#: Most game ids listed in a failed season check's details.
SEASON_CHECK_SAMPLE_LIMIT = 20

_NOT_PLAYED_STATUSES = (GAME_STATUS_CANCELLED, GAME_STATUS_POSTPONED)


def check_game_season_id(session: Session, target: date) -> CheckResult:
    """Verify every game of the target's season points at a valid ``kbo_seasons`` row.

    A game with no ``season_id`` (or one pointing at a missing row, or at another
    year's row) has no season context, and the API refuses any date range that
    contains it with HTTP 409 ("manual baseball data required"). The check spans
    the whole season, not only the target date, because one such row breaks
    every range query across it.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game
    from src.models.season import KboSeason

    year_start, year_end = date(target.year, 1, 1), date(target.year, 12, 31)
    rows = (
        session.query(Game.game_id, Game.season_id, KboSeason.season_id, KboSeason.season_year)
        .outerjoin(KboSeason, Game.season_id == KboSeason.season_id)
        .filter(
            Game.game_date >= year_start,
            Game.game_date <= year_end,
            _primary_game_predicate(session, Game.is_primary),
        )
        .all()
    )
    null_ids = sorted(str(game_id) for game_id, season_id, _, _ in rows if season_id is None)
    dangling_ids = sorted(
        str(game_id) for game_id, season_id, found_id, _ in rows if season_id is not None and found_id is None
    )
    wrong_year_ids = sorted(
        str(game_id)
        for game_id, _, found_id, season_year in rows
        if found_id is not None and season_year is not None and int(season_year) != target.year
    )
    bad = len(null_ids) + len(dangling_ids) + len(wrong_year_ids)
    details: dict[str, Any] = {
        "season_year": target.year,
        "total": len(rows),
        "null_season_id": len(null_ids),
        "dangling_season_id": len(dangling_ids),
        "wrong_year_season_id": len(wrong_year_ids),
    }
    if bad:
        details["sample_null"] = null_ids[:SEASON_CHECK_SAMPLE_LIMIT]
        details["sample_dangling"] = dangling_ids[:SEASON_CHECK_SAMPLE_LIMIT]
        details["sample_wrong_year"] = wrong_year_ids[:SEASON_CHECK_SAMPLE_LIMIT]
        details["remediation"] = f"python3 -m src.cli.repair_season_classification --year {target.year}"
        return CheckResult(
            name="game_season_id",
            passed=False,
            message=(
                f"{bad} of {len(rows)} {target.year} games lack a valid season_id "
                f"(null={len(null_ids)}, dangling={len(dangling_ids)}, wrong_year={len(wrong_year_ids)})"
            ),
            details=details,
        )
    return CheckResult(
        name="game_season_id",
        passed=True,
        message=f"All {len(rows)} {target.year} games have a valid season_id",
        details=details,
    )


def _season_classification_violations(target: date, codes: Sequence[tuple[str, int | None]]) -> dict[str, list[str]]:
    """Return season-type violations for the played games of one date.

    The rules only use facts that survive rain-outs: an exhibition window, the
    regular-season span, the first postseason day, and "one postseason game per
    day". A postseason game pushed past its scheduled window is not flagged.
    """
    from src.utils.season_classification import (
        EXHIBITION,
        REGULAR_SEASON_SPANS,
        SEASON_DATE_RULES,
        SEASON_TYPE_TO_LEAGUE_CODE,
        calendar_season_type,
    )

    exhibition_code = SEASON_TYPE_TO_LEAGUE_CODE[EXHIBITION]
    regular_code = SEASON_TYPE_TO_LEAGUE_CODE["regular"]
    postseason_codes = {2, 3, 4, 5}
    violations: dict[str, list[str]] = {}

    postseason_games = [gid for gid, code in codes if code in postseason_codes]
    if len(postseason_games) > 1:
        violations["postseason_overflow"] = postseason_games

    if target.year in SEASON_DATE_RULES:
        in_exhibition = calendar_season_type(target) == EXHIBITION
        mismatched = [gid for gid, code in codes if code is not None and (code == exhibition_code) != in_exhibition]
        if mismatched:
            violations["exhibition_mismatch"] = mismatched
        postseason_starts = [
            date.fromisoformat(start)
            for start, _, name in SEASON_DATE_RULES[target.year]
            if name in {"와일드카드", "준플레이오프", "플레이오프", "한국시리즈"}
        ]
        if postseason_starts and target < min(postseason_starts) and postseason_games:
            violations["postseason_before_start"] = postseason_games

    span = REGULAR_SEASON_SPANS.get(target.year)
    if span is not None:
        start, end = (date.fromisoformat(value) for value in span)
        if not start <= target <= end:
            outside = [gid for gid, code in codes if code == regular_code]
            if outside:
                violations["regular_outside_span"] = outside
    return violations


def check_season_classification(session: Session, target: date) -> CheckResult:
    """Verify the played games of the target date carry a plausible season type.

    Catches the failure modes of issue #40: exhibition games stored as regular
    (teams over 144 games), regular-season games stored as a postseason stage
    (five "한국시리즈 1차전" a day), and postseason games before the postseason.

    Args:
        session: Session.
        target: Target.

    """
    from src.models.game import Game
    from src.models.season import KboSeason

    rows = (
        session.query(Game.game_id, KboSeason.league_type_code)
        .outerjoin(KboSeason, Game.season_id == KboSeason.season_id)
        .filter(
            Game.game_date == target,
            _primary_game_predicate(session, Game.is_primary),
            ~func.coalesce(Game.game_status, "").in_(_NOT_PLAYED_STATUSES),
        )
        .all()
    )
    codes = [(str(game_id), None if code is None else int(code)) for game_id, code in rows]
    violations = _season_classification_violations(target, codes)
    if violations:
        total = len({gid for ids in violations.values() for gid in ids})
        return CheckResult(
            name="season_classification",
            passed=False,
            message=f"{total} game(s) on {target} have an implausible season type: {', '.join(sorted(violations))}",
            details={
                "violations": violations,
                "remediation": f"python3 -m src.cli.repair_season_classification --year {target.year}",
            },
        )
    return CheckResult(
        name="season_classification",
        passed=True,
        message=f"All {len(codes)} played games on {target} have a plausible season type",
        details={"total": len(codes)},
    )


def check_boxscore_totals_consistency(session: Session, target: date) -> CheckResult:
    """Verify that player stat totals match team and scoreboard totals for each game."""
    from src.validators.boxscore_verifier import verify_game_db_boxscore_integrity

    games = session.query(Game).filter(Game.game_date == target).all()
    if not games:
        return CheckResult(
            name="boxscore_totals_consistency",
            passed=True,
            message=f"No games found for date {target}",
            details={"games_checked": 0},
        )

    discrepancies: dict[str, list[str]] = {}
    for game in games:
        if game.game_status in (GAME_STATUS_CANCELLED, GAME_STATUS_POSTPONED, GAME_STATUS_UNRESOLVED):
            continue
        is_valid, errors = verify_game_db_boxscore_integrity(session, game.game_id)
        if not is_valid:
            discrepancies[game.game_id] = errors

    if discrepancies:
        total_failed = len(discrepancies)
        return CheckResult(
            name="boxscore_totals_consistency",
            passed=False,
            message=f"{total_failed} game(s) on {target} have boxscore sum mismatches with team/scoreboard totals",
            details={"discrepancies": discrepancies},
        )

    return CheckResult(
        name="boxscore_totals_consistency",
        passed=True,
        message=f"All {len(games)} game(s) on {target} have consistent player and team boxscore totals",
        details={"games_checked": len(games)},
    )


CHECKS = [
    check_games_exist,
    check_game_status_populated,
    check_all_terminal_status,
    check_scores_populated,
    check_child_stats_exist,
    check_no_null_player_ids,
    check_winning_team_consistency,
    check_duplicate_games,
    check_futures_daily_integrity,
    check_pa_formula_integrity,
    check_game_season_id,
    check_season_classification,
    check_boxscore_totals_consistency,
]


def check_season_stat_team_code(session: Session) -> CheckResult:
    """Verify season team codes or an accepted source-limited explanation."""
    audit = audit_season_team_codes(session)
    total_null = audit.total_missing
    total_unresolved = audit.total_unresolved
    passed = total_unresolved == 0
    if passed and audit.total_source_limited:
        message = f"All season stats have team_code or accepted source-limited rows ({audit.total_source_limited})"
    elif passed:
        message = "All season stats have team_code"
    else:
        message = f"{total_unresolved} season stats have unresolved team_code gaps"
    return CheckResult(
        name="season_stat_team_code",
        passed=passed,
        message=message,
        details={
            "batting_null": audit.batting_missing,
            "pitching_null": audit.pitching_missing,
            "batting_source_limited": audit.batting_source_limited,
            "pitching_source_limited": audit.pitching_source_limited,
            "source_limited": audit.total_source_limited,
            "unresolved": total_unresolved,
            "total_null": total_null,
        },
    )


def run_integrity_checks(target_date: str) -> IntegrityReport:
    """Run all integrity checks for the given target date.

    Args:
        target_date: Target date for the operation.

    """
    target = _parse_target_date(target_date)

    results: list[CheckResult] = []

    with SessionLocal() as session:
        for check_fn in CHECKS:
            try:
                result = check_fn(session, target)
                results.append(result)
                status_icon = "✅" if result.passed else "❌"
                logger.info(
                    "%s [%s] %s",
                    status_icon,
                    result.name,
                    result.message,
                )
            except Exception as e:  # intentional: check runner must catch any exception to report failures gracefully
                logger.exception("[ERROR] Check %s failed with exception", check_fn.__name__)
                results.append(
                    CheckResult(
                        name=check_fn.__name__,
                        passed=False,
                        message=f"Exception: {e}",
                    ),
                )

    passed_count = sum(1 for r in results if r.passed)
    failed_count = sum(1 for r in results if not r.passed)

    try:
        season_result = check_season_stat_team_code(session)
        results.append(season_result)
        status_icon = "✅" if season_result.passed else "❌"
        logger.info(
            "%s [%s] %s",
            status_icon,
            season_result.name,
            season_result.message,
        )
    except Exception as e:  # intentional: check runner must catch any exception to report failures gracefully
        logger.exception("[ERROR] Check %s failed with exception", "season_stat_team_code")
        results.append(
            CheckResult(
                name="season_stat_team_code",
                passed=False,
                message=f"Exception: {e}",
            ),
        )

    passed_count = sum(1 for r in results if r.passed)
    failed_count = sum(1 for r in results if not r.passed)

    return IntegrityReport(
        target_date=target_date,
        timestamp_kst=datetime.now(KST).isoformat(),
        total_checks=len(results),
        passed_checks=passed_count,
        failed_checks=failed_count,
        results=results,
        overall_passed=failed_count == 0,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    """Build arg parser.

    Returns:
        The result of the operation.

    """
    parser = argparse.ArgumentParser(
        description="Post-crawl data integrity checker",
    )
    parser.add_argument(
        "--date",
        type=str,
        required=True,
        help="Target date in YYYYMMDD format",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output report as JSON",
    )
    parser.add_argument(
        "--expect-games",
        action="store_true",
        help=(
            f"Fail when the date has no game rows, even on a rest day. Overrides {EXPECT_GAMES_ENV}=0 "
            "for this invocation only."
        ),
    )
    parser.add_argument(
        "--allow-no-games",
        action="store_true",
        help=(
            "Treat a date with no game rows as a scheduled rest day even when "
            f"{EXPECT_GAMES_ENV}=1. Overrides the environment for this invocation only."
        ),
    )
    return parser


@contextlib.contextmanager
def _games_expectation_override(*, expect_games: bool | None) -> Iterator[None]:
    """Apply a CLI expectation override for the duration of a run.

    ``None`` means the caller expressed no opinion, and the environment is left
    exactly as it was found. That third state is the point: folding it into
    ``False`` would overwrite an operator who set ``INTEGRITY_EXPECT_GAMES=1``
    with a run that never asked for the strict gate, which is how the documented
    escalation path quietly stopped working from the command line.

    Args:
        expect_games: Whether the run should require game rows, or ``None`` to
            defer to the environment unchanged.

    Yields:
        None.

    """
    if expect_games is None:
        yield
        return
    previous = os.environ.get(EXPECT_GAMES_ENV)
    os.environ[EXPECT_GAMES_ENV] = "1" if expect_games else "0"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(EXPECT_GAMES_ENV, None)
        else:
            os.environ[EXPECT_GAMES_ENV] = previous


def _expectation_from_args(args: argparse.Namespace) -> bool | None:
    """Resolve the ``--expect-games`` / ``--allow-no-games`` pair to one decision.

    Returns ``None`` when neither flag was given so the environment decides, and
    rejects the contradictory pair instead of picking a winner by precedence: an
    operator who spelled both has made a mistake, and silently honouring one of
    them runs the check under a rule they did not ask for.

    Args:
        args: Parsed CLI arguments.

    Returns:
        ``True`` to require games, ``False`` to treat an empty date as a rest
        day, or ``None`` when neither flag was supplied.

    """
    if args.expect_games and args.allow_no_games:
        msg = "--expect-games and --allow-no-games ask for opposite behaviour; pass at most one"
        logger.error("%s", msg)
        raise SystemExit(2)
    if args.expect_games:
        return True
    if args.allow_no_games:
        return False
    return None


def main(argv: Sequence[str] | None = None) -> None:
    """Run the main entry point for this CLI command.

    Args:
        argv: Argv.

    """
    parser = build_arg_parser()

    args = parser.parse_args(argv)

    target_date = args.date
    if len(target_date) != DATE_STR_LEN or not target_date.isdigit():
        logger.error("Invalid date format: %s. Expected YYYYMMDD.", target_date)
        sys.exit(1)

    with _games_expectation_override(expect_games=_expectation_from_args(args)):
        report = run_integrity_checks(target_date)

    if args.json:
        output = {
            "target_date": report.target_date,
            "timestamp_kst": report.timestamp_kst,
            "total_checks": report.total_checks,
            "passed_checks": report.passed_checks,
            "failed_checks": report.failed_checks,
            "overall_passed": report.overall_passed,
            "results": [
                {
                    "name": r.name,
                    "passed": r.passed,
                    "message": r.message,
                    "details": r.details,
                }
                for r in report.results
            ],
        }
        sys.stdout.write(json.dumps(output, ensure_ascii=False, indent=2) + "\n")

    if not report.overall_passed:
        logger.error(
            "❌ INTEGRITY CHECK FAILED: %d of %d checks failed",
            report.failed_checks,
            report.total_checks,
        )
        for r in report.results:
            if not r.passed:
                logger.error("  ❌ %s: %s", r.name, r.message)
        sys.exit(1)

    logger.info(
        "✅ INTEGRITY CHECK PASSED: %d of %d checks passed",
        report.passed_checks,
        report.total_checks,
    )
    sys.exit(0)


if __name__ == "__main__":
    main()
