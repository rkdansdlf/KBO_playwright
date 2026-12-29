"""Freshness gate for operational KBO game data.

Owns the evaluation itself: which completed games are missing scores, lineups,
inning scores, events, WPA, trusted relay validation, starting pitchers, review
summaries, and which past games are still scheduled. Callers are services,
monitoring gates and the CLI; none of them needs the CLI to ask the question.
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING

from src.constants import KST
from src.models.game import (
    Game,
    GameEvent,
    GameIdAlias,
    GameInningScore,
    GameLineup,
    GameMetadata,
    GamePitchingStat,
    GameSummary,
    GameValidationMetrics,
)
from src.utils.date_helpers import RAISE_ON_UNPARSABLE, parse_date_str_lenient
from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES, GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED
from src.utils.relay_text import is_relay_noise_text
from src.utils.relay_validation import TRUSTED_VALIDATION_STATES

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlalchemy.orm import Query, Session

logger = logging.getLogger(__name__)

#: Review WPA is written by the daily review batch only for games whose relay is
#: trusted, and only on the day they are processed -- there is no historical
#: backfill. The gate is an operational freshness gate (12h analysis SLA), so
#: requiring it from seasons that predate the step would only create a permanent
#: red light. Absences older than this window are a documented known limitation.
REVIEW_WPA_WINDOW_DAYS = 30

#: Operational freshness window for ``GameMetadata.start_time`` (§15-8).
#: Legacy historical seasons often lack published start_time metadata; requiring
#: it across the entire multi-decade corpus creates a permanent red light on
#: full-history runs. Games within this window (or with an unreadable date) are
#: still strictly checked.
START_TIME_WINDOW_DAYS = 30

#: Chunk size for batched ``GameMetadata.game_id IN (...)`` prefetching.
METADATA_PREFETCH_BATCH_SIZE = 500

KBO_FRESHNESS_TEAM_CODES = {
    "DB",
    "HH",
    "HT",
    "KIA",
    "KH",
    "KT",
    "LG",
    "LT",
    "NC",
    "OB",
    "SK",
    "SS",
    "SSG",
    "WO",
    "EA",
    "WE",
}


def _freshness_base_query(session: Session) -> Query:
    return session.query(
        Game.game_id,
        Game.game_date,
        Game.away_score,
        Game.home_score,
        Game.away_pitcher,
        Game.home_pitcher,
    ).filter(
        Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)),
        Game.away_team.in_(KBO_FRESHNESS_TEAM_CODES),
        Game.home_team.in_(KBO_FRESHNESS_TEAM_CODES),
        ~session.query(GameIdAlias.alias_game_id).filter(GameIdAlias.alias_game_id == Game.game_id).exists(),
    )


def _apply_freshness_date_filter(
    query: Query,
    target_date: str | None,
    days: int | None,
    max_hours: int | None = None,
) -> Query:
    if target_date:
        # Strict on purpose: a `--date` filter that silently resolved a typo to
        # today would report on the wrong day and read as healthy. Only jobs
        # that must keep running pass a real fallback.
        return query.filter(Game.game_date == parse_date_str_lenient(target_date, fallback=RAISE_ON_UNPARSABLE))
    if max_hours:
        return query.filter(Game.game_date >= (datetime.now(KST) - timedelta(hours=max_hours)).date())
    if days:
        return query.filter(Game.game_date >= datetime.now(KST).date() - timedelta(days=days))
    return query


def _empty_issue_map() -> dict[str, list[str]]:
    return {
        "missing_start_time": [],
        "missing_scores": [],
        "missing_lineups": [],
        "missing_inning_scores": [],
        "missing_events": [],
        "missing_wpa": [],
        "untrusted_relay": [],
        "missing_starting_pitchers": [],
        "missing_pitching_stats": [],
        "missing_pitching_starters": [],
        "missing_review_wpa": [],
        "missing_review_moments": [],
        "review_moment_noise": [],
        "inning_score_mismatch": [],
        "past_scheduled_games": [],
    }


def _scheduled_base_query(session: Session) -> Query:
    return session.query(Game.game_id, Game.game_date).filter(
        Game.game_status.in_((GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED)),
        Game.away_team.in_(KBO_FRESHNESS_TEAM_CODES),
        Game.home_team.in_(KBO_FRESHNESS_TEAM_CODES),
        ~session.query(GameIdAlias.alias_game_id).filter(GameIdAlias.alias_game_id == Game.game_id).exists(),
    )


def _check_past_scheduled_games(
    session: Session,
    *,
    target_date: str | None,
    days: int | None,
    max_hours: int | None,
    issues: dict[str, list[str]],
) -> None:
    query = _apply_freshness_date_filter(_scheduled_base_query(session), target_date, days, max_hours)
    yesterday = datetime.now(KST).date() - timedelta(days=1)
    rows = query.filter(Game.game_date <= yesterday).order_by(Game.game_date, Game.game_id).all()
    issues["past_scheduled_games"].extend(row.game_id for row in rows)


def _outside_window(game: object, window_days: int) -> bool:
    """Return True when a game is strictly older than ``window_days`` in KST.

    An unknown date is *not* treated as old: skipping the check because the date
    could not be read would hide a real gap.
    """
    game_date = getattr(game, "game_date", None)
    if not isinstance(game_date, date):
        return False
    if isinstance(game_date, datetime):
        game_date = game_date.date()
    return game_date < datetime.now(KST).date() - timedelta(days=window_days)


def _outside_start_time_window(game: object) -> bool:
    """Return True when a game is older than the start-time freshness window."""
    return _outside_window(game, START_TIME_WINDOW_DAYS)


def _outside_review_window(game: object) -> bool:
    """Return True when a game is older than the review-WPA freshness window."""
    return _outside_window(game, REVIEW_WPA_WINDOW_DAYS)


def _prefetch_start_times(
    session: Session,
    games: Sequence[object],
    *,
    batch_size: int = METADATA_PREFETCH_BATCH_SIZE,
) -> dict[str, object | None]:
    """Batch-load ``GameMetadata.start_time`` for games inside the start-time window.

    Replaces per-game N+1 queries in ``collect_freshness_issues`` with chunked
    ``IN (...)`` lookups while skipping historical games outside the window.
    """
    eligible_ids = list(
        dict.fromkeys(
            str(game.game_id)  # type: ignore[attr-defined]
            for game in games
            if not _outside_start_time_window(game)
        )
    )
    if not eligible_ids:
        return {}

    start_times: dict[str, object | None] = {}
    step = max(batch_size, 1)
    for idx in range(0, len(eligible_ids), step):
        chunk = eligible_ids[idx : idx + step]
        rows = (
            session.query(GameMetadata.game_id, GameMetadata.start_time).filter(GameMetadata.game_id.in_(chunk)).all()
        )
        for row in rows:
            start_times[str(row.game_id)] = row.start_time
    return start_times


def _check_metadata_start_time(
    session: Session,
    game: object,
    issues: dict[str, list[str]],
    *,
    start_times: Mapping[str, object | None] | None = None,
) -> None:
    if _outside_start_time_window(game):
        return
    game_id = game.game_id  # type: ignore[attr-defined]
    if start_times is not None:
        if start_times.get(str(game_id)) is None:
            issues["missing_start_time"].append(game_id)
        return
    metadata = session.query(GameMetadata.start_time).filter(GameMetadata.game_id == game_id).one_or_none()
    if metadata is None or metadata.start_time is None:
        issues["missing_start_time"].append(game_id)


def _check_scores(game: object, issues: dict[str, list[str]]) -> None:
    if game.away_score is None or game.home_score is None:  # type: ignore[attr-defined]
        issues["missing_scores"].append(game.game_id)  # type: ignore[attr-defined]


def _check_lineups(session: Session, game: object, issues: dict[str, list[str]]) -> None:
    if session.query(GameLineup).filter(GameLineup.game_id == game.game_id).count() == 0:  # type: ignore[attr-defined]
        issues["missing_lineups"].append(game.game_id)  # type: ignore[attr-defined]


def _check_inning_scores(session: Session, game: object, issues: dict[str, list[str]]) -> None:
    inning_rows = (
        session.query(GameInningScore.team_side, GameInningScore.runs)
        .filter(GameInningScore.game_id == game.game_id)  # type: ignore[attr-defined]
        .all()
    )
    if not inning_rows:
        issues["missing_inning_scores"].append(game.game_id)  # type: ignore[attr-defined]
        return
    away_sum = sum((row.runs or 0) for row in inning_rows if row.team_side == "away")
    home_sum = sum((row.runs or 0) for row in inning_rows if row.team_side == "home")
    if (game.away_score is not None and away_sum != game.away_score) or (  # type: ignore[attr-defined]
        game.home_score is not None and home_sum != game.home_score  # type: ignore[attr-defined]
    ):
        issues["inning_score_mismatch"].append(game.game_id)  # type: ignore[attr-defined]


def _check_events_wpa(session: Session, game: object, issues: dict[str, list[str]]) -> None:
    event_count = session.query(GameEvent.id).filter(GameEvent.game_id == game.game_id).count()  # type: ignore[attr-defined]
    if not event_count:
        issues["missing_events"].append(game.game_id)  # type: ignore[attr-defined]
    elif (
        session.query(GameEvent.id).filter(GameEvent.game_id == game.game_id, GameEvent.wpa.isnot(None)).first() is None  # type: ignore[attr-defined]
    ):
        issues["missing_wpa"].append(game.game_id)  # type: ignore[attr-defined]
    validation = (
        session.query(GameValidationMetrics.validation_status)
        .filter(GameValidationMetrics.game_id == game.game_id)  # type: ignore[attr-defined]
        .first()
    )
    if validation is None or str(validation.validation_status) not in TRUSTED_VALIDATION_STATES:
        issues.setdefault("untrusted_relay", []).append(game.game_id)  # type: ignore[attr-defined]


def _check_starting_pitchers(game: object, issues: dict[str, list[str]]) -> None:
    if not (game.away_pitcher and str(game.away_pitcher).strip()) or not (  # type: ignore[attr-defined]
        game.home_pitcher and str(game.home_pitcher).strip()  # type: ignore[attr-defined]
    ):
        issues["missing_starting_pitchers"].append(game.game_id)  # type: ignore[attr-defined]


def _check_pitching_stats(session: Session, game: object, issues: dict[str, list[str]]) -> None:
    pitching_rows = (
        session.query(GamePitchingStat.team_side, GamePitchingStat.is_starting)
        .filter(GamePitchingStat.game_id == game.game_id)  # type: ignore[attr-defined]
        .all()
    )
    if not pitching_rows:
        issues["missing_pitching_stats"].append(game.game_id)  # type: ignore[attr-defined]
        return
    starter_sides = {row.team_side for row in pitching_rows if row.is_starting and row.team_side in {"away", "home"}}
    if starter_sides != {"away", "home"}:
        issues["missing_pitching_starters"].append(game.game_id)  # type: ignore[attr-defined]


def _check_review_summary(session: Session, game: object, issues: dict[str, list[str]]) -> None:
    review = (
        session.query(GameSummary.detail_text)
        .filter(GameSummary.game_id == game.game_id, GameSummary.summary_type == "리뷰_WPA")  # type: ignore[attr-defined]
        .first()
    )
    if review is None:
        if not _outside_review_window(game):
            issues["missing_review_wpa"].append(game.game_id)  # type: ignore[attr-defined]
    elif not _has_review_moments(review.detail_text):
        issues["missing_review_moments"].append(game.game_id)  # type: ignore[attr-defined]
    elif _review_moments_have_noise(review.detail_text):
        issues["review_moment_noise"].append(game.game_id)  # type: ignore[attr-defined]


def _check_freshness_game(
    session: Session,
    game: object,
    issues: dict[str, list[str]],
    *,
    start_times: Mapping[str, object | None] | None = None,
) -> None:
    if start_times is None:
        _check_metadata_start_time(session, game, issues)
    else:
        _check_metadata_start_time(session, game, issues, start_times=start_times)
    _check_scores(game, issues)
    _check_lineups(session, game, issues)
    _check_inning_scores(session, game, issues)
    _check_events_wpa(session, game, issues)
    _check_starting_pitchers(game, issues)
    _check_pitching_stats(session, game, issues)
    _check_review_summary(session, game, issues)


def collect_freshness_issues(
    session: Session,
    *,
    target_date: str | None = None,
    days: int | None = None,
    max_hours: int | None = None,
) -> dict[str, list[str]]:
    """Collect operational freshness issues for completed and past scheduled games."""
    query = _apply_freshness_date_filter(_freshness_base_query(session), target_date, days, max_hours)

    games = query.order_by(Game.game_date, Game.game_id).all()
    issues = _empty_issue_map()
    start_times = _prefetch_start_times(session, games) if games else {}

    for game in games:
        _check_freshness_game(session, game, issues, start_times=start_times)

    _check_past_scheduled_games(
        session,
        target_date=target_date,
        days=days,
        max_hours=max_hours,
        issues=issues,
    )

    return issues


def _has_review_moments(detail_text: str | None) -> bool:
    if not detail_text:
        return False
    try:
        payload = json.loads(detail_text)
    except TypeError, json.JSONDecodeError:
        return False
    moments = payload.get("crucial_moments")
    return isinstance(moments, list) and len(moments) > 0


def _review_moments_have_noise(detail_text: str | None) -> bool:
    if not detail_text:
        return False
    try:
        payload = json.loads(detail_text)
    except TypeError, json.JSONDecodeError:
        return False
    moments = payload.get("crucial_moments")
    if not isinstance(moments, list):
        return False
    return any(isinstance(moment, dict) and is_relay_noise_text(moment.get("description")) for moment in moments)


def evaluate_freshness_gate(
    session: Session,
    *,
    target_date: str | None = None,
    days: int | None = None,
    max_hours: int | None = None,
) -> list[str]:
    """Evaluate the operational freshness gate and return human-readable failure lines."""
    issues = collect_freshness_issues(session, target_date=target_date, days=days, max_hours=max_hours)

    failures: list[str] = []
    for key, game_ids in issues.items():
        if game_ids:
            failures.append(f"{key}: {len(game_ids)} game(s) -> {', '.join(sorted(game_ids))}")
    return failures
