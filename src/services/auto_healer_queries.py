"""Read-only integrity queries behind the auto-healer.

These finders own the SQL that answers "what needs healing?" and nothing else:
they never write. They live in the service layer so the API health endpoint,
the healer and the CLI can ask the same questions without any of them
importing the CLI.

Every finder takes the session factory as a keyword argument. The CLI passes
its own module-level ``SessionLocal`` so operators can still point the healer
at another database by patching one name.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date, datetime, timedelta

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.constants import AUTO_HEAL_HISTORY_FLOOR_YEAR, KST
from src.db.engine import SessionLocal
from src.models.game import Game
from src.utils.game_status import GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED

logger = logging.getLogger(__name__)

#: A callable returning a context manager for one database session, e.g.
#: ``src.db.engine.SessionLocal``. Callers that need the value to stay
#: patchable pass their own module-level name instead of relying on the default.
SessionFactory = Callable[[], AbstractContextManager[Session]]


def find_stuck_games(*, session_factory: SessionFactory = SessionLocal) -> list[Game]:
    """Return all past games whose status is still SCHEDULED (no scores yet)."""
    yesterday = datetime.now(KST).date() - timedelta(days=1)
    with session_factory() as session:
        stmt = select(Game).where(
            Game.game_status.in_([GAME_STATUS_SCHEDULED, GAME_STATUS_UNRESOLVED]),
            Game.game_date <= yesterday,
            # 1982 is excluded because it was *collected as scores only*, not
            # because the season was never published. The raw namu.wiki scrape
            # and its answer set are both in `data/archives/`
            # (`1982_namu_raw.json`, `1982_answer_set_final.json`): 241 games
            # with home/away score and nothing else. No batter, pitcher or
            # play-by-play row exists to backfill, so a re-crawl has nothing to
            # find and the rows keep whatever status they were given.
            #
            # The 241 games are also stored twice -- the KBO schedule crawl and
            # the answer-set apply wrote opposite home/away rows under different
            # game ids, so 241 rows read CANCELLED and 241 read
            # UNRESOLVED_MISSING. Half of each pair is the same game. That
            # duplication is a separate cleanup and is not what this filter is
            # for; it is recorded here because the two are easy to confuse and
            # the duplication is what makes the status look wrong.
            Game.game_date >= date(AUTO_HEAL_HISTORY_FLOOR_YEAR, 1, 1),
        )
        return list(session.execute(stmt).scalars().all())


def find_inconsistent_games(*, session_factory: SessionFactory = SessionLocal) -> list[Game]:
    """Return games where total score does not match sum of inning scores."""
    # We check all games that are in terminal COMPLETED/DRAW state
    # but have score mismatches. This usually happens due to crawler bugs.
    query = text(
        """
        SELECT g.game_id FROM game g

        JOIN (
            SELECT g.game_id, g.away_score, g.home_score,
                   COALESCE((SELECT SUM(runs) FROM game_inning_scores i
                             WHERE i.game_id = g.game_id AND i.team_side = 'away'), 0) as away_sum,
                   COALESCE((SELECT SUM(runs) FROM game_inning_scores i
                             WHERE i.game_id = g.game_id AND i.team_side = 'home'), 0) as home_sum
            FROM game g
            WHERE g.game_status IN ('COMPLETED', 'DRAW')
              AND g.game_date >= '2001-01-01'
        ) sub ON g.game_id = sub.game_id
        WHERE (sub.away_score != sub.away_sum OR sub.home_score != sub.home_sum)
    """,
    )
    with session_factory() as session:
        game_ids = session.execute(query).scalars().all()
        if not game_ids:
            return []
        stmt = select(Game).where(Game.game_id.in_(list(game_ids)))
        return list(session.execute(stmt).scalars().all())


def find_pa_formula_inconsistent_games(*, session_factory: SessionFactory = SessionLocal) -> list[Game]:
    """Return completed/draw games where PA != AB + BB + HBP + SH + SF in game_batting_stats."""
    query = text(
        """
        SELECT DISTINCT g.game_id
        FROM game g
        JOIN game_batting_stats b ON b.game_id = g.game_id
        WHERE g.game_status IN ('COMPLETED', 'DRAW')
          AND g.game_date >= '2001-01-01'
          AND b.plate_appearances IS NOT NULL
          AND b.plate_appearances != (
              COALESCE(b.at_bats, 0) + COALESCE(b.walks, 0) + COALESCE(b.hbp, 0)
              + COALESCE(b.sacrifice_hits, 0) + COALESCE(b.sacrifice_flies, 0)
          )
    """,
    )
    with session_factory() as session:
        game_ids = session.execute(query).scalars().all()
        if not game_ids:
            return []
        stmt = select(Game).where(Game.game_id.in_(list(game_ids)))
        return list(session.execute(stmt).scalars().all())


def find_season_stat_discrepancies(*, session_factory: SessionFactory = SessionLocal) -> list[int]:
    """Return list of season years where player_season_batting differs from recalculated view."""
    from src.db.engine import init_db

    query = text(
        """
        SELECT DISTINCT v.season
        FROM vw_player_season_batting_recalc v
        JOIN player_season_batting p ON v.player_id = p.player_id AND v.season = p.season
        WHERE (v.hits != COALESCE(p.hits, 0)
            OR v.home_runs != COALESCE(p.home_runs, 0)
            OR v.runs != COALESCE(p.runs, 0)
            OR v.rbi != COALESCE(p.rbi, 0)
            OR v.plate_appearances != COALESCE(p.plate_appearances, 0))
    """,
    )
    try:
        init_db()
        with session_factory() as session:
            seasons = session.execute(query).scalars().all()
            return [int(s) for s in seasons if s is not None] if seasons else []
    except (SQLAlchemyError, OSError) as exc:
        logger.warning("Discrepancy check via view failed: %s", exc)
        return []
