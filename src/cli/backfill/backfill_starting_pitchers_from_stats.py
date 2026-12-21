"""Backfill missing game starting pitchers from pitching stats.

This command repairs ``game.away_pitcher`` and ``game.home_pitcher`` when
completed games already have starting pitchers in ``game_pitching_stats``.
It does not infer names from unrelated fields and does not overwrite existing
values unless explicitly requested.

"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import text

from src.config.env_loader import load_project_env
from src.constants import DATE_STR_LEN
from src.db.engine import SessionLocal

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

PROJECT_ROOT = Path(__file__).resolve().parents[3]
logger = logging.getLogger(__name__)


def _normalize_date(value: str | None) -> str | None:
    if not value:
        return None

    compact = value.strip()
    if len(compact) == DATE_STR_LEN and compact.isdigit():
        return f"{compact[:4]}-{compact[4:6]}-{compact[6:]}"

    return compact


def _is_blank(value: object) -> bool:
    return value is None or str(value).strip() == ""


def parse_args() -> argparse.Namespace:
    """Parse args.

    Returns:
        The result of the operation.

    """
    parser = argparse.ArgumentParser(description="Fill missing game starting pitchers from game_pitching_stats.")

    parser.add_argument("--start-date", help="Start date, YYYYMMDD or YYYY-MM-DD")
    parser.add_argument("--end-date", help="End date, YYYYMMDD or YYYY-MM-DD")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show repair candidates without updating the database.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing game pitcher values from pitching stats.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Maximum number of games to repair.",
    )
    return parser.parse_args()


def load_candidates(session: Session, args: argparse.Namespace) -> list[dict[str, Any]]:
    """Load candidates.

    Args:
        session: Session.
        args: Positional arguments to pass through.
        session: Session.
        args: Args.

    Returns:
        List of results.

    """
    start_date = _normalize_date(args.start_date)

    end_date = _normalize_date(args.end_date)
    overwrite_filter = (
        "1 = 1"
        if args.overwrite
        else """
        (
            (coalesce(trim(g.away_pitcher), '') = '' AND coalesce(trim(s.away_start), '') <> '')
            OR
            (coalesce(trim(g.home_pitcher), '') = '' AND coalesce(trim(s.home_start), '') <> '')
        )

    """
    )

    limit_clause = "LIMIT :limit" if args.limit else ""

    # Clauses are assembled dynamically because a bound ``None`` is not
    # portable: PostgreSQL cannot infer the type of ``:start_date`` in
    # ``:start_date IS NULL``. Unset filters are omitted instead.
    where_clauses: list[str] = []
    params: dict[str, Any] = {}
    if start_date is not None:
        where_clauses.append("g.game_date >= :start_date")
        params["start_date"] = start_date
    if end_date is not None:
        where_clauses.append("g.game_date <= :end_date")
        params["end_date"] = end_date
    where_clauses.extend(
        [
            # CURRENT_DATE works on PostgreSQL and SQLite; date('now') is SQLite-only.
            "g.game_date < CURRENT_DATE",
            "coalesce(g.game_status, '') <> 'SCHEDULED'",
            "(coalesce(trim(s.away_start), '') <> '' OR coalesce(trim(s.home_start), '') <> '')",
            overwrite_filter,
        ]
    )
    where_sql = "\n          AND ".join(where_clauses)
    if args.limit:
        params["limit"] = args.limit

    query = text(
        f"""
        WITH starts AS (
            SELECT
                game_id,
                max(
                    CASE
                        WHEN team_side = 'away'
                             AND is_starting IS TRUE
                             AND coalesce(trim(player_name), '') <> ''
                        THEN player_name
                    END
                ) AS away_start,
                max(
                    CASE
                        WHEN team_side = 'home'
                             AND is_starting IS TRUE
                             AND coalesce(trim(player_name), '') <> ''
                        THEN player_name
                    END
                ) AS home_start
            FROM game_pitching_stats
            GROUP BY game_id
        )
        SELECT
            g.game_id,
            g.game_date,
            g.away_pitcher AS current_away_pitcher,
            g.home_pitcher AS current_home_pitcher,
            s.away_start,
            s.home_start
        FROM game g
        JOIN starts s ON s.game_id = g.game_id
        WHERE {where_sql}
        ORDER BY g.game_date, g.game_id
        {limit_clause}
        """,  # noqa: S608
    )

    return [dict(row) for row in session.execute(query, params).mappings().all()]


def repair_candidates(
    session: Session,
    candidates: list[dict[str, Any]],
    *,
    overwrite: bool,
    dry_run: bool,
) -> tuple[list[str], int, int]:
    """Repair candidates.

    Args:
        session: Session.
        candidates: Candidates.
        overwrite: Overwrite.
        dry_run: If True, performs a dry run without persisting changes.
        session: Session.
        candidates: Candidates.

    Returns:
        Tuple result.

    """
    updated_game_ids: list[str] = []

    away_updates = 0
    home_updates = 0

    update_query = text(
        """
        UPDATE game

        SET
            away_pitcher = :away_pitcher,
            home_pitcher = :home_pitcher
        WHERE game_id = :game_id
        """,
    )

    for row in candidates:
        current_away = row["current_away_pitcher"]
        current_home = row["current_home_pitcher"]
        away_start = row["away_start"]
        home_start = row["home_start"]

        next_away = away_start if (overwrite or _is_blank(current_away)) and not _is_blank(away_start) else current_away
        next_home = home_start if (overwrite or _is_blank(current_home)) and not _is_blank(home_start) else current_home

        away_changed = next_away != current_away
        home_changed = next_home != current_home
        if not away_changed and not home_changed:
            continue

        away_updates += 1 if away_changed else 0
        home_updates += 1 if home_changed else 0
        updated_game_ids.append(row["game_id"])

        if dry_run:
            continue

        session.execute(
            update_query,
            {
                "game_id": row["game_id"],
                "away_pitcher": next_away,
                "home_pitcher": next_home,
            },
        )

    if not dry_run:
        session.commit()

    return updated_game_ids, away_updates, home_updates


def main() -> int:
    """Run the main entry point for this CLI command."""
    load_project_env(PROJECT_ROOT / ".env")
    args = parse_args()

    with SessionLocal() as session:
        candidates = load_candidates(session, args)
        updated_game_ids, away_updates, home_updates = repair_candidates(
            session=session,
            candidates=candidates,
            overwrite=args.overwrite,
            dry_run=args.dry_run,
        )

    action = "would update" if args.dry_run else "updated"
    logger.info(
        "%s: games=%s, away_pitcher=%s, home_pitcher=%s",
        action,
        len(updated_game_ids),
        away_updates,
        home_updates,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
