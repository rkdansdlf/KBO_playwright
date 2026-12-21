"""Normalize game-level decision snapshots into per-appearance values.

``game_pitching_stats.wins/losses/saves/holds`` are season-cumulative snapshots
repeated on every appearance (one 2020 game of ``900504`` carries 9 wins). The
per-game ``decision`` column is the only appearance-level evidence, so this tool:

1. sets ``wins/losses/saves/holds`` to ``1``/``0`` from ``decision``, and to
   ``NULL`` when the decision is unknown -- never ``0``, which would claim the
   appearance had no decision;
2. rebuilds the matching season row's wins/losses from that season's decision
   counts (saves/holds stay as crawled);
3. backs up every touched row and updates with PK + pre-image ``WHERE`` guards;
4. verifies every updated row on a fresh connection.

It does not touch innings, hits, runs, strikeouts, walks, home runs or the
registry id. Dry run is the default. ``--apply`` requires
``KBO_ALLOW_DECISION_REPAIR=1``.

Usage
-----
  python3 -m scripts.maintenance.repair_pitching_decision_columns
  KBO_ALLOW_DECISION_REPAIR=1 python3 -m scripts.maintenance.repair_pitching_decision_columns --apply
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from scripts.maintenance.repair_pitcher_season_single_row import (
    _build_guarded_where,
    _json_default,
    _values_equal,
)
from src.constants import KST

GUARD_ENV = "KBO_ALLOW_DECISION_REPAIR"
DEFAULT_PLAYER_ID = 900504
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
DECISION_COLUMNS = ("wins", "losses", "saves", "holds")
#: The season row is rebuilt for decisions only; saves/holds stay as crawled.
SEASON_DECISION_COLUMNS = ("wins", "losses")
_DECISION_TARGET = {"W": "wins", "L": "losses", "S": "saves", "H": "holds"}

RowPlan = tuple[dict[str, Any], dict[str, Any]]


def decision_values(decision: str | None) -> dict[str, int | None]:
    """Map one appearance decision onto the four box-score columns."""
    if decision is None:
        return dict.fromkeys(DECISION_COLUMNS)
    target = dict.fromkeys(DECISION_COLUMNS, 0)
    column = _DECISION_TARGET.get(decision.upper())
    if column is not None:
        target[column] = 1
    return target


def plan_game_rows(rows: list[dict[str, Any]]) -> list[RowPlan]:
    """Plan each game row's four columns from its decision."""
    plans: list[RowPlan] = []
    for row in rows:
        updates = {
            column: value
            for column, value in decision_values(row.get("decision")).items()
            if not _values_equal(row.get(column), value)
        }
        if updates:
            plans.append((row, updates))
    return plans


def plan_season_rows(season_rows: list[dict[str, Any]], game_rows: list[dict[str, Any]]) -> list[RowPlan]:
    """Plan each season row's four columns from that season's decision counts."""
    counts: dict[int, dict[str, int]] = {}
    for row in game_rows:
        season = int(str(row["game_id"])[:4])
        bucket = counts.setdefault(season, dict.fromkeys(DECISION_COLUMNS, 0))
        column = _DECISION_TARGET.get((row.get("decision") or "").upper())
        if column is not None:
            bucket[column] += 1
    plans: list[RowPlan] = []
    for row in season_rows:
        season_counts = counts.get(int(row["season"]))
        if season_counts is None:
            continue
        updates = {
            column: value
            for column, value in season_counts.items()
            if column in SEASON_DECISION_COLUMNS and not _values_equal(row.get(column), value)
        }
        if updates:
            plans.append((row, updates))
    return plans


def _update_plan(session: Session, table: str, row: dict[str, Any], updates: dict[str, Any]) -> None:
    """Run one guarded UPDATE and refuse a changed pre-image."""
    set_clauses = [f"{column} = :new_{column}" for column in sorted(updates)]
    params: dict[str, Any] = {f"new_{column}": value for column, value in updates.items()}
    if "updated_at" in row:
        set_clauses.append("updated_at = CURRENT_TIMESTAMP")
    where_sql, where_params = _build_guarded_where(row, sorted(updates))
    params.update(where_params)
    result = session.execute(
        text(f"UPDATE {table} SET {', '.join(set_clauses)} WHERE {where_sql}"),
        params,
    )
    if result.rowcount != 1:
        msg = f"guarded UPDATE on {table} id={row['id']} affected {result.rowcount} row(s) instead of 1"
        raise RuntimeError(msg)


def _apply_plans(session: Session, game_plans: list[RowPlan], season_plans: list[RowPlan]) -> None:
    try:
        for row, updates in game_plans:
            _update_plan(session, "game_pitching_stats", row, updates)
        for row, updates in season_plans:
            _update_plan(session, "player_season_pitching", row, updates)
        session.commit()
    except Exception:
        session.rollback()
        raise


def _verify(engine: Any, game_plans: list[RowPlan], season_plans: list[RowPlan]) -> None:
    with Session(engine) as session:
        for table, plans in (("game_pitching_stats", game_plans), ("player_season_pitching", season_plans)):
            for row, updates in plans:
                after = (
                    session.execute(text(f"SELECT * FROM {table} WHERE id = :id"), {"id": row["id"]}).mappings().one()
                )
                for column, expected in updates.items():
                    if not _values_equal(after[column], expected):
                        msg = f"post-commit verify failed on {table} id={row['id']} {column}"
                        raise RuntimeError(msg)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--player-id", type=int, default=DEFAULT_PLAYER_ID)
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--apply", action="store_true", help=f"Execute the guarded updates. Requires {GUARD_ENV}=1.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(f"refusing to write: --apply requires {GUARD_ENV}=1\n")
        return 3

    engine = create_engine(database_url)
    with Session(engine) as session:
        if not args.apply and engine.dialect.name == "postgresql":
            session.execute(text("SET TRANSACTION READ ONLY"))
            session.execute(text("SET LOCAL statement_timeout = '300s'"))
        game_rows = [
            dict(row)
            for row in session.execute(
                text("SELECT * FROM game_pitching_stats WHERE player_id = :id ORDER BY game_id"),
                {"id": args.player_id},
            ).mappings()
        ]
        season_rows = [
            dict(row)
            for row in session.execute(
                text("SELECT * FROM player_season_pitching WHERE player_id = :id ORDER BY season, league"),
                {"id": args.player_id},
            ).mappings()
        ]
        game_plans = plan_game_rows(game_rows)
        season_plans = plan_season_rows(season_rows, game_rows)
        sys.stdout.write(
            f"player {args.player_id}: game rows {len(game_rows)} -> plans {len(game_plans)}; season rows {len(season_rows)} -> plans {len(season_plans)}\n"
        )
        for row, updates in season_plans:
            sys.stdout.write(f"  season {row['season']} id={row['id']}: {updates}\n")
        if not game_plans and not season_plans:
            sys.stdout.write("nothing to update\n")
            return 0
        if not args.apply:
            sys.stdout.write(f"dry run: no rows written (pass --apply with {GUARD_ENV}=1 to write)\n")
            return 0

        stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%SZ")
        backup_path = args.backup_dir / f"pitching_decisions_{args.player_id}_{stamp}.json"
        backup_path.parent.mkdir(parents=True, exist_ok=True)
        backup_path.write_text(
            json.dumps(
                {
                    "captured_at": stamp,
                    "player_id": args.player_id,
                    "game_pitching_stats_preimage": [row for row, _updates in game_plans],
                    "player_season_pitching_preimage": [row for row, _updates in season_plans],
                    "game_updates": {str(row["id"]): updates for row, updates in game_plans},
                    "season_updates": {str(row["id"]): updates for row, updates in season_plans},
                },
                ensure_ascii=False,
                indent=1,
                default=_json_default,
            ),
            encoding="utf-8",
        )
        sys.stdout.write(f"backup written: {backup_path}\n")
        _apply_plans(session, game_plans, season_plans)
        sys.stdout.write(f"committed {len(game_plans)} game row(s) and {len(season_plans)} season row(s)\n")

    _verify(engine, game_plans, season_plans)
    sys.stdout.write("verified on fresh connection\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
