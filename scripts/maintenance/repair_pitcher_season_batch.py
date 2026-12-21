"""Apply guarded column repairs to every pitcher season row from the official aggregate.

This is the batch form of ``repair_pitcher_season_single_row``. It reads the
official ``_aggregate_pitching`` payload for one season and, for every matching
``player_season_pitching`` row:

1. compares the stored row with the payload column by column;
2. skips a column when the write would erase a positive stored value
   (``0`` / ``NULL`` target), unless ``--allow-downgrade`` is given;
3. preserves ``source``, ``team_code``, ``canonical_team_code`` and
   ``franchise_id`` unless the matching opt-in flag is given;
4. backs up every target row (and the team rows it belongs to) to JSON;
5. updates inside one transaction with a PK + pre-image ``WHERE`` guard and
   aborts the whole batch when any guard affects more than one row;
6. re-reads every updated row on a fresh connection.

Dry run is the default. ``--apply`` requires
``KBO_ALLOW_PITCHING_BATCH_REPAIR=1`` and exits with code 3 otherwise.

Usage
-----
  # 1. Dry-run summary and plan (no writes)
  python3 -m scripts.maintenance.repair_pitcher_season_batch

  # 2. Backup + guarded batch UPDATE + fresh-connection verify
  KBO_ALLOW_PITCHING_BATCH_REPAIR=1 python3 -m scripts.maintenance.repair_pitcher_season_batch --apply

  # Optional: keep the team rollups in step afterwards (dry-run first)
  python3 -m src.cli.calc.recalc_team_stats --season 2020 --pitching-only --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.orm import Session

from scripts.maintenance.repair_pitcher_season_single_row import (
    _build_guarded_where,
    _json_default,
    _values_equal,
    build_column_plan,
)
from src.cli.calc.recalc_player_stats import _aggregate_pitching, _get_regular_season_ids
from src.constants import KST

GUARD_ENV = "KBO_ALLOW_PITCHING_BATCH_REPAIR"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
DEFAULT_SEASON = 2020
DEFAULT_LEAGUE = "REGULAR"
DEFAULT_LEVEL = "KBO1"

BatchPlan = list[tuple[dict[str, Any], dict[str, Any], list[tuple[str, Any, Any, str]]]]


@dataclass(frozen=True)
class BatchOutcome:
    """Plans plus the row-level totals that a plan-only view would hide."""

    plans: BatchPlan
    unmatched: list[str]
    downgrades_skipped: int
    meta_preserved: int


def _load_rows(session: Session, *, season: int, league: str, level: str) -> list[dict[str, Any]]:
    rows = (
        session.execute(
            text(
                "SELECT * FROM player_season_pitching "
                "WHERE season = :season AND league = :league AND level = :level "
                "ORDER BY player_id, team_code, id",
            ),
            {"season": season, "league": league, "level": level},
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]


def _load_team_rows(session: Session, *, season: int, team_ids: set[str]) -> list[dict[str, Any]]:
    if not team_ids:
        return []
    rows = (
        session.execute(
            text(
                "SELECT * FROM team_season_pitching "
                "WHERE season = :season AND team_id IN :team_ids ORDER BY team_id, league",
            ).bindparams(bindparam("team_ids", expanding=True)),
            {"season": season, "team_ids": sorted(team_ids)},
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]


def plan_batch(
    current_rows: list[dict[str, Any]],
    payloads: list[dict[str, Any]],
    *,
    update_source: bool = False,
    allow_downgrade: bool = False,
    only_columns: set[str] | None = None,
) -> BatchOutcome:
    """Pair payloads with stored rows and build one guarded plan per changed row."""
    by_key = {(row["player_id"], row["team_code"]): row for row in current_rows}
    plans: BatchPlan = []
    unmatched: list[str] = []
    skipped = 0
    preserved = 0
    for payload in payloads:
        key = (payload["player_id"], payload["team_code"])
        row = by_key.get(key)
        if row is None:
            unmatched.append(f"{key[0]}:{key[1]}")
            continue
        updates, diff_rows = build_column_plan(
            row,
            payload,
            update_source=update_source,
            allow_downgrade=allow_downgrade,
            only_columns=only_columns,
        )
        skipped += sum(1 for _c, _s, _a, action in diff_rows if action == "skip_downgrade")
        preserved += sum(1 for _c, _s, _a, action in diff_rows if action == "preserve_meta")
        if updates:
            plans.append((row, updates, diff_rows))
    return BatchOutcome(plans, unmatched, skipped, preserved)


def _summarize(outcome: BatchOutcome) -> dict[str, Any]:
    return {
        "rows_with_updates": len(outcome.plans),
        "columns_to_update": sum(len(updates) for _row, updates, _diff in outcome.plans),
        "downgrades_skipped": outcome.downgrades_skipped,
        "meta_columns_preserved": outcome.meta_preserved,
        "unmatched_payloads": outcome.unmatched,
    }


def _write_backup(
    path: Path,
    *,
    season: int,
    plans: BatchPlan,
    team_rows: list[dict[str, Any]],
    summary: dict[str, Any],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "captured_at": datetime.now(KST).isoformat(),
        "season": season,
        "summary": summary,
        "player_season_pitching_preimage": [row for row, _updates, _diff in plans],
        "team_season_pitching_preimage": team_rows,
        "planned_updates": {str(row["id"]): dict(updates) for row, updates, _diff in plans},
        "diff": {
            str(row["id"]): [
                {"column": column, "stored": stored, "aggregate": aggregate, "action": action}
                for column, stored, aggregate, action in diff
            ]
            for row, _updates, diff in plans
        },
    }
    path.write_text(json.dumps(record, ensure_ascii=False, indent=1, default=_json_default), encoding="utf-8")


def _apply_one(session: Session, row: dict[str, Any], updates: dict[str, Any]) -> None:
    """Run one guarded UPDATE and refuse a changed pre-image."""
    set_clauses = [f"{column} = :new_{column}" for column in sorted(updates)]
    params: dict[str, Any] = {f"new_{column}": value for column, value in updates.items()}
    if "updated_at" in row:
        set_clauses.append("updated_at = CURRENT_TIMESTAMP")
    where_sql, where_params = _build_guarded_where(row, sorted(updates))
    params.update(where_params)
    result = session.execute(
        text(f"UPDATE player_season_pitching SET {', '.join(set_clauses)} WHERE {where_sql}"),
        params,
    )
    if result.rowcount != 1:
        msg = (
            f"guarded UPDATE on id={row['id']} affected {result.rowcount} row(s) "
            "instead of 1 (pre-image changed); the whole batch is rolled back"
        )
        raise RuntimeError(msg)


def _apply_plans(session: Session, plans: BatchPlan) -> None:
    """Run every guarded UPDATE in one transaction; any guard miss aborts all."""
    try:
        for row, updates, _diff in plans:
            _apply_one(session, row, updates)
        session.commit()
    except Exception:
        session.rollback()
        raise


def _verify(engine: Any, plans: BatchPlan) -> None:
    """Re-read every updated row on a fresh connection."""
    with Session(engine) as session:
        for row, updates, _diff in plans:
            after = (
                session.execute(text("SELECT * FROM player_season_pitching WHERE id = :id"), {"id": row["id"]})
                .mappings()
                .one()
            )
            for column, expected in sorted(updates.items()):
                actual = after[column]
                if not _values_equal(actual, expected):
                    msg = f"post-commit verify failed on id={row['id']} {column}: expected {expected!r}, got {actual!r}"
                    raise RuntimeError(msg)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--season", type=int, default=DEFAULT_SEASON)
    parser.add_argument("--league", default=DEFAULT_LEAGUE)
    parser.add_argument("--level", default=DEFAULT_LEVEL)
    parser.add_argument("--columns", default=None, help="Optional comma-separated allowlist of columns to update.")
    parser.add_argument("--update-source", action="store_true", help="Allow overwriting source with 'AGGREGATED'.")
    parser.add_argument(
        "--allow-downgrade", action="store_true", help="Allow overwriting positive stored values with 0/NULL."
    )
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--plan-out", type=Path, default=None, help="Write the dry-run plan JSON here.")
    parser.add_argument("--apply", action="store_true", help=f"Execute the batch. Requires {GUARD_ENV}=1.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to write: --apply requires {GUARD_ENV}=1\nre-run without --apply for the guarded plan\n",
        )
        return 3

    only_columns = {c.strip() for c in args.columns.split(",") if c.strip()} if args.columns else None
    engine = create_engine(database_url)

    with Session(engine) as session:
        if not args.apply and engine.dialect.name == "postgresql":
            session.execute(text("SET TRANSACTION READ ONLY"))
            session.execute(text("SET LOCAL statement_timeout = '300s'"))
        season_ids = _get_regular_season_ids(session, args.season)
        if not season_ids:
            msg = f"no kbo_seasons row found for year={args.season}, league_type_code=0"
            raise RuntimeError(msg)
        payloads = _aggregate_pitching(session, season_ids, args.season, args.league, args.level)
        current_rows = _load_rows(session, season=args.season, league=args.league, level=args.level)
        outcome = plan_batch(
            current_rows,
            payloads,
            update_source=args.update_source,
            allow_downgrade=args.allow_downgrade,
            only_columns=only_columns,
        )
        summary = _summarize(outcome)
        sys.stdout.write(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        for row, updates, _diff in outcome.plans:
            sys.stdout.write(
                f"  id={row['id']} player={row['player_id']} team={row['team_code']} "
                f"source={row.get('source')!r} columns={sorted(updates)}\n",
            )
        if args.plan_out is not None:
            args.plan_out.write_text(
                json.dumps(
                    {
                        "season": args.season,
                        "summary": summary,
                        "planned_updates": {str(row["id"]): dict(updates) for row, updates, _diff in outcome.plans},
                    },
                    ensure_ascii=False,
                    indent=1,
                    default=_json_default,
                ),
                encoding="utf-8",
            )
            sys.stdout.write(f"plan written: {args.plan_out}\n")
        if not outcome.plans:
            sys.stdout.write("nothing to update\n")
            return 0
        if not args.apply:
            sys.stdout.write(f"dry run: no rows written (pass --apply with {GUARD_ENV}=1 to write)\n")
            return 0

        stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%SZ")
        team_ids = {str(row["team_code"]) for row, _updates, _diff in outcome.plans if row.get("team_code")}
        team_rows = _load_team_rows(session, season=args.season, team_ids=team_ids)
        backup_path = args.backup_dir / f"pitcher_season_batch_{args.season}_{stamp}.json"
        _write_backup(backup_path, season=args.season, plans=outcome.plans, team_rows=team_rows, summary=summary)
        sys.stdout.write(f"backup written: {backup_path}\n")

        _apply_plans(session, outcome.plans)
        sys.stdout.write(
            f"committed {len(outcome.plans)} guarded row UPDATE(s), {summary['columns_to_update']} column(s)\n",
        )

    _verify(engine, outcome.plans)
    sys.stdout.write(f"verified on fresh connection: {len(outcome.plans)} row(s)\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
