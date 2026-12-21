"""Repair a single ``player_season_pitching`` row from the official ``_aggregate_pitching`` payload.

Default target: Yang Hyeon-jong (``player_id=77637``, ``season=2020``,
``league='REGULAR'``, ``level='KBO1'``).

Why this exists
---------------
Running ``recalc_player_stats --season 2020`` upserts all ~287 pitchers, deletes
stale NULL-team rows, and can overwrite existing ``PROFILE`` / ``CRAWLER`` rows
with ``AGGREGATED`` values. This tool isolates the repair to **one** verified
``player_season_pitching`` row:

1. Reads the exact target row (asserts exactly 1 matching row and captures its PK).
2. Computes the official payload via ``src.cli.calc.recalc_player_stats._aggregate_pitching``
   (never hand-calculated arithmetic).
3. Prints a full column-by-column diff, flagging:
   - **downgrades** where the stored value is positive/non-null and the aggregate
     is ``0`` / ``NULL`` (preserved by default, not overwritten),
   - **team_code / canonical_team_code** changes (preserved by default),
   - **source** change (preserved by default unless ``--update-source`` is passed).
4. Backs up the target ``player_season_pitching`` row **and** the matching
   ``team_season_pitching`` row (when present) to JSON under ``--backup-dir``.
5. Applies the ``UPDATE`` inside a transaction using the exact PK **and**
   pre-image ``WHERE`` guard (aborts if ``rowcount != 1``).
6. Re-reads the row on a fresh database connection to confirm the committed state.

Safety
------
Dry run is the default. ``--apply`` requires
``KBO_ALLOW_SINGLE_PITCHING_REPAIR=1`` and exits with code 3 otherwise.

Usage
-----
  # 1. Dry-run diff (no writes)
  python3 -m scripts.maintenance.repair_pitcher_season_single_row

  # 2. Backup + guarded single-row UPDATE + fresh-connection verify
  KBO_ALLOW_SINGLE_PITCHING_REPAIR=1 python3 -m scripts.maintenance.repair_pitcher_season_single_row --apply

  # 3. Follow up with KIA 2020 team pitching rollup (dry-run first)
  python3 -m src.cli.calc.recalc_team_stats --season 2020 --team-id KIA --pitching-only --dry-run
  python3 -m src.cli.calc.recalc_team_stats --season 2020 --team-id KIA --pitching-only
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from src.cli.calc.recalc_player_stats import _aggregate_pitching, _get_regular_season_ids
from src.constants import KST

GUARD_ENV = "KBO_ALLOW_SINGLE_PITCHING_REPAIR"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
DEFAULT_PLAYER_ID = 77637
DEFAULT_SEASON = 2020
DEFAULT_LEAGUE = "REGULAR"
DEFAULT_LEVEL = "KBO1"

IDENTITY_COLUMNS = frozenset({"id", "player_id", "season", "league", "level"})
PROTECTED_META_COLUMNS = frozenset({"source", "team_code", "canonical_team_code", "franchise_id"})
FLOAT_TOLERANCE = 1e-6

RepairPlan = tuple[
    dict[str, Any],  # current player row
    dict[str, Any],  # official aggregate payload
    list[dict[str, Any]],  # team season rows to snapshot
    dict[str, Any],  # planned updates
    list[tuple[str, Any, Any, str]],  # column diff
]


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _values_equal(stored: Any, candidate: Any) -> bool:
    if stored is None or candidate is None:
        return stored is candidate
    if isinstance(stored, float) or isinstance(candidate, float):
        return abs(float(stored) - float(candidate)) <= FLOAT_TOLERANCE
    return stored == candidate


def _is_downgrade(stored: Any, candidate: Any) -> bool:
    """Return True if writing ``candidate`` would erase a positive stored value."""
    if stored is None or isinstance(stored, str):
        return False
    try:
        stored_num = float(stored)
    except TypeError, ValueError:
        return False
    if stored_num <= 0:
        return False
    if candidate is None:
        return True
    try:
        return float(candidate) == 0.0
    except TypeError, ValueError:
        return False


def build_column_plan(
    current: dict[str, Any],
    payload: dict[str, Any],
    *,
    update_source: bool = False,
    allow_downgrade: bool = False,
    only_columns: set[str] | None = None,
) -> tuple[dict[str, Any], list[tuple[str, Any, Any, str]]]:
    """Compare current row with official payload and return ``(updates, diff_rows)``."""
    updates: dict[str, Any] = {}
    diff_rows: list[tuple[str, Any, Any, str]] = []

    for col in sorted(payload):
        if col in IDENTITY_COLUMNS or col not in current:
            continue
        if only_columns is not None and col not in only_columns:
            continue
        stored = current[col]
        candidate = payload[col]
        if _values_equal(stored, candidate):
            continue

        if col in PROTECTED_META_COLUMNS and not (col == "source" and update_source):
            diff_rows.append((col, stored, candidate, "preserve_meta"))
            continue

        if _is_downgrade(stored, candidate) and not allow_downgrade:
            diff_rows.append((col, stored, candidate, "skip_downgrade"))
            continue

        updates[col] = candidate
        diff_rows.append((col, stored, candidate, "update"))

    return updates, diff_rows


def _build_guarded_where(current: dict[str, Any], guard_columns: list[str]) -> tuple[str, dict[str, Any]]:
    """Build exact PK + pre-image WHERE clause with NULL-safe equality."""
    clauses = ["id = :guard_pk"]
    params: dict[str, Any] = {"guard_pk": current["id"]}
    for idx, col in enumerate(guard_columns):
        val = current[col]
        if val is None:
            clauses.append(f"{col} IS NULL")
        else:
            key = f"guard_col_{idx}"
            clauses.append(f"{col} = :{key}")
            params[key] = val
    return " AND ".join(clauses), params


def _write_backup(
    backup_dir: Path,
    *,
    player_id: int,
    season: int,
    current_player_row: dict[str, Any],
    team_rows: list[dict[str, Any]],
    payload: dict[str, Any],
    updates: dict[str, Any],
    diff_rows: list[tuple[str, Any, Any, str]],
) -> Path:
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%SZ")
    path = backup_dir / f"player_season_pitching_{player_id}_{season}_id{current_player_row['id']}_{stamp}.json"
    backup_dir.mkdir(parents=True, exist_ok=True)
    record = {
        "player_id": player_id,
        "season": season,
        "row_pk": current_player_row["id"],
        "player_season_pitching_preimage": current_player_row,
        "team_season_pitching_preimage": team_rows,
        "official_aggregate_payload": payload,
        "planned_updates": updates,
        "diff": [
            {"column": col, "stored": stored, "aggregate": agg, "action": action}
            for col, stored, agg, action in diff_rows
        ],
    }
    path.write_text(json.dumps(record, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8")
    return path


def _print_diff(
    current: dict[str, Any],
    diff_rows: list[tuple[str, Any, Any, str]],
    updates: dict[str, Any],
) -> None:
    sys.stdout.write(
        f"target row: id={current['id']} player_id={current['player_id']} season={current['season']} "
        f"league={current['league']} level={current['level']} team_code={current.get('team_code')!r} "
        f"source={current.get('source')!r}\n",
    )
    if not diff_rows:
        sys.stdout.write("no differences between stored row and official aggregate payload\n")
        return

    sys.stdout.write("column diff (stored -> official aggregate):\n")
    for col, stored, agg, action in diff_rows:
        sys.stdout.write(f"  [{action:13s}] {col}: {stored!r} -> {agg!r}\n")
    sys.stdout.write(f"columns queued for UPDATE: {len(updates)}\n")


def _load_single_row(
    session: Session,
    *,
    player_id: int,
    season: int,
    league: str,
    level: str,
) -> dict[str, Any]:
    rows = (
        session.execute(
            text(
                "SELECT * FROM player_season_pitching "
                "WHERE player_id = :player_id AND season = :season "
                "AND league = :league AND level = :level "
                "ORDER BY id",
            ),
            {"player_id": player_id, "season": season, "league": league, "level": level},
        )
        .mappings()
        .all()
    )
    if len(rows) != 1:
        ids = [r["id"] for r in rows]
        msg = f"expected exactly 1 player_season_pitching row for ({player_id}, {season}, {league}, {level}), found {len(rows)}: {ids}"
        raise RuntimeError(msg)
    return dict(rows[0])


def _load_team_rows(session: Session, *, season: int, team_id: str | None) -> list[dict[str, Any]]:
    if not team_id:
        return []
    rows = (
        session.execute(
            text(
                "SELECT * FROM team_season_pitching WHERE season = :season AND team_id = :team_id ORDER BY league",
            ),
            {"season": season, "team_id": team_id},
        )
        .mappings()
        .all()
    )
    return [dict(r) for r in rows]


def _plan_repair(
    session: Session,
    args: argparse.Namespace,
    only_columns: set[str] | None,
) -> RepairPlan:
    """Load the target row, build the official payload, and decide the column updates."""
    current = _load_single_row(
        session,
        player_id=args.player_id,
        season=args.season,
        league=args.league,
        level=args.level,
    )
    season_ids = _get_regular_season_ids(session, args.season)
    if not season_ids:
        msg = f"no kbo_seasons row found for year={args.season}, league_type_code=0"
        raise RuntimeError(msg)

    payloads = _aggregate_pitching(session, season_ids, args.season, args.league, args.level)
    matches = [p for p in payloads if int(p["player_id"]) == args.player_id]
    if len(matches) != 1:
        msg = (
            f"_aggregate_pitching returned {len(matches)} payload(s) "
            f"for player_id={args.player_id}, season={args.season}"
        )
        raise RuntimeError(msg)
    payload = matches[0]
    team_id = args.team_id or current.get("team_code")
    team_rows = _load_team_rows(session, season=args.season, team_id=team_id)

    updates, diff_rows = build_column_plan(
        current,
        payload,
        update_source=args.update_source,
        allow_downgrade=args.allow_downgrade,
        only_columns=only_columns,
    )
    return current, payload, team_rows, updates, diff_rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--player-id", type=int, default=DEFAULT_PLAYER_ID)
    parser.add_argument("--season", type=int, default=DEFAULT_SEASON)
    parser.add_argument("--league", default=DEFAULT_LEAGUE)
    parser.add_argument("--level", default=DEFAULT_LEVEL)
    parser.add_argument(
        "--team-id", default=None, help="Team code to snapshot for backup (defaults to row's team_code)."
    )
    parser.add_argument("--columns", default=None, help="Optional comma-separated allowlist of columns to update.")
    parser.add_argument("--update-source", action="store_true", help="Allow overwriting source with 'AGGREGATED'.")
    parser.add_argument(
        "--allow-downgrade", action="store_true", help="Allow overwriting positive stored values with 0/NULL."
    )
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--apply", action="store_true", help=f"Execute the single-row UPDATE. Requires {GUARD_ENV}=1.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to write: --apply requires {GUARD_ENV}=1\nre-run without --apply for dry-run diff\n",
        )
        return 3

    only_columns = {c.strip() for c in args.columns.split(",") if c.strip()} if args.columns else None
    engine = create_engine(database_url)

    with Session(engine) as session:
        if not args.apply and engine.dialect.name == "postgresql":
            session.execute(text("SET TRANSACTION READ ONLY"))
            session.execute(text("SET LOCAL statement_timeout = '300s'"))

        current, payload, team_rows, updates, diff_rows = _plan_repair(session, args, only_columns)
        _print_diff(current, diff_rows, updates)

        if not updates:
            sys.stdout.write("nothing to update\n")
            return 0
        if not args.apply:
            sys.stdout.write(f"dry run: no rows written (pass --apply with {GUARD_ENV}=1 to write)\n")
            return 0

        backup_path = _write_backup(
            args.backup_dir,
            player_id=args.player_id,
            season=args.season,
            current_player_row=current,
            team_rows=team_rows,
            payload=payload,
            updates=updates,
            diff_rows=diff_rows,
        )
        sys.stdout.write(f"backup written: {backup_path}\n")

        set_clauses = [f"{col} = :new_{col}" for col in sorted(updates)]
        params: dict[str, Any] = {f"new_{col}": val for col, val in updates.items()}
        if "updated_at" in current:
            set_clauses.append("updated_at = CURRENT_TIMESTAMP")

        where_sql, where_params = _build_guarded_where(current, sorted(updates))
        params.update(where_params)

        result = session.execute(
            text(f"UPDATE player_season_pitching SET {', '.join(set_clauses)} WHERE {where_sql}"),
            params,
        )
        if result.rowcount != 1:
            session.rollback()
            msg = f"guarded UPDATE affected {result.rowcount} row(s) instead of 1 (pre-image changed); rolled back"
            raise RuntimeError(msg)
        session.commit()
        sys.stdout.write(f"committed UPDATE on player_season_pitching id={current['id']} ({len(updates)} column(s))\n")

    # Separate connection readback verification
    with Session(engine) as verify_session:
        after = _load_single_row(
            verify_session,
            player_id=args.player_id,
            season=args.season,
            league=args.league,
            level=args.level,
        )
        for col, expected in sorted(updates.items()):
            actual = after.get(col)
            if not _values_equal(actual, expected):
                msg = f"post-commit verify failed on id={after['id']} {col}: expected {expected!r}, got {actual!r}"
                raise RuntimeError(msg)
        sys.stdout.write(
            f"verified on fresh connection: id={after['id']} G={after.get('games')} "
            f"outs={after.get('innings_outs')} RA={after.get('runs_allowed')} "
            f"ER={after.get('earned_runs')} SO={after.get('strikeouts')} "
            f"W-L={after.get('wins')}-{after.get('losses')}\n",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
