"""Delete the derived rows that the all-star games left behind as regular season.

Why this exists
---------------
The all-star games were classified as regular season for years, so derived
tables computed from them stored all-star numbers under ``league_type_code 0``:

* ``matchup_*`` splits keyed to the ``EA``/``WE`` pseudo teams,
* ``team_standings_daily`` rows for those pseudo teams,
* ``stat_rankings`` rows for the pseudo teams and the placeholder players.

``game_summary`` is deliberately out of scope: it is game-scoped and its games
are now correctly classified as all-star (code 6).

Evidence, not hardcoded ids
---------------------------
The placeholder player ids come from the audit plan
(``data/audit_20261221/allstar_b_row_plan.csv``, the ``B1`` rows).

Safety
------
Dry run is the default. ``--apply`` requires ``KBO_ALLOW_ALLSTAR_DERIVED_CLEANUP=1``
and exits 3 otherwise. Every row is backed up as CSV with a SHA-256 manifest,
each delete is guarded by id plus the matched team code, and the result is
verified on a separate connection. ``--rollback`` re-inserts a manifest.

Usage
-----
  python3 -m scripts.maintenance.cleanup_allstar_derived_rows
  KBO_ALLOW_ALLSTAR_DERIVED_CLEANUP=1 python3 -m scripts.maintenance.cleanup_allstar_derived_rows --apply
  python3 -m scripts.maintenance.cleanup_allstar_derived_rows --rollback data/repair_backups/<manifest>.json

"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import bindparam, create_engine, text

from src.config.env_loader import load_project_env

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, Engine

GUARD_ENV = "KBO_ALLOW_ALLSTAR_DERIVED_CLEANUP"
BACKUP_DIR = Path("data/repair_backups")
PLAN_PATH = Path("data/audit_20261221/allstar_b_row_plan.csv")
PSEUDO_TEAMS = ("EA", "WE")
MATCHUP_TABLES = ("matchup_batter_stadium_split", "matchup_batter_team_split", "matchup_pitcher_team_split")


def placeholder_ids_from_plan(path: Path = PLAN_PATH) -> list[int]:
    """Return the placeholder player ids recorded in the audit plan."""
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as handle:
        ids = {
            int(row["player_id"]) for row in csv.DictReader(handle) if row.get("unit") == "B1" and row.get("player_id")
        }
    return sorted(ids)


def team_code_columns(columns: list[str]) -> list[str]:
    """Return the team-code columns of a table, in schema order."""
    return [column for column in columns if "team" in column and "code" in column]


def matchup_predicate(columns: list[str]) -> str:
    """Return the WHERE clause matching a pseudo team in any team-code column."""
    team_columns = team_code_columns(columns)
    if not team_columns:
        return "FALSE"
    return " OR ".join(f"{column} IN ('EA', 'WE')" for column in team_columns)


def _table_columns(conn: Connection, table: str) -> list[str]:
    rows = conn.execute(
        text("SELECT column_name FROM information_schema.columns WHERE table_name = :table ORDER BY ordinal_position"),
        {"table": table},
    )
    return [row[0] for row in rows]


def select_rows(conn: Connection, unit: str, placeholder_ids: list[int]) -> dict[str, list[dict[str, Any]]]:
    """Return the rows to delete, per table."""
    selected: dict[str, list[dict[str, Any]]] = {}
    if unit in {"matchup", "all"}:
        for table in MATCHUP_TABLES:
            columns = _table_columns(conn, table)
            predicate = matchup_predicate(columns)
            selected[table] = [
                dict(row)
                for row in conn.execute(text(f"SELECT * FROM {table} WHERE {predicate} ORDER BY id")).mappings()
            ]
    if unit in {"standings", "all"}:
        selected["team_standings_daily"] = [
            dict(row)
            for row in conn.execute(
                text("SELECT * FROM team_standings_daily WHERE team_code IN ('EA', 'WE') ORDER BY id")
            ).mappings()
        ]
    if unit in {"rankings", "all"}:
        statement = text(
            "SELECT * FROM stat_rankings WHERE team_id IN ('EA', 'WE') OR entity_id IN :placeholders ORDER BY id"
        ).bindparams(bindparam("placeholders", expanding=True))
        selected["stat_rankings"] = [
            dict(row)
            for row in conn.execute(statement, {"placeholders": [str(pid) for pid in placeholder_ids]}).mappings()
        ]
    return selected


def _write_backup(table: str, rows: list[dict[str, Any]], stamp: str) -> dict[str, Any]:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    path = BACKUP_DIR / f"{table}_allstar_b5_{stamp}.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return {
        "table": table,
        "csv": str(path),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "rows": len(rows),
        "ids": [int(row["id"]) for row in rows],
    }


def _delete(conn: Connection, table: str, row: dict[str, Any]) -> int:
    guards = {column: row[column] for column in ("team_code", "team_id") if column in row}
    clause = " AND ".join(f"{column} IS NOT DISTINCT FROM :{column}" for column in guards)
    statement = f"DELETE FROM {table} WHERE id = :row_id" + (f" AND {clause}" if guards else "")
    return int(conn.execute(text(statement), {"row_id": row["id"], **guards}).rowcount)


def verify(engine: Engine, placeholder_ids: list[int]) -> int:
    """Check on a separate connection that nothing selected remains."""
    with engine.connect() as conn:
        remaining = select_rows(conn, "all", placeholder_ids)
    problems = {table: len(rows) for table, rows in remaining.items() if rows}
    for table, count in problems.items():
        print(f"  VERIFY {table}: {count} row(s) left")
    print(f"verify: {len(problems)} table(s) with leftovers")
    return 0 if not problems else 1


def rollback(engine: Engine, manifest_path: Path) -> int:
    """Re-insert the rows recorded in a manifest."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    with engine.connect() as conn, conn.begin():
        for entry in manifest["tables"]:
            table = entry["table"]
            known = set(_table_columns(conn, table))
            with Path(entry["csv"]).open(encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            for row in rows:
                values = {column: (None if value == "" else value) for column, value in row.items() if column in known}
                columns = list(values)
                conn.execute(
                    text(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(':' + c for c in columns)})"),
                    values,
                )
            print(f"restored {table}: {len(rows)} row(s)")
    return 0


def apply_selection(conn: Connection, selected: dict[str, list[dict[str, Any]]], stamp: str) -> tuple[int, Path]:
    """Back up, then delete the selection in one transaction.

    Returns:
        Tuple of (rows deleted, manifest path).

    """
    manifest: dict[str, Any] = {"unit": "B5", "stamp": stamp, "tables": []}
    for table, rows in selected.items():
        if rows:
            manifest["tables"].append(_write_backup(table, rows, stamp))
    conn.commit()
    deleted = 0
    with conn.begin():
        for table, rows in selected.items():
            for row in rows:
                count = _delete(conn, table, row)
                if count != 1:
                    msg = f"guard failed for {table} id={row['id']}: rowcount={count}"
                    raise RuntimeError(msg)
                deleted += count
    manifest_path = BACKUP_DIR / f"allstar_b5_manifest_{stamp}.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    return deleted, manifest_path


def main(argv: list[str] | None = None) -> int:
    """Run the cleanup.

    Args:
        argv: Command-line arguments.

    Returns:
        Process exit code; 3 when the write guard denies ``--apply``.

    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--unit", choices=["all", "matchup", "standings", "rankings"], default="all")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--rollback", type=Path, default=None, metavar="MANIFEST")
    parser.add_argument("--database-url", default=None)
    args = parser.parse_args(argv)

    if args.apply and os.getenv(GUARD_ENV) != "1":
        print(f"Refusing --apply: set {GUARD_ENV}=1 to write.", file=sys.stderr)
        return 3
    if args.database_url is None:
        load_project_env()
    url = args.database_url or os.getenv("DATABASE_URL")
    if not url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(url, connect_args={"connect_timeout": 10})
    try:
        if args.rollback is not None:
            return rollback(engine, args.rollback)
        placeholder_ids = placeholder_ids_from_plan()
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        with engine.connect() as conn:
            selected = select_rows(conn, args.unit, placeholder_ids)
            total = sum(len(rows) for rows in selected.values())
            print(f"selected rows: {total}")
            for table, rows in selected.items():
                print(f"  {table}: {len(rows)}")
            if not args.apply:
                print("dry run: nothing written")
                return 0
            deleted, manifest_path = apply_selection(conn, selected, stamp)
            print(f"applied: {deleted} row(s); manifest: {manifest_path}")
        return verify(engine, placeholder_ids)
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
