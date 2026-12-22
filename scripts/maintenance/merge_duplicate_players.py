"""Merge duplicate player identities (legacy <10000 -> modern >=50000).

For every *clean* pair (exactly one legacy id + one modern id sharing a name,
with no contradicting birth-date/position evidence -- see
``audit_player_duplicates``), re-point all references from the legacy id to
the modern canonical id, then drop the legacy stub.

Safety contract (hardened 2026-12-07 after the player-registry audit):

- A pair whose legacy and modern ids collide on any unique key (same
  game/season row on both sides) is **skipped whole**: colliding rows are
  never dropped and never partially re-pointed.
- A pair whose legacy ``players`` row still carries ``player_identities`` rows
  is **skipped whole** so identity history is never orphaned or deleted.
- ``--apply`` requires ``KBO_ALLOW_PLAYER_MERGE=1`` in the environment and
  writes a rollback backup (legacy basics + legacy players + per-row repoint
  manifest) under the output directory before the transaction commits.

Read-only by default (``--dry-run``); pass ``--apply`` to write. Limit with
``--limit N`` to process only the first N pairs (useful for a smoke test).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import bindparam, create_engine, inspect, text
from sqlalchemy.engine.reflection import Inspector

from scripts.maintenance.audit_player_duplicates import audit_player_duplicates

# Existing dict kept for backward compatibility with regression tests.
TABLES: dict[str, list[str]] = {
    "player_game_batting": ["game_id"],
    "player_game_pitching": ["game_id"],
    "player_season_batting": ["season", "league", "level", "team_code"],
    "player_season_pitching": ["season", "league", "level", "team_code"],
    "game_batting_stats": ["game_id", "appearance_seq"],
    "game_pitching_stats": ["game_id", "appearance_seq"],
    "game_lineups": [],
    "matchup_pitcher_team_split": ["season_year", "league_type_code", "team_code", "opponent_team_code"],
    "external_season_stats": [],
    "game_play_by_play": [],
    "game_summary": ["game_id", "summary_type"],
    "player_movements": ["movement_date", "team_code", "player_name", "section"],
    # player_identities is NOT here: its player_id references players.id
    # (players.player_basic_id -> player_basic), so re-pointing it with a
    # player_basic id would violate the FK or attach another person's aliases.
}

#: Tables whose FK column pointing to player_basic.player_id is not ``player_id``.
PLAYER_COLUMN_OVERRIDES: dict[str, str] = {
    "player_movements": "player_basic_id",
}

#: The registry table the legacy rows live in. The merge deletes its row itself,
#: so it is never treated as a plain re-point target.
PLAYER_BASIC_TABLE = "player_basic"
MERGE_MANAGED_TABLES: frozenset[str] = frozenset({"players"})


def _unique_key_columns(inspector: Inspector, table: str, column: str) -> list[str]:
    """Return the other columns of a key that ``column`` participates in.

    A re-point moves a row from the legacy player to the modern one. When both
    sides already hold a row with the same key, the update would violate the
    constraint, so the caller has to know the key to detect the collision. The
    primary key wins over a secondary unique constraint, and an empty list
    means no key includes the column -- nothing can collide.

    Args:
        inspector: Inspector for the live database.
        table: Table being re-pointed.
        column: The player-reference column.

    Returns:
        The remaining key columns, or an empty list.

    """
    primary = inspector.get_pk_constraint(table).get("constrained_columns") or []
    if column in primary:
        return [c for c in primary if c != column]
    for unique in inspector.get_unique_constraints(table):
        columns = unique.get("column_names") or []
        if column in columns:
            return [c for c in columns if c != column]
    return []


def _active_table_specs(conn) -> list[tuple[str, str, list[str]]]:
    """Return ``(table, player_col, key_cols)`` for every reference to player_basic.

    The curated ``TABLES`` entries come first -- they carry hand-checked
    collision keys -- and the live foreign-key catalog fills in whatever they do
    not name. A hardcoded list misses a new table silently, and the merge then
    fails on the delete or leaves rows pointing at a deleted stub.
    """
    inspector = inspect(conn)
    existing_tables = set(inspector.get_table_names())
    specs: list[tuple[str, str, list[str]]] = []
    covered: set[tuple[str, str]] = set()
    for table, key_cols in TABLES.items():
        if table not in existing_tables:
            continue
        col_names = {col["name"] for col in inspector.get_columns(table)}
        player_col = PLAYER_COLUMN_OVERRIDES.get(table, "player_id")
        if player_col not in col_names:
            continue
        specs.append((table, player_col, [k for k in key_cols if k in col_names]))
        covered.add((table, player_col))
    for table in sorted(existing_tables - MERGE_MANAGED_TABLES):
        for foreign_key in inspector.get_foreign_keys(table):
            if foreign_key.get("referred_table") != PLAYER_BASIC_TABLE:
                continue
            for player_col in foreign_key.get("constrained_columns") or ():
                if (table, player_col) in covered:
                    continue
                specs.append((table, player_col, _unique_key_columns(inspector, table, player_col)))
                covered.add((table, player_col))
    return specs


def _legacy_has_identities(conn, legacy_id: int, existing_tables: set[str]) -> bool:
    """Return True when the legacy players row still carries player_identities rows."""
    if "players" not in existing_tables or "player_identities" not in existing_tables:
        return False
    cnt = conn.execute(
        text(
            "SELECT COUNT(*) FROM player_identities pi "
            "JOIN players p ON p.id = pi.player_id "
            "WHERE p.player_basic_id = :legacy"
        ),
        {"legacy": legacy_id},
    ).scalar_one()
    return int(cnt) > 0


def _plan_pair(
    conn,
    legacy_id: int,
    modern_id: int,
    specs: list[tuple[str, str, list[str]]] | None = None,
) -> tuple[list[tuple[str, str, list[int], list[int]]], dict[str, int], int]:
    """Compute the repoint plan for one pair without writing anything."""
    active_specs = specs if specs is not None else _active_table_specs(conn)
    plan: list[tuple[str, str, list[int], list[int]]] = []
    counts: dict[str, int] = {}
    collisions_total = 0
    for table, player_col, key_cols in active_specs:
        if key_cols:
            join = " AND ".join(f"M.{k} = L.{k}" for k in key_cols)
            collision_sql = (
                f"SELECT L.id FROM {table} L "
                f"JOIN {table} M ON M.{player_col} = :modern AND {join} "
                f"WHERE L.{player_col} = :legacy"
            )
            collision_ids = [
                r[0] for r in conn.execute(text(collision_sql), {"modern": modern_id, "legacy": legacy_id})
            ]
            repoint_sql = f"SELECT id FROM {table} WHERE {player_col} = :legacy"
            all_ids = [r[0] for r in conn.execute(text(repoint_sql), {"legacy": legacy_id})]
            repoint_ids = [i for i in all_ids if i not in set(collision_ids)]
        else:
            repoint_sql = f"SELECT id FROM {table} WHERE {player_col} = :legacy"
            repoint_ids = [r[0] for r in conn.execute(text(repoint_sql), {"legacy": legacy_id})]
            collision_ids = []
        plan.append((table, player_col, repoint_ids, collision_ids))
        counts[table] = counts.get(table, 0) + len(repoint_ids)
        counts[f"{table}__collisions"] = counts.get(f"{table}__collisions", 0) + len(collision_ids)
        collisions_total += len(collision_ids)
    return plan, counts, collisions_total


def _merge_one_pair(
    conn,
    legacy_id: int,
    modern_id: int,
    apply: bool,
    specs: list[tuple[str, str, list[str]]] | None = None,
    existing_tables: set[str] | None = None,
) -> tuple[dict[str, int], list[tuple[str, str, int, int, int]]]:
    """Merge one pair, or skip it whole when any unique-key collision or identity link exists.

    Returns ``(counts, backup_rows)`` where backup rows are
    ``(table, player_col, row_id, legacy_id, modern_id)`` for every re-pointed
    row, so an apply can be rolled back from the manifest without a database dump.
    """
    tables_set = existing_tables if existing_tables is not None else set(inspect(conn).get_table_names())
    plan, counts, collisions_total = _plan_pair(conn, legacy_id, modern_id, specs=specs)
    if _legacy_has_identities(conn, legacy_id, tables_set):
        counts["pairs_skipped_has_identities"] = 1
        if apply:
            zeroed = {key: (value if key.endswith("__collisions") else 0) for key, value in counts.items()}
            zeroed["pairs_skipped_has_identities"] = 1
            return zeroed, []
        return counts, []
    if collisions_total:
        counts["pairs_skipped_collision"] = 1
        if apply:
            zeroed = {key: (value if key.endswith("__collisions") else 0) for key, value in counts.items()}
            zeroed["pairs_skipped_collision"] = 1
            return zeroed, []
        return counts, []
    backup_rows: list[tuple[str, str, int, int, int]] = []
    if apply:
        for table, player_col, repoint_ids, _collision_ids in plan:
            if repoint_ids:
                conn.execute(
                    text(f"UPDATE {table} SET {player_col} = :modern WHERE id IN :ids").bindparams(
                        bindparam("ids", expanding=True)
                    ),
                    {"modern": modern_id, "ids": repoint_ids},
                )
                backup_rows.extend((table, player_col, row_id, legacy_id, modern_id) for row_id in repoint_ids)
    return counts, backup_rows


def main(argv: list[str] | None = None) -> int:
    """Compute (dry-run) or apply (--apply) the legacy->modern player merge."""
    parser = argparse.ArgumentParser(description="Merge duplicate player identities (legacy->modern)")
    parser.add_argument("--database-url", default=None, help="Local SQLite URL or PostgreSQL URL")
    parser.add_argument("--apply", action="store_true", help="Apply the merge (default is dry-run)")
    parser.add_argument("--limit", type=int, default=None, help="Process only the first N clean pairs")
    parser.add_argument("--output-dir", default="data/audit")
    args = parser.parse_args(argv)

    if args.apply and os.getenv("KBO_ALLOW_PLAYER_MERGE") != "1":
        print(
            "Refusing --apply: set KBO_ALLOW_PLAYER_MERGE=1 to merge player identities.",
            file=sys.stderr,
        )
        return 3

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(database_url)
    with engine.connect() as conn:
        report = audit_player_duplicates(conn)
    pairs = report["clean_pairs"]
    if args.limit:
        pairs = pairs[: args.limit]
    print(f"clean_pairs total={report['clean_pair_count']}, processing={len(pairs)}, apply={args.apply}")

    totals = _execute_pairs(engine, pairs, args.apply, Path(args.output_dir))

    print(json.dumps(totals, ensure_ascii=False, indent=2))
    if not args.apply:
        print("[DRY-RUN] no changes written. Re-run with --apply to apply.")
    else:
        print(f"[APPLY] merged {len(pairs)} pairs; legacy stubs deleted={totals.get('player_basic_deleted', 0)}")
    return 0


def _execute_pairs(engine, pairs: list[dict], apply: bool, output_dir: Path) -> dict[str, int]:
    """Run every pair inside one transaction; write the backup before commit."""
    totals: dict[str, int] = {}
    merged_legacy_ids: list[int] = []
    backup_rows: list[tuple[str, str, int, int, int]] = []
    with engine.begin() as conn:
        existing_tables = set(inspect(conn).get_table_names())
        specs = _active_table_specs(conn)
        legacy_basics: list[dict] = []
        legacy_players: list[dict] = []
        if apply and pairs:
            legacy_ids = [p["legacy_id"] for p in pairs]
            legacy_basics = [
                dict(r)
                for r in conn.execute(
                    text(
                        "SELECT player_id, name, birth_date, position, team FROM player_basic WHERE player_id IN :ids"
                    ).bindparams(bindparam("ids", expanding=True)),
                    {"ids": legacy_ids},
                )
                .mappings()
                .all()
            ]
            if "players" in existing_tables:
                legacy_players = [
                    dict(r)
                    for r in conn.execute(
                        text("SELECT * FROM players WHERE player_basic_id IN :ids").bindparams(
                            bindparam("ids", expanding=True)
                        ),
                        {"ids": legacy_ids},
                    )
                    .mappings()
                    .all()
                ]
        for pair in pairs:
            counts, rows_backup = _merge_one_pair(
                conn,
                pair["legacy_id"],
                pair["modern_id"],
                apply=apply,
                specs=specs,
                existing_tables=existing_tables,
            )
            backup_rows.extend(rows_backup)
            if not counts.get("pairs_skipped_collision") and not counts.get("pairs_skipped_has_identities"):
                merged_legacy_ids.append(pair["legacy_id"])
            for k, v in counts.items():
                totals[k] = totals.get(k, 0) + v
        if apply and merged_legacy_ids:
            # Delete players registry rows first: players.player_basic_id has ondelete=RESTRICT.
            if "players" in existing_tables:
                deleted_players = conn.execute(
                    text("DELETE FROM players WHERE player_basic_id IN :ids").bindparams(
                        bindparam("ids", expanding=True)
                    ),
                    {"ids": merged_legacy_ids},
                )
                totals["players_deleted"] = deleted_players.rowcount
            deleted = conn.execute(
                text("DELETE FROM player_basic WHERE player_id IN :ids").bindparams(bindparam("ids", expanding=True)),
                {"ids": merged_legacy_ids},
            )
            totals["player_basic_deleted"] = deleted.rowcount
        if apply:
            merged_set = set(merged_legacy_ids)
            deleted_basics = [b for b in legacy_basics if b["player_id"] in merged_set]
            deleted_players_rows = [p for p in legacy_players if p["player_basic_id"] in merged_set]
            _write_backup(output_dir, deleted_basics, backup_rows, deleted_players_rows)
    return totals


def _write_backup(
    output_dir: Path,
    legacy_basics: list[dict],
    backup_rows: list[tuple[str, str, int, int, int]],
    legacy_players: list[dict] | None = None,
) -> Path:
    """Write the rollback manifest for an applied merge inside the transaction."""
    output_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    basics_path = output_dir / f"player_merge_backup_{stamp}_basics.csv"
    with basics_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["player_id", "name", "birth_date", "position", "team"])
        writer.writeheader()
        writer.writerows(legacy_basics)
    repoints_path = output_dir / f"player_merge_backup_{stamp}_repoints.csv"
    with repoints_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["table", "player_col", "row_id", "legacy_id", "modern_id"])
        writer.writerows(backup_rows)
    if legacy_players:
        players_path = output_dir / f"player_merge_backup_{stamp}_players.json"
        players_path.write_text(json.dumps(legacy_players, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return basics_path


if __name__ == "__main__":
    raise SystemExit(main())
