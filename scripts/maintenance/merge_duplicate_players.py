"""Merge duplicate player identities (legacy <10000 -> modern >=50000).

For every *clean* pair (exactly one legacy id + one modern id sharing a name,
with no contradicting birth-date/position evidence -- see
``audit_player_duplicates``), re-point all references from the legacy id to
the modern canonical id, then drop the legacy stub.

Safety contract (hardened 2026-12-07 after the player-registry audit):

- A pair whose legacy and modern ids collide on any unique key (same
  game/season row on both sides) is **skipped whole**: colliding rows are
  never dropped and never partially re-pointed.
- ``--apply`` requires ``KBO_ALLOW_PLAYER_MERGE=1`` in the environment and
  writes a rollback backup (legacy basics + per-row repoint manifest) under
  the output directory before the transaction commits.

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

from sqlalchemy import bindparam, create_engine, text

from scripts.maintenance.audit_player_duplicates import audit_player_duplicates

TABLES: dict[str, list[str]] = {
    "player_game_batting": ["game_id"],
    "player_game_pitching": ["game_id"],
    "player_season_batting": ["season", "league", "level"],
    "player_season_pitching": ["season", "league", "level"],
    "game_batting_stats": ["game_id", "appearance_seq"],
    "game_pitching_stats": ["game_id", "appearance_seq"],
    "game_lineups": [],
    # player_identities is NOT here: its player_id references players.id
    # (players.player_basic_id -> player_basic), so re-pointing it with a
    # player_basic id would violate the FK or attach another person's aliases.
}


def _plan_pair(
    conn, legacy_id: int, modern_id: int
) -> tuple[list[tuple[str, list[int], list[int]]], dict[str, int], int]:
    """Compute the repoint plan for one pair without writing anything."""
    plan: list[tuple[str, list[int], list[int]]] = []
    counts: dict[str, int] = {}
    collisions_total = 0
    for table, key_cols in TABLES.items():
        if key_cols:
            join = " AND ".join(f"M.{k} = L.{k}" for k in key_cols)
            collision_sql = (
                f"SELECT L.id FROM {table} L "
                f"JOIN {table} M ON M.player_id = :modern AND {join} "
                f"WHERE L.player_id = :legacy"
            )
            collision_ids = [
                r[0] for r in conn.execute(text(collision_sql), {"modern": modern_id, "legacy": legacy_id})
            ]
            repoint_sql = f"SELECT id FROM {table} WHERE player_id = :legacy"
            all_ids = [r[0] for r in conn.execute(text(repoint_sql), {"legacy": legacy_id})]
            repoint_ids = [i for i in all_ids if i not in set(collision_ids)]
        else:
            repoint_sql = f"SELECT id FROM {table} WHERE player_id = :legacy"
            repoint_ids = [r[0] for r in conn.execute(text(repoint_sql), {"legacy": legacy_id})]
            collision_ids = []
        plan.append((table, repoint_ids, collision_ids))
        counts[table] = len(repoint_ids)
        counts[f"{table}__collisions"] = len(collision_ids)
        collisions_total += len(collision_ids)
    return plan, counts, collisions_total


def _merge_one_pair(
    conn, legacy_id: int, modern_id: int, apply: bool
) -> tuple[dict[str, int], list[tuple[str, int, int, int]]]:
    """Merge one pair, or skip it whole when any unique-key collision exists.

    Returns ``(counts, backup_rows)`` where backup rows are
    ``(table, row_id, legacy_id, modern_id)`` for every re-pointed row, so an
    apply can be rolled back from the manifest without a database dump.
    """
    plan, counts, collisions_total = _plan_pair(conn, legacy_id, modern_id)
    if collisions_total:
        counts["pairs_skipped_collision"] = 1
        if apply:
            zeroed = {key: (value if key.endswith("__collisions") else 0) for key, value in counts.items()}
            zeroed["pairs_skipped_collision"] = 1
            return zeroed, []
        return counts, []
    backup_rows: list[tuple[str, int, int, int]] = []
    if apply:
        for table, repoint_ids, _collision_ids in plan:
            if repoint_ids:
                conn.execute(
                    text(f"UPDATE {table} SET player_id = :modern WHERE id IN :ids").bindparams(
                        bindparam("ids", expanding=True)
                    ),
                    {"modern": modern_id, "ids": repoint_ids},
                )
                backup_rows.extend((table, row_id, legacy_id, modern_id) for row_id in repoint_ids)
    return counts, backup_rows


def main(argv: list[str] | None = None) -> int:
    """Compute (dry-run) or apply (--apply) the legacy->modern player merge."""
    parser = argparse.ArgumentParser(description="Merge duplicate player identities (legacy->modern)")
    parser.add_argument("--database-url", default=None, help="Local SQLite URL")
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
    backup_rows: list[tuple[str, int, int, int]] = []
    with engine.begin() as conn:
        legacy_basics: list[dict] = []
        if apply and pairs:
            legacy_basics = [
                dict(r)
                for r in conn.execute(
                    text(
                        "SELECT player_id, name, birth_date, position, team FROM player_basic WHERE player_id IN :ids"
                    ).bindparams(bindparam("ids", expanding=True)),
                    {"ids": [p["legacy_id"] for p in pairs]},
                )
                .mappings()
                .all()
            ]
        for pair in pairs:
            counts, rows_backup = _merge_one_pair(conn, pair["legacy_id"], pair["modern_id"], apply=apply)
            backup_rows.extend(rows_backup)
            if not counts.get("pairs_skipped_collision"):
                merged_legacy_ids.append(pair["legacy_id"])
            for k, v in counts.items():
                totals[k] = totals.get(k, 0) + v
        if apply and merged_legacy_ids:
            deleted = conn.execute(
                text("DELETE FROM player_basic WHERE player_id IN :ids").bindparams(bindparam("ids", expanding=True)),
                {"ids": merged_legacy_ids},
            )
            totals["player_basic_deleted"] = deleted.rowcount
        if apply:
            deleted_basics = [b for b in legacy_basics if b["player_id"] in set(merged_legacy_ids)]
            _write_backup(output_dir, deleted_basics, backup_rows)
    return totals


def _write_backup(output_dir: Path, legacy_basics: list[dict], backup_rows: list[tuple[str, int, int, int]]) -> Path:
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
        writer.writerow(["table", "row_id", "legacy_id", "modern_id"])
        writer.writerows(backup_rows)
    return basics_path


if __name__ == "__main__":
    raise SystemExit(main())
