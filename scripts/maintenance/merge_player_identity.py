"""Merge one reviewed duplicate player identity (legacy -> modern) with value preservation.

``merge_duplicate_players`` is the *batch* tool: it only touches audit-clean
pairs and skips any pair whose rows collide on a unique key. A reviewed pair
(identity proven by overlapping appearances, see
``Docs/references/PLAYER_REGISTRY_INTEGRITY_AUDIT_20261207.md`` §15) can still
collide on every season row, and then skipping whole would either lose the
legacy values or leave references behind. This tool performs that one pair.

Semantics:

- Non-colliding references are re-pointed to the modern id.
- Colliding rows are merged into the modern row column by column, then the
  legacy row is deleted:
  - a NULL modern value is filled from legacy;
  - a zero decision column (wins/losses/saves/holds) takes a non-zero legacy
    value (the audit showed decision aggregation is not trustworthy);
  - for ``player_season_pitching``, counting columns prefer the side that
    matches the game-level sum, keep modern when legacy is a partial snapshot,
    and otherwise preserve the legacy (official profile) value.
- ``players.player_basic_id`` registry rows are merged the same way and the
  legacy registry row is deleted.
- ``rag_chunks`` is deliberately out of scope: chunk identity has its own
  lifecycle contract (``PLAYER_IDENTITY_CONTRACT.md`` §6).
- ``--apply`` requires ``KBO_ALLOW_PLAYER_MERGE=1`` and writes a rollback
  manifest (legacy rows in full, modern before/after values) inside the
  transaction before it commits.

Read-only by default.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import Connection, create_engine, text


@dataclass(frozen=True)
class TableSpec:
    """One table that references a player, and how its rows are identified.

    ``key_columns`` are the non-player columns of the table's unique key. An
    empty tuple with ``unique=True`` means the player column alone is unique
    (one registry row per player).
    """

    table: str
    player_column: str
    key_columns: tuple[str, ...]
    unique: bool = True


TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec("game_batting_stats", "player_id", ("game_id", "appearance_seq")),
    TableSpec("game_pitching_stats", "player_id", ("game_id", "appearance_seq")),
    TableSpec("player_game_batting", "player_id", ("game_id",)),
    TableSpec("player_game_pitching", "player_id", ("game_id",)),
    TableSpec("player_season_batting", "player_id", ("season", "league", "level")),
    TableSpec("player_season_pitching", "player_id", ("season", "league", "level")),
    TableSpec("game_lineups", "player_id", (), unique=False),
    # ``player_identities.player_id`` references ``players.id``, not
    # ``player_basic.player_id`` (FK-verified) -- it is out of scope here, and
    # the batch merge tool's inclusion of it is a latent bug.
    TableSpec(
        "matchup_pitcher_team_split",
        "player_id",
        ("season_year", "league_type_code", "team_code", "opponent_team_code"),
    ),
    TableSpec("players", "player_basic_id", ()),
)

#: Columns whose per-game values are season-cumulative snapshots, not decisions.
DECISION_COLUMNS = frozenset({"wins", "losses", "saves", "holds"})

#: Season pitching columns compared against the game-level sum before choosing a side.
SEASON_COUNTING_COLUMNS = frozenset(
    {
        "games",
        "innings_outs",
        "hits_allowed",
        "runs_allowed",
        "earned_runs",
        "home_runs_allowed",
        "walks_allowed",
        "strikeouts",
        "hit_batters",
        "tbf",
    }
)

_GAME_SUM_SQL = """
SELECT sum(innings_outs), sum(hits_allowed), sum(runs_allowed), sum(earned_runs),
       sum(home_runs_allowed), sum(walks_allowed), sum(strikeouts), sum(hit_batters),
       sum(batters_faced), count(*)
FROM player_game_pitching WHERE player_id = :modern AND substr(game_id, 1, 4) = :season
"""

#: legacy innings must be at least this share of modern to count as a full snapshot.
_PARTIAL_RATIO = 0.8

_ROW_METADATA_COLUMNS = frozenset({"id", "created_at", "updated_at"})


def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime | bytes):
        return str(value)
    return value


def _row_payload(row: dict[str, Any]) -> str:
    return json.dumps({key: _jsonable(value) for key, value in row.items()}, ensure_ascii=False, default=str)


def _season_sums(conn: Connection, modern_id: int, season: int) -> dict[str, int]:
    """Game-level totals under the modern id for one season (only meaningful columns)."""
    row = conn.execute(text(_GAME_SUM_SQL), {"modern": modern_id, "season": str(season)}).fetchone()
    if row is None:
        return {}
    columns = (
        "innings_outs",
        "hits_allowed",
        "runs_allowed",
        "earned_runs",
        "home_runs_allowed",
        "walks_allowed",
        "strikeouts",
        "hit_batters",
        "tbf",
    )
    return {column: value for column, value in zip(columns, row, strict=False) if value is not None}


def _legacy_is_partial(legacy: dict[str, Any], modern: dict[str, Any]) -> bool:
    legacy_outs = legacy.get("innings_outs")
    modern_outs = modern.get("innings_outs")
    if legacy_outs is None or not modern_outs:
        return False
    return legacy_outs < _PARTIAL_RATIO * modern_outs


def choose_collision_value(
    table: str,
    column: str,
    legacy_value: Any,
    modern_value: Any,
    *,
    sums: dict[str, int],
    legacy_partial: bool,
) -> Any:
    """Pick the value for one colliding column; returns ``modern_value`` to keep it."""
    if legacy_value is None:
        return modern_value
    if modern_value is None:
        return legacy_value
    if column in DECISION_COLUMNS and modern_value == 0 and legacy_value != 0:
        return legacy_value
    if table == "player_season_pitching" and column in SEASON_COUNTING_COLUMNS:
        game_sum = sums.get(column)
        if game_sum not in (None, 0):
            if modern_value == game_sum and legacy_value != game_sum:
                return modern_value
            if legacy_value == game_sum and modern_value != game_sum:
                return legacy_value
        if legacy_partial:
            return modern_value
        return legacy_value
    return modern_value


def _fetch_row(conn: Connection, table: str, row_id: int) -> dict[str, Any]:
    row = conn.execute(text(f"SELECT * FROM {table} WHERE id = :id"), {"id": row_id}).mappings().first()
    if row is None:  # pragma: no cover - defensive
        message = f"row {row_id} disappeared from {table}"
        raise RuntimeError(message)
    return dict(row)


def _collision_pairs(conn: Connection, spec: TableSpec, legacy_id: int, modern_id: int) -> list[tuple[int, int]]:
    """Return ``(legacy_row_id, modern_row_id)`` for rows sharing a unique key."""
    if not spec.unique:
        return []
    join = " AND ".join(f"M.{column} = L.{column}" for column in spec.key_columns)
    on = f"M.{spec.player_column} = :modern" + (f" AND {join}" if join else "")
    rows = conn.execute(
        text(
            f"SELECT L.id, M.id FROM {spec.table} L JOIN {spec.table} M ON {on} "
            f"WHERE L.{spec.player_column} = :legacy ORDER BY L.id"
        ),
        {"legacy": legacy_id, "modern": modern_id},
    ).fetchall()
    return [(int(row[0]), int(row[1])) for row in rows]


def _plan_table(conn: Connection, spec: TableSpec, legacy_id: int, modern_id: int) -> dict[str, Any]:
    collisions = _collision_pairs(conn, spec, legacy_id, modern_id)
    legacy_ids = [
        int(row[0])
        for row in conn.execute(
            text(f"SELECT id FROM {spec.table} WHERE {spec.player_column} = :legacy ORDER BY id"),
            {"legacy": legacy_id},
        )
    ]
    collision_legacy_ids = {pair[0] for pair in collisions}
    return {
        "spec": spec,
        "legacy_ids": legacy_ids,
        "collisions": collisions,
        "repoint_ids": [row_id for row_id in legacy_ids if row_id not in collision_legacy_ids],
    }


def _plan_collision(
    conn: Connection, spec: TableSpec, legacy_row_id: int, modern_row_id: int
) -> list[tuple[str, Any, Any]]:
    """Return ``(column, before, after)`` for the values the modern row inherits."""
    legacy = _fetch_row(conn, spec.table, legacy_row_id)
    modern = _fetch_row(conn, spec.table, modern_row_id)
    sums: dict[str, int] = {}
    if spec.table == "player_season_pitching":
        season = modern.get("season")
        if season is not None and modern.get("player_id") is not None:
            sums = _season_sums(conn, int(modern["player_id"]), int(season))
    legacy_partial = _legacy_is_partial(legacy, modern)
    updates: list[tuple[str, Any, Any]] = []
    for column in legacy:
        if column in _ROW_METADATA_COLUMNS or column == spec.player_column or column in spec.key_columns:
            continue
        before = modern.get(column)
        after = choose_collision_value(
            spec.table, column, legacy.get(column), before, sums=sums, legacy_partial=legacy_partial
        )
        if after != before:
            updates.append((column, before, after))
    return updates


def _apply_collision(
    conn: Connection, spec: TableSpec, modern_row_id: int, updates: list[tuple[str, Any, Any]]
) -> None:
    if not updates:
        return
    values = {column: after for column, _before, after in updates}
    assignments = ", ".join(f"{column} = :{column}" for column in values)
    conn.execute(
        text(f"UPDATE {spec.table} SET {assignments} WHERE id = :id"),
        {**values, "id": modern_row_id},
    )


def _write_backup(
    output_dir: Path,
    stamp: str,
    basics: list[dict[str, Any]],
    legacy_rows: list[tuple[str, dict[str, Any]]],
    modern_updates: list[tuple[str, int, str, Any, Any]],
) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    basics_path = output_dir / f"player_identity_merge_{stamp}_basics.csv"
    with basics_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["player_id", "name", "birth_date", "position", "team", "action"])
        writer.writeheader()
        writer.writerows(basics)
    legacy_path = output_dir / f"player_identity_merge_{stamp}_legacy_rows.csv"
    with legacy_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["table", "row_id", "row_json"])
        for table, row in legacy_rows:
            writer.writerow([table, row.get("id", row.get("player_id")), _row_payload(row)])
    updates_path = output_dir / f"player_identity_merge_{stamp}_modern_updates.csv"
    with updates_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["table", "row_id", "column", "before", "after"])
        for table, row_id, column, before, after in modern_updates:
            writer.writerow([table, row_id, column, before, after])
    return basics_path


def _process_table(
    conn: Connection,
    spec: TableSpec,
    legacy_id: int,
    modern_id: int,
    *,
    apply: bool,
    report: dict[str, Any],
) -> None:
    """Re-point or value-merge one table's legacy rows into the modern identity."""
    plan = _plan_table(conn, spec, legacy_id, modern_id)
    counts = {
        "legacy": len(plan["legacy_ids"]),
        "repointed": len(plan["repoint_ids"]),
        "collisions": len(plan["collisions"]),
    }
    if apply:
        for row_id in plan["repoint_ids"]:
            conn.execute(
                text(f"UPDATE {spec.table} SET {spec.player_column} = :modern WHERE id = :id"),
                {"modern": modern_id, "id": row_id},
            )
    for legacy_row_id, modern_row_id in plan["collisions"]:
        updates = _plan_collision(conn, spec, legacy_row_id, modern_row_id)
        counts["columns_preserved"] = counts.get("columns_preserved", 0) + len(updates)
        report["modern_updates"].extend(
            (spec.table, modern_row_id, column, before, after) for column, before, after in updates
        )
        if apply:
            _apply_collision(conn, spec, modern_row_id, updates)
            report["legacy_rows"].append((spec.table, _fetch_row(conn, spec.table, legacy_row_id)))
            conn.execute(text(f"DELETE FROM {spec.table} WHERE id = :id"), {"id": legacy_row_id})
    report["tables"][spec.table] = counts


def _execute(
    conn: Connection,
    specs: tuple[TableSpec, ...],
    legacy_id: int,
    modern_id: int,
    *,
    apply: bool,
    set_position: str | None,
) -> dict[str, Any]:
    report: dict[str, Any] = {"tables": {}, "modern_updates": [], "legacy_rows": [], "position": None}
    for spec in specs:
        _process_table(conn, spec, legacy_id, modern_id, apply=apply, report=report)

    modern_basic = (
        conn.execute(
            text("SELECT player_id, name, birth_date, position, team FROM player_basic WHERE player_id = :id"),
            {"id": modern_id},
        )
        .mappings()
        .first()
    )
    legacy_basic = (
        conn.execute(
            text("SELECT player_id, name, birth_date, position, team FROM player_basic WHERE player_id = :id"),
            {"id": legacy_id},
        )
        .mappings()
        .first()
    )
    if modern_basic is None:
        message = f"modern player {modern_id} does not exist"
        raise RuntimeError(message)
    report["legacy_basic"] = dict(legacy_basic) if legacy_basic is not None else None
    report["modern_basic"] = dict(modern_basic)
    report["already_merged"] = legacy_basic is None and not any(c["legacy"] for c in report["tables"].values())
    if apply:
        if legacy_basic is not None:
            report["legacy_rows"].append(("player_basic", dict(legacy_basic)))
            conn.execute(text("DELETE FROM player_basic WHERE player_id = :id"), {"id": legacy_id})
        if set_position:
            before = modern_basic["position"]
            if before != set_position:
                conn.execute(
                    text("UPDATE player_basic SET position = :position WHERE player_id = :id"),
                    {"position": set_position, "id": modern_id},
                )
                report["position"] = (before, set_position)
    return report


def _verify(conn: Connection, specs: tuple[TableSpec, ...], legacy_id: int, modern_id: int) -> dict[str, int]:
    """Assert the merge landed; return post-merge modern counts for every table."""
    counts: dict[str, int] = {}
    for spec in specs:
        remaining = conn.execute(
            text(f"SELECT count(*) FROM {spec.table} WHERE {spec.player_column} = :legacy"), {"legacy": legacy_id}
        ).scalar_one()
        if remaining:
            message = f"{remaining} row(s) still reference {legacy_id} in {spec.table}"
            raise RuntimeError(message)
        counts[spec.table] = int(
            conn.execute(
                text(f"SELECT count(*) FROM {spec.table} WHERE {spec.player_column} = :modern"),
                {"modern": modern_id},
            ).scalar_one()
        )
    basic = conn.execute(
        text("SELECT count(*) FROM player_basic WHERE player_id IN (:legacy, :modern)"),
        {"legacy": legacy_id, "modern": modern_id},
    ).scalar_one()
    if basic != 1:
        message = f"expected exactly one surviving player_basic row, found {basic}"
        raise RuntimeError(message)
    return counts


def main(argv: list[str] | None = None) -> int:
    """Plan (default) or apply one reviewed legacy -> modern identity merge."""
    parser = argparse.ArgumentParser(description="Merge one reviewed duplicate player identity")
    parser.add_argument("--legacy-id", type=int, required=True)
    parser.add_argument("--modern-id", type=int, required=True)
    parser.add_argument("--database-url", default=None)
    parser.add_argument("--apply", action="store_true", help="Write the merge (default is a dry run)")
    parser.add_argument("--output-dir", default="data/repair_backups")
    parser.add_argument("--set-position", default=None, help="Correct the modern position in the same transaction")
    args = parser.parse_args(argv)

    if args.legacy_id == args.modern_id:
        parser.error("legacy and modern ids must differ")
    if args.apply and os.getenv("KBO_ALLOW_PLAYER_MERGE") != "1":
        print("Refusing --apply: set KBO_ALLOW_PLAYER_MERGE=1 to merge player identities.", file=sys.stderr)
        return 3
    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(database_url)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    with engine.begin() as conn:
        report = _execute(
            conn, TABLE_SPECS, args.legacy_id, args.modern_id, apply=args.apply, set_position=args.set_position
        )
        if not args.apply:
            print(json.dumps({"dry_run": True, **report, "tables": dict(report["tables"])}, indent=2, default=str))
            print("[DRY-RUN] no changes written. Re-run with --apply to merge.")
            return 0
        counts = _verify(conn, TABLE_SPECS, args.legacy_id, args.modern_id)
        basics = [
            {**(report["legacy_basic"] or {}), "action": "deleted"},
            {**report["modern_basic"], "action": "kept"},
        ]
        _write_backup(Path(args.output_dir), stamp, basics, report["legacy_rows"], report["modern_updates"])
        print(
            json.dumps(
                {
                    "apply": True,
                    "tables": report["tables"],
                    "modern_counts_after": counts,
                    "columns_preserved": len(report["modern_updates"]),
                    "position": report["position"],
                },
                indent=2,
                default=str,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
