"""Retire the RAG chunks that belong to all-star-only or pseudo-team season rows.

Why this exists
---------------
Stage B removed the placeholder season rows (``B1``) and the ``EA``/``WE``
pseudo-team rows, and corrected 147 contaminated player-season rows (``B2``/
``B3``). The RAG index still holds chunks keyed to those identities:

* ``{player}_{season}_NA_REGULAR`` for the deleted placeholder rows,
* ``{player}_{season}_EA_REGULAR`` / ``_WE_REGULAR`` for the pseudo teams,
* the stable keys of the 147 corrected rows, which must be re-indexed.

This tool retires the first two groups. Re-indexing is the existing
``build_rag_index`` job, not this script.

Evidence, not hardcoded ids
---------------------------
The placeholder player ids are read from the audit plan
(``data/audit_20261221/allstar_b_row_plan.csv``, the ``B1`` rows), so the
selection follows the identities the audit found. ``--placeholder-ids``
overrides that only for a documented reason. The B1 backup CSV is deliberately
not used: it was written at apply time, after a concurrent identity merge had
already re-keyed some rows to real players.

Lifecycle, not deletion
-----------------------
A chunk is not deleted outright: ``index_status`` walks the shortest path that
``src.services.rag_index_lifecycle.can_transition`` allows, ending at
``DELETED``. A status with no path is reported and left alone.

Safety
------
Dry run is the default. ``--apply`` requires ``KBO_ALLOW_ALLSTAR_RAG_CLEANUP=1``
and exits 3 otherwise. Every selected chunk is backed up as CSV with a SHA-256
manifest, each status step is guarded by id plus the old status, and the result
is verified on a separate connection. ``--rollback`` restores the statuses.

Usage
-----
  python3 -m scripts.maintenance.cleanup_allstar_rag_chunks
  KBO_ALLOW_ALLSTAR_RAG_CLEANUP=1 python3 -m scripts.maintenance.cleanup_allstar_rag_chunks --apply
  python3 -m scripts.maintenance.cleanup_allstar_rag_chunks --rollback data/repair_backups/<manifest>.json

"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from sqlalchemy import bindparam, create_engine, text

from src.config.env_loader import load_project_env
from src.services.rag_index_lifecycle import IndexLifecycleStatus, can_transition

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, Engine

GUARD_ENV = "KBO_ALLOW_ALLSTAR_RAG_CLEANUP"
BACKUP_DIR = Path("data/repair_backups")
PLAN_PATH = Path("data/audit_20261221/allstar_b_row_plan.csv")
SEASON_SOURCES = ("player_season_batting", "player_season_pitching")
TERMINAL_STATUSES = frozenset({"DELETED", "TOMBSTONED", "PURGED"})
TARGET_STATUS = "DELETED"


def lifecycle_path(current: str, target: str = TARGET_STATUS) -> list[str]:
    """Return the shortest allowed transition path from ``current`` to ``target``.

    Args:
        current: Current ``index_status``.
        target: Status to reach.

    Returns:
        The intermediate and final statuses in order, or an empty list when the
        current status is already the target or no path exists. The graph is
        read from :func:`can_transition`, never copied.

    """
    if current == target:
        return []
    states = sorted(status.value for status in IndexLifecycleStatus)
    previous: dict[str, str | None] = {current: None}
    queue = deque([current])
    while queue:
        node = queue.popleft()
        for candidate in states:
            if candidate in previous or not can_transition(node, candidate):
                continue
            previous[candidate] = node
            if candidate == target:
                path = [target]
                node = target
                while previous[node] is not None:
                    node = previous[node]  # type: ignore[assignment]
                    path.append(node)
                return list(reversed(path))[1:]
            queue.append(candidate)
    return []


def placeholder_ids_from_plan(path: Path = PLAN_PATH) -> list[int]:
    """Return the placeholder player ids recorded in the audit plan.

    The B1 backup CSV is not usable for this: it was written at apply time,
    after the concurrent identity merge had already re-keyed some rows to real
    players, so it mixes placeholders with real ids.

    Args:
        path: Plan CSV written from the audit.

    Returns:
        Sorted unique player ids of the ``B1`` rows.

    """
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as handle:
        ids = {
            int(row["player_id"]) for row in csv.DictReader(handle) if row.get("unit") == "B1" and row.get("player_id")
        }
    return sorted(ids)


def select_chunks(conn: Connection, placeholder_ids: list[int]) -> list[dict[str, object]]:
    """Return the chunks keyed to a pseudo team or a placeholder player.

    Args:
        conn: Open connection.
        placeholder_ids: Placeholder player ids to match on the key prefix.

    Returns:
        Rows with ``id``, ``source_table``, ``source_row_id`` and ``index_status``.

    """
    statement = text(
        """SELECT id, source_table, source_row_id, index_status
           FROM rag_chunks
           WHERE source_table IN :sources
             AND left(source_row_id, 3) <> 'id='
             AND (split_part(source_row_id, '_', 3) IN ('EA', 'WE')
                  OR split_part(source_row_id, '_', 1) IN :placeholders)
           ORDER BY source_table, source_row_id, id"""
    ).bindparams(
        bindparam("sources", expanding=True),
        bindparam("placeholders", expanding=True),
    )
    rows = conn.execute(
        statement, {"sources": list(SEASON_SOURCES), "placeholders": [str(pid) for pid in placeholder_ids]}
    )
    return [dict(row) for row in rows.mappings()]


def _write_backup(rows: list[dict[str, object]], stamp: str) -> dict[str, object]:
    """Write the selected chunks as CSV and return a manifest entry."""
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    path = BACKUP_DIR / f"rag_chunks_allstar_b4_{stamp}.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return {
        "table": "rag_chunks",
        "csv": str(path),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "rows": len(rows),
        "ids": [int(row["id"]) for row in rows],
    }


def _step(conn: Connection, row: dict[str, object], target: str) -> int:
    """Move one chunk to ``target``, guarded by its id, key, and current status."""
    result = conn.execute(
        text(
            """UPDATE rag_chunks SET index_status = :target
               WHERE id = :row_id AND source_row_id = :key AND index_status = :current"""
        ),
        {"target": target, "row_id": row["id"], "key": row["source_row_id"], "current": row["index_status"]},
    )
    return int(result.rowcount)


def apply(conn: Connection, rows: list[dict[str, object]]) -> tuple[int, list[str]]:
    """Apply the lifecycle path of every row inside the open transaction.

    Returns:
        Tuple of (rows moved, unreachable descriptions).

    """
    moved = 0
    unreachable: list[str] = []
    for row in rows:
        path = lifecycle_path(str(row["index_status"]))
        if not path:
            if row["index_status"] not in TERMINAL_STATUSES:
                unreachable.append(f"{row['source_row_id']}: no path from {row['index_status']}")
            continue
        current = str(row["index_status"])
        for target in path:
            step_row = {**row, "index_status": current}
            if _step(conn, step_row, target) != 1:
                msg = f"guard failed for rag_chunks id={row['id']} {current}->{target}"
                raise RuntimeError(msg)
            current = target
        moved += 1
    return moved, unreachable


def verify(engine: Engine, keys: list[str]) -> int:
    """Check on a separate connection that every selected key is terminal."""
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT source_row_id, index_status FROM rag_chunks WHERE source_row_id = ANY(:keys)"),
            {"keys": keys},
        ).all()
    remaining = [(key, status) for key, status in rows if status not in TERMINAL_STATUSES]
    for key, status in remaining[:40]:
        print(f"  VERIFY {key}: {status}")
    print(f"verify: {len(rows) - len(remaining)}/{len(rows)} chunk(s) terminal, {len(remaining)} problem(s)")
    return 0 if not remaining else 1


def rollback(engine: Engine, manifest_path: Path) -> int:
    """Restore the ``index_status`` recorded in a manifest."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    with engine.connect() as conn, conn.begin():
        for entry in manifest["tables"]:
            with Path(entry["csv"]).open(encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            for row in rows:
                conn.execute(
                    text("UPDATE rag_chunks SET index_status = :status WHERE id = :row_id"),
                    {"status": row["index_status"], "row_id": int(row["id"])},
                )
            print(f"restored rag_chunks.index_status for {len(rows)} row(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the cleanup.

    Args:
        argv: Command-line arguments.

    Returns:
        Process exit code; 3 when the write guard denies ``--apply``.

    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--placeholder-ids", default=None, help="Comma separated override of the plan-derived ids")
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
        placeholder_ids = (
            [int(item) for item in args.placeholder_ids.split(",") if item.strip()]
            if args.placeholder_ids
            else placeholder_ids_from_plan()
        )
        if not placeholder_ids:
            print("no placeholder ids found (plan missing); pass --placeholder-ids", file=sys.stderr)
            return 2
        print(f"placeholder ids: {placeholder_ids}")
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        with engine.connect() as conn:
            rows = select_chunks(conn, placeholder_ids)
            print(f"selected chunks: {len(rows)}")
            for row in rows[:10]:
                print(f"  {row['source_table']} id={row['id']} key={row['source_row_id']} status={row['index_status']}")
            if not args.apply:
                print("dry run: nothing written")
                return 0
            manifest: dict[str, object] = {"unit": "B4a", "stamp": stamp, "tables": [_write_backup(rows, stamp)]}
            conn.commit()
            with conn.begin():
                moved, unreachable = apply(conn, rows)
            manifest_path = BACKUP_DIR / f"allstar_b4_manifest_{stamp}.json"
            manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
            print(f"applied: {moved} chunk(s); manifest: {manifest_path}")
            for item in unreachable:
                print(f"  UNREACHABLE {item}")
        return verify(engine, sorted({str(row["source_row_id"]) for row in rows}))
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
