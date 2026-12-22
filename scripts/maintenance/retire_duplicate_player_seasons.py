"""Retire duplicate player-season rows that share one identity.

Why this exists
---------------
``audit_multi_row_player_seasons`` ranks the rows of one
``(player, season, normalized team)`` group and marks the losers of an identical
group ``RETIRE_DUPLICATE``. This tool deletes exactly those losers -- and only
after proving that the group still classifies the same way and that nothing
depends on the row being deleted.

What "retire" means
-------------------
The season tables have no status column, so a retire is a ``DELETE``. No table in
the repository has a foreign key to ``player_season_pitching.id`` or
``player_season_batting.id``; the one identity-shaped reference is
``rag_chunks.source_row_id``.

RAG integrity rule
------------------
``rag_chunks.source_row_id`` is a stable identity string
(``{player_id}_{season}_{team_code or 'NA'}_{league}``), not the row id. A chunk
therefore stays valid while *any* row of the group still produces the same key.
A loser is refused when
* an ACTIVE chunk is keyed to the legacy ``id=<row_id>`` form, or
* an ACTIVE chunk is keyed to the loser's identity and no surviving row of the
  group produces that same identity.

Safety
------
The dry run is the default. ``--apply`` requires
``KBO_ALLOW_SEASON_ROW_RETIRE=1`` and exits with code 3 otherwise. The group is
re-audited inside the write transaction, the full rows are backed up as CSV, and
a plan that changed since the dry run aborts the write.

Usage
-----
  python3 -m scripts.maintenance.retire_duplicate_player_seasons
  KBO_ALLOW_SEASON_ROW_RETIRE=1 python3 -m scripts.maintenance.retire_duplicate_player_seasons --apply
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from sqlalchemy import create_engine, text

from scripts.maintenance.audit_multi_row_player_seasons import (
    ACTION_RETIRE,
    TABLE,
    AuditRow,
    SeasonRow,
    build_audit,
    load_season_rows,
)
from src.constants import KST

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

GUARD_ENV = "KBO_ALLOW_SEASON_ROW_RETIRE"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
LEAGUE = "REGULAR"


@dataclass(frozen=True)
class RetireSkip:
    """One loser that will not be retired, with the reason."""

    domain: str
    player_id: int
    season: int
    row_id: int
    reason: str
    detail: str


@dataclass(frozen=True)
class RetirePlan:
    """Losers that can be retired and the ones held back."""

    retires: list[AuditRow]
    skipped: list[RetireSkip]


def rag_identity(row: SeasonRow) -> str:
    """Return the stable RAG source id the indexer would build for this row."""
    return f"{row.player_id}_{row.season}_{row.team_code or 'NA'}_{LEAGUE or 'UNKNOWN'}"


def load_rag_references(
    conn: Connection,
    keys: set[str],
) -> dict[str, list[tuple[int, str]]]:
    """Load RAG chunks keyed by any of ``keys``, per source id."""
    if not keys:
        return {}
    placeholders = ", ".join(f":key_{index}" for index in range(len(keys)))
    params = {f"key_{index}": key for index, key in enumerate(sorted(keys))}
    references: dict[str, list[tuple[int, str]]] = {}
    for chunk_id, source_row_id, status in conn.execute(
        text(
            f"SELECT id, source_row_id, index_status FROM rag_chunks WHERE source_row_id IN ({placeholders})",
        ),
        params,
    ):
        references.setdefault(str(source_row_id), []).append((int(chunk_id), str(status)))
    return references


def _active(references: dict[str, list[tuple[int, str]]], key: str) -> bool:
    return any(status == "ACTIVE" for _, status in references.get(key, []))


def _loser_skip(
    loser: AuditRow,
    survivors: list[AuditRow],
    references: dict[str, list[tuple[int, str]]],
) -> RetireSkip | None:
    legacy_key = f"id={loser.row.row_id}"
    if _active(references, legacy_key):
        return RetireSkip(
            domain=loser.domain,
            player_id=loser.row.player_id,
            season=loser.row.season,
            row_id=loser.row.row_id,
            reason="active_legacy_rag_chunk",
            detail=f"an ACTIVE rag chunk is keyed to {legacy_key}",
        )
    identity = rag_identity(loser.row)
    survivor_identities = {rag_identity(item.row) for item in survivors}
    if identity not in survivor_identities and _active(references, identity):
        return RetireSkip(
            domain=loser.domain,
            player_id=loser.row.player_id,
            season=loser.row.season,
            row_id=loser.row.row_id,
            reason="active_rag_chunk_without_survivor",
            detail=f"an ACTIVE rag chunk is keyed to {identity} and no surviving row produces it",
        )
    return None


def build_retire_plan(conn: Connection, domains: tuple[str, ...]) -> RetirePlan:
    """Audit the groups, then keep the losers that nothing still references."""
    audit: list[AuditRow] = []
    for domain in domains:
        audit.extend(build_audit(load_season_rows(conn, domain)))

    groups: dict[tuple[str, int, int, str], list[AuditRow]] = {}
    for item in audit:
        if item.action == ACTION_RETIRE:
            groups.setdefault((item.domain, item.row.player_id, item.row.season, item.group_team), []).append(item)

    keys = {rag_identity(item.row) for item in audit} | {f"id={item.row.row_id}" for item in audit}
    references = load_rag_references(conn, keys)

    retires: list[AuditRow] = []
    skipped: list[RetireSkip] = []
    for group in groups.values():
        survivors = [item for item in group if item.is_winner]
        for loser in (item for item in group if not item.is_winner):
            skip = _loser_skip(loser, survivors, references)
            if skip is not None:
                skipped.append(skip)
            else:
                retires.append(loser)
    return RetirePlan(retires=retires, skipped=skipped)


def write_backup(conn: Connection, retires: list[AuditRow], backup_dir: Path) -> Path:
    """Write the full pre-image of every row about to be deleted."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"season_row_retire_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    by_table: dict[str, list[int]] = {}
    for item in retires:
        by_table.setdefault(TABLE[item.domain], []).append(item.row.row_id)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        header_written = False
        for table, row_ids in sorted(by_table.items()):
            placeholders = ", ".join(f":id_{index}" for index in range(len(row_ids)))
            rows = conn.execute(
                text(f"SELECT * FROM {table} WHERE id IN ({placeholders}) ORDER BY id"),
                {f"id_{index}": row_id for index, row_id in enumerate(row_ids)},
            ).mappings()
            for row in rows:
                if not header_written:
                    writer.writerow(["table", *row.keys()])
                    header_written = True
                writer.writerow([table, *row.values()])
    return path


def delete_rows(conn: Connection, retires: list[AuditRow]) -> int:
    """Delete the planned rows, one statement per row."""
    for item in retires:
        conn.execute(
            text(f"DELETE FROM {TABLE[item.domain]} WHERE id = :row_id"),
            {"row_id": item.row.row_id},
        )
    return len(retires)


def _run(
    conn: Connection,
    *,
    domains: tuple[str, ...],
    apply: bool,
    backup_dir: Path,
    output: Path | None,
) -> int:
    if not apply and conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '1800s'"))

    plan = build_retire_plan(conn, domains)
    sys.stdout.write(f"{len(plan.retires)} row(s) to retire, {len(plan.skipped)} held back\n")
    for item in plan.retires:
        sys.stdout.write(
            f"  [retire] {item.domain} row={item.row.row_id} player={item.row.player_id} "
            f"season={item.row.season} team={item.group_team or 'NA'} source={item.row.source or 'NULL'}\n",
        )
    for skip in plan.skipped:
        sys.stdout.write(
            f"  [skip {skip.domain}] row={skip.row_id} player={skip.player_id} season={skip.season} "
            f"{skip.reason}: {skip.detail}\n",
        )

    if output is not None:
        _write_plan_csv(plan, output)
        sys.stdout.write(f"wrote {output}\n")

    if not plan.retires:
        sys.stdout.write("nothing to retire\n")
        return 0
    if not apply:
        sys.stdout.write("dry run: no rows deleted (pass --apply with the guard to write)\n")
        return 0

    fresh = build_retire_plan(conn, domains)
    planned_ids = {item.row.row_id for item in plan.retires}
    fresh_ids = {item.row.row_id for item in fresh.retires}
    if planned_ids != fresh_ids:
        msg = (
            "the retire plan changed between the dry run and the write "
            f"(planned {sorted(planned_ids)}, now {sorted(fresh_ids)}) -- re-run the dry run"
        )
        raise RuntimeError(msg)

    backup = write_backup(conn, fresh.retires, backup_dir)
    sys.stdout.write(f"backup written: {backup}\n")
    deleted = delete_rows(conn, fresh.retires)
    conn.commit()
    sys.stdout.write(f"retired {deleted} row(s)\n")
    return 0


def _write_plan_csv(plan: RetirePlan, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["action", "domain", "row_id", "player_id", "season", "group_team", "reason", "detail"])
        for item in plan.retires:
            writer.writerow(
                ["retire", item.domain, item.row.row_id, item.row.player_id, item.row.season, item.group_team, "", ""],
            )
        for skip in plan.skipped:
            writer.writerow(
                ["skip", skip.domain, skip.row_id, skip.player_id, skip.season, "", skip.reason, skip.detail],
            )


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded retire when ``--apply`` is allowed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--domain", choices=("all", "pitching", "batting"), default="all")
    parser.add_argument("--apply", action="store_true", help=f"Delete the rows. Requires {GUARD_ENV}=1.")
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--output", type=Path, default=None, help="Write the plan as CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to write: --apply requires {GUARD_ENV}=1\n"
            "the dry run is available without it (re-run without --apply)\n",
        )
        return 3

    domains = ("pitching", "batting") if args.domain == "all" else (args.domain,)
    engine = create_engine(database_url)
    with engine.connect() as conn:
        return _run(
            conn,
            domains=domains,
            apply=args.apply,
            backup_dir=args.backup_dir,
            output=args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
