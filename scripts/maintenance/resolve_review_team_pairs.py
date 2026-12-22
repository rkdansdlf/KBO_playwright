r"""Retire the REVIEW_TEAM rows of one franchise after the confirmed team rules.

Why this exists
---------------
``audit_multi_row_player_seasons`` reports every player-season group whose rows
disagree on team identity. The confirmed disposition is:

* **same franchise** -- keep the row already labelled with the franchise's
  current code, preserve values only the other row has (NULL-fill), and retire
  the other row;
* **two teams in the games** -- keep both rows (nothing is retired);
* **no evidence** -- hold.

This tool implements only the first rule. It never decides a pair whose two
rows cannot be shown to belong to one franchise.

RAG contract
------------
The season tables have no status column, so a retire is a ``DELETE``. The one
identity-shaped reference is ``rag_chunks.source_row_id``. A retired row's
ACTIVE chunks are moved ``ACTIVE -> DELETE_PENDING -> DELETED`` (never deleted
outright, never skipping a step), and only chunks whose key the surviving row
does not also produce. A chunk shared with the survivor is left alone.

Safety
------
The dry run is the default and runs in a read-only transaction on PostgreSQL.
``--apply`` requires ``KBO_ALLOW_SEASON_ROW_RETIRE=1`` and, when chunks are to
be transitioned, ``KBO_ALLOW_RAG_CHUNK_DELETE=1``; otherwise it exits 3 without
writing. Before any write the full pre-image of every retire and keep row plus
the touched chunks is written as JSON with a ``.sha256`` sidecar, the plan is
rebuilt inside the write transaction and must match the dry-run digest, and the
whole change is one transaction followed by an independent verification.

Usage
-----
  python3 -m scripts.maintenance.resolve_review_team_pairs
  KBO_ALLOW_SEASON_ROW_RETIRE=1 KBO_ALLOW_RAG_CHUNK_DELETE=1 \\
      python3 -m scripts.maintenance.resolve_review_team_pairs --apply
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from scripts.maintenance.audit_multi_row_player_seasons import (
    ACTION_TEAM,
    Acceptance,
    SeasonRow,
    _row_signature,
    build_audit,
    load_season_rows,
    write_acceptances,
)
from src.constants import KST
from src.services.rag_index_identity import (
    stable_player_season_batting_source_row_id,
    stable_player_season_pitching_source_row_id,
)
from src.services.rag_index_lifecycle import transition_status
from src.utils.team_history import franchise_id_for_team_code

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

GUARD_ENV = "KBO_ALLOW_SEASON_ROW_RETIRE"
RAG_GUARD_ENV = "KBO_ALLOW_RAG_CHUNK_DELETE"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
DOMAIN_TABLE = {"batting": "player_season_batting", "pitching": "player_season_pitching"}
LEAGUE = "REGULAR"
#: Columns that describe identity or bookkeeping, never a value to preserve.
IDENTITY_COLUMNS = frozenset(
    {"id", "player_id", "season", "league", "level", "source", "team_code", "created_at", "updated_at"},
)


@dataclass(frozen=True)
class PairEntry:
    """One same-franchise pair reduced to the planned writes."""

    domain: str
    player_id: int
    season: int
    franchise: int
    current_code: str
    keep_id: int
    keep_team: str | None
    retire_id: int
    retire_team: str | None
    fills: dict[str, tuple[Any, Any]] = field(default_factory=dict)
    refused_fills: dict[str, tuple[Any, Any]] = field(default_factory=dict)
    retire_chunks: dict[int, str] = field(default_factory=dict)

    @property
    def table(self) -> str:
        return DOMAIN_TABLE[self.domain]


@dataclass(frozen=True)
class HeldPair:
    """One pair the rules do not resolve, kept for a later decision."""

    domain: str
    player_id: int
    season: int
    reason: str
    rows: tuple[SeasonRow, ...]


@dataclass(frozen=True)
class PairPlan:
    """The ordered writes of one run, plus what was held back."""

    entries: list[PairEntry]
    held: list[HeldPair]

    def digest(self) -> str:
        payload = [
            {
                "domain": entry.domain,
                "keep": entry.keep_id,
                "retire": entry.retire_id,
                "fills": {name: [old, new] for name, (old, new) in sorted(entry.fills.items())},
                "chunks": sorted(entry.retire_chunks),
            }
            for entry in self.entries
        ]
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()

    @property
    def chunk_count(self) -> int:
        return sum(len(entry.retire_chunks) for entry in self.entries)


def _natural_key(domain: str, row: Any) -> str:
    builder = (
        stable_player_season_batting_source_row_id
        if domain == "batting"
        else stable_player_season_pitching_source_row_id
    )
    return builder(row.player_id, row.season, row.team_code, LEAGUE)


def row_keys(domain: str, row: Any) -> set[str]:
    """Return every ``source_row_id`` form this season row can own."""
    return {str(row.row_id), f"id={row.row_id}", _natural_key(domain, row)}


def load_current_codes(conn: Connection) -> dict[int, str]:
    """Read each franchise's current team code from ``team_franchises``."""
    return {int(fid): str(code) for fid, code in conn.execute(text("SELECT id, current_code FROM team_franchises"))}


def _load_rows(conn: Connection, audit: list[Any]) -> dict[tuple[str, int], dict[str, Any]]:
    rows: dict[tuple[str, int], dict[str, Any]] = {}
    for domain, table in DOMAIN_TABLE.items():
        ids = sorted({item.row.row_id for item in audit if item.domain == domain})
        if not ids:
            continue
        for mapping in conn.execute(
            text(f"SELECT * FROM {table} WHERE id IN ({', '.join(str(i) for i in ids)})")
        ).mappings():
            rows[(domain, int(mapping["id"]))] = dict(mapping)
    return rows


def _active_chunks(conn: Connection, table: str, keys: set[str]) -> dict[int, str]:
    if not keys:
        return {}
    ordered = sorted(keys)
    params = {f"k{index}": key for index, key in enumerate(ordered)}
    placeholders = ", ".join(f":k{index}" for index in range(len(ordered)))
    found: dict[int, str] = {}
    for chunk_id, status in conn.execute(
        text(
            "SELECT id, index_status FROM rag_chunks "
            f"WHERE source_table = :table AND source_row_id IN ({placeholders})",
        ),
        {**params, "table": table},
    ):
        found[int(chunk_id)] = str(status)
    return found


def _franchise(row: Any, stored: dict[str, Any]) -> int | None:
    if stored.get("franchise_id") is not None:
        return int(stored["franchise_id"])
    if row.team_code:
        return franchise_id_for_team_code(str(row.team_code), row.season)
    return None


def _choose_survivor(rows: list[Any], current_code: str) -> Any:
    """Prefer the row whose raw team is the current code, then the canonical one."""
    by_team = [row for row in rows if str(row.row.team_code or "") == current_code]
    if len(by_team) == 1:
        return by_team[0]
    by_canonical = [row for row in rows if str(row.row.canonical_team_code or "") == current_code]
    if len(by_canonical) == 1:
        return by_canonical[0]
    return rows[0]


def _is_empty(value: object) -> bool:
    return value is None or value in (0, {}, "")


def _plan_pair(
    conn: Connection,
    rows: list[Any],
    stored: dict[tuple[str, int], dict[str, Any]],
    current_codes: dict[int, str],
) -> PairEntry | str:
    """Plan one signature pair, or return the reason it is held."""
    if len(rows) != 2:
        return "not a two-row pair"
    franchises = {_franchise(item.row, stored[(item.domain, item.row.row_id)]) for item in rows}
    if len(franchises) != 1 or None in franchises:
        return "no single franchise"
    franchise = franchises.pop()
    if franchise not in current_codes:
        return "franchise has no current code"
    current_code = current_codes[franchise]
    keep = _choose_survivor(rows, current_code)
    retire = rows[1] if keep is rows[0] else rows[0]
    keep_row = stored[(keep.domain, keep.row.row_id)]
    retire_row = stored[(retire.domain, retire.row.row_id)]

    fills: dict[str, tuple[Any, Any]] = {}
    refused: dict[str, tuple[Any, Any]] = {}
    for column, keep_value in keep_row.items():
        if column in IDENTITY_COLUMNS:
            continue
        retire_value = retire_row.get(column)
        if not _is_empty(keep_value) or _is_empty(retire_value):
            continue
        if column == "canonical_team_code" and retire_value != current_code:
            refused[column] = (keep_value, retire_value)
            continue
        if column == "franchise_id" and retire_value != franchise:
            refused[column] = (keep_value, retire_value)
            continue
        fills[column] = (keep_value, retire_value)

    survivor_keys = row_keys(keep.domain, keep.row)
    retire_keys = row_keys(retire.domain, retire.row)
    chunks = {
        chunk_id: status
        for chunk_id, status in _active_chunks(conn, DOMAIN_TABLE[retire.domain], retire_keys - survivor_keys).items()
        if status == "ACTIVE"
    }
    return PairEntry(
        domain=keep.domain,
        player_id=keep.row.player_id,
        season=keep.row.season,
        franchise=franchise,
        current_code=current_code,
        keep_id=keep.row.row_id,
        keep_team=keep.row.team_code,
        retire_id=retire.row.row_id,
        retire_team=retire.row.team_code,
        fills=fills,
        refused_fills=refused,
        retire_chunks=chunks,
    )


def build_pair_plan(
    conn: Connection,
    *,
    domains: tuple[str, ...],
    current_codes: dict[int, str],
) -> PairPlan:
    """Audit the groups, then plan the same-franchise retires."""
    audit: list[Any] = []
    for domain in domains:
        audit.extend(item for item in build_audit(load_season_rows(conn, domain)) if item.action == ACTION_TEAM)

    groups: dict[tuple[str, int, int, tuple[Any, ...]], list[Any]] = defaultdict(list)
    for item in audit:
        groups[(item.domain, item.row.player_id, item.row.season, _row_signature(item.row))].append(item)

    stored = _load_rows(conn, audit)
    entries: list[PairEntry] = []
    held: list[HeldPair] = []
    for pair in groups.values():
        rows = sorted(pair, key=lambda item: item.rank)
        outcome = _plan_pair(conn, rows, stored, current_codes)
        if isinstance(outcome, PairEntry):
            entries.append(outcome)
        else:
            held.append(
                HeldPair(
                    domain=rows[0].domain,
                    player_id=rows[0].row.player_id,
                    season=rows[0].row.season,
                    reason=outcome,
                    rows=tuple(item.row for item in rows),
                ),
            )
    entries.sort(key=lambda entry: (entry.domain, entry.player_id, entry.season))
    return PairPlan(entries=entries, held=held)


def write_backup(conn: Connection, plan: PairPlan, backup_dir: Path) -> Path:
    """Write the full pre-image of every row and chunk about to change."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"review_team_retire_{stamp}.json"
    backup_dir.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {"digest": plan.digest(), "created_at": stamp, "entries": []}
    for entry in plan.entries:
        keep = conn.execute(text(f"SELECT * FROM {entry.table} WHERE id = :id"), {"id": entry.keep_id}).mappings().one()
        retire = (
            conn.execute(text(f"SELECT * FROM {entry.table} WHERE id = :id"), {"id": entry.retire_id}).mappings().one()
        )
        chunks = []
        if entry.retire_chunks:
            placeholders = ", ".join(f":c{index}" for index in range(len(entry.retire_chunks)))
            params = {f"c{index}": chunk_id for index, chunk_id in enumerate(sorted(entry.retire_chunks))}
            chunks = [
                dict(row)
                for row in conn.execute(
                    text(
                        "SELECT id, source_table, source_row_id, index_status FROM rag_chunks "
                        f"WHERE id IN ({placeholders}) ORDER BY id",
                    ),
                    params,
                ).mappings()
            ]
        payload["entries"].append(
            {
                "domain": entry.domain,
                "keep": dict(keep),
                "retire": dict(retire),
                "fills": {name: [old, new] for name, (old, new) in entry.fills.items()},
                "chunks": chunks,
            },
        )
    body = json.dumps(payload, ensure_ascii=False, indent=1, default=str)
    content = body + "\n"
    path.write_text(content, encoding="utf-8")
    digest = hashlib.sha256(content.encode()).hexdigest()
    path.with_suffix(".json.sha256").write_text(f"{digest}  {path.name}\n", encoding="utf-8")
    return path


def _bind_value(value: Any) -> Any:
    """Serialize structured values for a JSON column; SQL handles the rest."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


def _read_value(value: Any) -> Any:
    """Normalize a stored JSON value so SQLite text and PostgreSQL json compare alike."""
    if isinstance(value, str) and value[:1] in {"{", "["}:
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def apply_plan(conn: Connection, plan: PairPlan) -> None:
    """Apply fills, chunk transitions and row deletes inside the caller's transaction."""
    for entry in plan.entries:
        for column, (_old, new) in sorted(entry.fills.items()):
            result = conn.execute(
                text(f"UPDATE {entry.table} SET {column} = :new WHERE id = :id"),
                {"new": _bind_value(new), "id": entry.keep_id},
            )
            if result.rowcount != 1:
                msg = f"fill of {column} on {entry.table}:{entry.keep_id} touched {result.rowcount} row(s)"
                raise RuntimeError(msg)
        for chunk_id, status in sorted(entry.retire_chunks.items()):
            pending = transition_status(status, "DELETE_PENDING")
            result = conn.execute(
                text("UPDATE rag_chunks SET index_status = :target WHERE id = :id AND index_status = :current"),
                {"target": pending, "id": chunk_id, "current": status},
            )
            if result.rowcount != 1:
                msg = f"chunk {chunk_id} was not in {status}"
                raise RuntimeError(msg)
            deleted = transition_status(pending, "DELETED")
            conn.execute(
                text("UPDATE rag_chunks SET index_status = :target WHERE id = :id AND index_status = :current"),
                {"target": deleted, "id": chunk_id, "current": pending},
            )
        result = conn.execute(text(f"DELETE FROM {entry.table} WHERE id = :id"), {"id": entry.retire_id})
        if result.rowcount != 1:
            msg = f"delete of {entry.table}:{entry.retire_id} touched {result.rowcount} row(s)"
            raise RuntimeError(msg)


def verify_plan(conn: Connection, plan: PairPlan) -> list[str]:
    """Return the problems left after a write; an empty list means verified."""
    problems: list[str] = []
    for entry in plan.entries:
        if conn.execute(text(f"SELECT 1 FROM {entry.table} WHERE id = :id"), {"id": entry.retire_id}).first():
            problems.append(f"{entry.table}:{entry.retire_id} still exists")
        for column, (_old, new) in entry.fills.items():
            value = conn.execute(
                text(f"SELECT {column} FROM {entry.table} WHERE id = :id"),
                {"id": entry.keep_id},
            ).scalar_one_or_none()
            if value != new and _read_value(value) != _read_value(new):
                problems.append(f"{entry.table}:{entry.keep_id}.{column} is {value!r}, expected {new!r}")
        if entry.retire_chunks:
            placeholders = ", ".join(f":c{index}" for index in range(len(entry.retire_chunks)))
            params = {f"c{index}": chunk_id for index, chunk_id in enumerate(sorted(entry.retire_chunks))}
            live = conn.execute(
                text(f"SELECT count(*) FROM rag_chunks WHERE id IN ({placeholders}) AND index_status != 'DELETED'"),
                params,
            ).scalar_one()
            if live:
                problems.append(f"{live} chunk(s) of {entry.table}:{entry.retire_id} are not DELETED")
    return problems


def _report(plan: PairPlan) -> None:
    """Print the plan and the pairs it held back."""
    sys.stdout.write(
        f"{len(plan.entries)} pair(s) to resolve, {len(plan.held)} held, "
        f"{plan.chunk_count} chunk(s) to transition, digest {plan.digest()[:16]}\n",
    )
    for entry in plan.entries:
        fills = ", ".join(sorted(entry.fills)) or "-"
        sys.stdout.write(
            f"  [retire] {entry.domain} player={entry.player_id} season={entry.season} "
            f"keep={entry.keep_id}({entry.keep_team or 'NA'}) retire={entry.retire_id}({entry.retire_team or 'NA'}) "
            f"franchise={entry.franchise}:{entry.current_code} chunks={sorted(entry.retire_chunks)} fills={fills}\n",
        )
        if entry.refused_fills:
            sys.stdout.write(f"    refused identity fill(s): {entry.refused_fills}\n")
    for held in plan.held:
        sys.stdout.write(f"  [hold] {held.domain} player={held.player_id} season={held.season}: {held.reason}\n")


def _write(
    conn: Connection,
    plan: PairPlan,
    *,
    domains: tuple[str, ...],
    current_codes: dict[int, str],
    backup_dir: Path,
) -> int:
    """Re-derive the plan, back it up, then apply and verify it."""
    fresh = build_pair_plan(conn, domains=domains, current_codes=current_codes)
    if fresh.digest() != plan.digest():
        msg = "the plan changed between the dry run and the write -- re-run the dry run"
        raise RuntimeError(msg)
    backup = write_backup(conn, fresh, backup_dir)
    sys.stdout.write(f"backup written: {backup} (+ .sha256)\n")
    apply_plan(conn, fresh)
    conn.commit()
    problems = verify_plan(conn, fresh)
    if problems:
        for problem in problems:
            sys.stdout.write(f"  [verify] {problem}\n")
        return 1
    sys.stdout.write(f"retired {len(fresh.entries)} row(s), transitioned {fresh.chunk_count} chunk(s); verified\n")
    return 0


def record_keep_both(plan: PairPlan, path: Path) -> int:
    """Write the held two-row pairs as keep-both acceptances."""
    acceptances = [
        Acceptance.for_pair(held.domain, list(held.rows), "different franchises: both rows kept")
        for held in plan.held
        if len(held.rows) == 2
    ]
    write_acceptances(acceptances, path)
    sys.stdout.write(f"recorded {len(acceptances)} keep-both pair(s) in {path}\n")
    return len(acceptances)


def _run(
    conn: Connection,
    *,
    domains: tuple[str, ...],
    apply: bool,
    backup_dir: Path,
    record: Path | None = None,
) -> int:
    if conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY" if not apply else "SET LOCAL statement_timeout = '1800s'"))
    current_codes = load_current_codes(conn)
    plan = build_pair_plan(conn, domains=domains, current_codes=current_codes)
    _report(plan)
    if record is not None:
        record_keep_both(plan, record)

    if not apply:
        sys.stdout.write("dry run: no database writes (pass --apply with the guards to write)\n")
        return 0
    if plan.chunk_count and os.getenv(RAG_GUARD_ENV) != "1":
        sys.stdout.write(
            f"refusing to write: {plan.chunk_count} chunk transition(s) require {RAG_GUARD_ENV}=1\n",
        )
        return 3
    if not plan.entries:
        sys.stdout.write("nothing to resolve\n")
        return 0
    return _write(conn, plan, domains=domains, current_codes=current_codes, backup_dir=backup_dir)


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded apply when both guards allow it."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--domain", choices=("all", "pitching", "batting"), default="all")
    parser.add_argument("--apply", action="store_true", help=f"Write. Requires {GUARD_ENV}=1.")
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--record-keep-both", type=Path, default=None, help="Write the held pairs as keep-both CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    if args.apply and os.getenv(GUARD_ENV) != "1":
        sys.stdout.write(f"refusing to write: --apply requires {GUARD_ENV}=1\n")
        return 3

    domains = ("pitching", "batting") if args.domain == "all" else (args.domain,)
    engine = create_engine(database_url)
    with engine.connect() as conn:
        code = _run(
            conn,
            domains=domains,
            apply=args.apply,
            backup_dir=args.backup_dir,
            record=args.record_keep_both,
        )
        if not args.apply:
            conn.rollback()
        return code


if __name__ == "__main__":
    raise SystemExit(main())
