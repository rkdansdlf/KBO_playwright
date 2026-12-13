"""Backfill ``rag_chunks`` embedding stamp columns from the meta fingerprint.

Two writers stamp the same rows two ways (D-10): the crawler builders write
``meta.embedding_fingerprint`` (``{model}:{dim}:{chunking}``) and never the
columns, while bega_AI's generation gate filters on the columns
(``embedding_model`` / ``embedding_dim`` / ``embedding_version``). Rows written
by the crawler therefore carry no column stamp, and enabling the gate would
drop them. New writes converge at the propagation layer
(``embedding_stamp_fields``); this script repairs the rows already stored.

Policy:

* Only rows whose meta fingerprint parses are touched.
* A row is *fillable* when no non-NULL stamp column contradicts the derived
  triple; its NULL columns are filled from the fingerprint.
* A row whose existing stamp contradicts the fingerprint is a *conflict*:
  reported, never overwritten. Which stamp is right is a human decision.
* Already-matching rows are skipped, so a second run reports zero fillable
  (idempotent).

This is a metadata repair, not a re-index: ``content_hash`` does not include
the stamp, so embeddings still describe their rows exactly.

Usage::

    python3 -m scripts.maintenance.backfill_rag_embedding_stamps            # dry run
    KBO_ALLOW_RAG_STAMP_BACKFILL=1 python3 -m scripts.maintenance.backfill_rag_embedding_stamps --apply
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

from src.constants import KST
from src.db.engine import SessionLocal
from src.services.rag_index_identity import embedding_stamp_fields

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 5000


@dataclass(frozen=True)
class StampBackfillReport:
    """Counts from one backfill pass (dry-run reports the same numbers)."""

    scanned_candidates: int = 0
    fillable: int = 0
    already_matching: int = 0
    conflicts: int = 0
    unparseable: int = 0
    without_fingerprint: int = 0
    applied: int = 0
    by_source_table: Counter[str] = field(default_factory=Counter)
    backup_path: str | None = None

    def summary_line(self) -> str:
        """Return a one-line human summary of the pass."""
        return (
            f"candidates={self.scanned_candidates} fillable={self.fillable} "
            f"matching={self.already_matching} conflicts={self.conflicts} "
            f"unparseable={self.unparseable} without_fingerprint={self.without_fingerprint} "
            f"applied={self.applied}"
        )


def classify_stamp(fingerprint: object, model: object, dim: object, version: object) -> str:
    """Classify one row as fillable / already_matching / conflict / unparseable.

    Args:
        fingerprint: The meta ``embedding_fingerprint`` value (or None).
        model: Existing ``embedding_model`` column value.
        dim: Existing ``embedding_dim`` column value.
        version: Existing ``embedding_version`` column value.

    Returns:
        One of the four class names.

    """
    derived = embedding_stamp_fields({"embedding_fingerprint": fingerprint} if fingerprint else {})
    if derived["embedding_model"] is None:
        return "unparseable" if fingerprint else "no_fingerprint"
    existing = {"embedding_model": model, "embedding_dim": dim, "embedding_version": version}
    if all(value is None for value in existing.values()):
        return "fillable"
    if existing == derived:
        return "already_matching"
    if any(existing[key] is not None and existing[key] != derived[key] for key in derived):
        return "conflict"
    return "fillable"


def _fingerprint_expr(dialect_name: str) -> str:
    """Return the dialect SQL expression extracting meta.embedding_fingerprint."""
    if dialect_name == "postgresql":
        return "meta->>'embedding_fingerprint'"
    return "json_extract(meta, '$.embedding_fingerprint')"


def _candidate_rows(
    session: Session,
    *,
    source_table: str | None,
    limit: int | None,
) -> list[dict[str, Any]]:
    """Fetch every row carrying a fingerprint or a stamp column (the audit set)."""
    dialect_name = session.get_bind().dialect.name
    fp_expr = _fingerprint_expr(dialect_name)
    sql = (
        f"SELECT id, source_table, source_row_id, {fp_expr} AS fingerprint, "
        "embedding_model, embedding_dim, embedding_version FROM rag_chunks "
        f"WHERE ({fp_expr} IS NOT NULL OR embedding_model IS NOT NULL) "
        # DELETED is terminal for the incremental selector (never re-served),
        # so stamps there would be write-only cost. NULL counts as ACTIVE,
        # matching the retrievable contract in rag_index_identity.
        "AND COALESCE(index_status, 'ACTIVE') IN ('ACTIVE', 'INDEXED')"
    )
    params: dict[str, Any] = {}
    if source_table:
        sql += " AND source_table = :source_table"
        params["source_table"] = source_table
    sql += " ORDER BY id"
    if limit is not None:
        sql += " LIMIT :limit"
        params["limit"] = limit
    return [dict(row) for row in session.execute(text(sql), params).mappings()]


def _write_backup(path: Path, rows: Sequence[Mapping[str, Any]]) -> str:
    """Write the pre-change stamp state as CSV and return the path as text."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "id",
                "source_table",
                "source_row_id",
                "prev_embedding_model",
                "prev_embedding_dim",
                "prev_embedding_version",
                "new_embedding_model",
                "new_embedding_dim",
                "new_embedding_version",
            ],
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key) for key in writer.fieldnames})
    return str(path)


def _is_deadlock(exc: OperationalError) -> bool:
    """Return True when the wrapped driver error is a PG deadlock (40P01)."""
    if getattr(exc.orig, "pgcode", None) == "40P01":
        return True
    return "deadlock" in str(exc).lower()


def _values_update_statement(batch: list[dict[str, Any]]) -> tuple[Any, dict[str, Any]]:
    """Build one VALUES-join UPDATE for a batch (PostgreSQL fast path).

    One round trip per batch instead of one per row: over the tailscale link
    to the operational host the per-row executemany form spent longer in
    network waits than in the database.
    """
    params: dict[str, Any] = {}
    tuples: list[str] = []
    for i, row in enumerate(batch):
        params[f"id_{i}"] = row["id"]
        params[f"model_{i}"] = row["embedding_model"]
        params[f"dim_{i}"] = row["embedding_dim"]
        params[f"ver_{i}"] = row["embedding_version"]
        tuples.append(f"(:id_{i}, :model_{i}, :dim_{i}, :ver_{i})")
    sql = (
        "UPDATE rag_chunks AS r SET embedding_model = v.model, "
        "embedding_dim = v.dim, embedding_version = v.ver "
        f"FROM (VALUES {', '.join(tuples)}) AS v(id, model, dim, ver) "
        "WHERE r.id = v.id"
    )
    return text(sql), params


def _execute_batch_with_retry(
    session: Session, batch: list[dict[str, Any]], *, dialect_name: str, attempts: int = 5
) -> None:
    """Execute+commit one UPDATE batch, retrying transient deadlocks.

    The backfill runs against the live operational table while the nightly
    indexer writes the same rows; the two writers can deadlock on row-lock
    order. The failed batch rolls back wholly, so retrying it is safe --
    batches committed earlier stay committed and a rerun skips them anyway
    (their stamp columns are already filled).
    """
    if dialect_name == "postgresql":
        statement, args = _values_update_statement(batch)
    else:
        statement, args = (
            text(
                "UPDATE rag_chunks SET embedding_model = :embedding_model, "
                "embedding_dim = :embedding_dim, embedding_version = :embedding_version "
                "WHERE id = :id"
            ),
            batch,
        )
    for attempt in range(attempts):
        try:
            session.execute(statement, args)
            session.commit()
            return
        except OperationalError as exc:
            session.rollback()
            if attempt == attempts - 1 or not _is_deadlock(exc):
                raise
            wait = min(2**attempt, 30)
            logger.warning("batch deadlock (attempt %d/%d); retrying in %ss", attempt + 1, attempts, wait)
            time.sleep(wait)


def backfill_embedding_stamps(
    session: Session,
    *,
    apply: bool = False,
    backup_path: Path | str | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    limit: int | None = None,
    source_table: str | None = None,
) -> StampBackfillReport:
    """Plan (and optionally apply) the stamp-column backfill in one session.

    Args:
        session: Caller-owned session; this function commits batches when
            ``apply`` is set and never commits otherwise.
        apply: Write the fills (caller must have passed the env guard).
        backup_path: Pre-change CSV destination, written before any UPDATE.
        batch_size: Rows per UPDATE executemany + commit.
        limit: Cap on candidate rows scanned (smoke runs).
        source_table: Restrict to one source table.

    Returns:
        The pass report.

    """
    if not apply and session.get_bind().dialect.name == "postgresql":
        session.execute(text("SET TRANSACTION READ ONLY"))
    rows = _candidate_rows(session, source_table=source_table, limit=limit)

    counts: Counter[str] = Counter()
    by_source: Counter[str] = Counter()
    updates: list[dict[str, Any]] = []
    for row in rows:
        kind = classify_stamp(
            row.get("fingerprint"),
            row.get("embedding_model"),
            row.get("embedding_dim"),
            row.get("embedding_version"),
        )
        counts[kind] += 1
        if kind != "fillable":
            continue
        by_source[str(row["source_table"])] += 1
        derived = embedding_stamp_fields({"embedding_fingerprint": row.get("fingerprint")})
        updates.append(
            {
                "id": row["id"],
                "source_table": row["source_table"],
                "source_row_id": row["source_row_id"],
                "prev_embedding_model": row.get("embedding_model"),
                "prev_embedding_dim": row.get("embedding_dim"),
                "prev_embedding_version": row.get("embedding_version"),
                "new_embedding_model": derived["embedding_model"],
                "new_embedding_dim": derived["embedding_dim"],
                "new_embedding_version": derived["embedding_version"],
                **derived,
            }
        )

    written_backup: str | None = None
    applied = 0
    if apply and updates:
        if backup_path is not None:
            written_backup = _write_backup(Path(backup_path), updates)
        dialect_name = session.get_bind().dialect.name
        for start in range(0, len(updates), batch_size):
            batch = updates[start : start + batch_size]
            _execute_batch_with_retry(session, batch, dialect_name=dialect_name)
            applied += len(batch)
            logger.info("applied %d/%d", applied, len(updates))
    elif not apply:
        session.rollback()

    return StampBackfillReport(
        scanned_candidates=len(rows),
        fillable=counts["fillable"],
        already_matching=counts["already_matching"],
        conflicts=counts["conflict"],
        unparseable=counts["unparseable"],
        without_fingerprint=counts["no_fingerprint"],
        applied=applied,
        by_source_table=by_source,
        backup_path=written_backup,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the backfill from the command line.

    Args:
        argv: Optional argument list.

    Returns:
        Process exit code: 0 on success, 3 when the write guard refuses.

    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--apply", action="store_true", help="Write the fills (default: dry run)")
    parser.add_argument("--database-url", default=None, help="Override DATABASE_URL (tests/smoke)")
    parser.add_argument("--limit", type=int, default=None, help="Cap candidate rows scanned")
    parser.add_argument("--source-table", default=None, help="Restrict to one source_table")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument(
        "--backup-out",
        type=Path,
        default=None,
        help="CSV path for the pre-change state (default: data/repair_backups/rag_stamps_<UTC>.csv)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    if args.apply and os.getenv("KBO_ALLOW_RAG_STAMP_BACKFILL") != "1":
        logger.error("refusing to write: pass --apply with KBO_ALLOW_RAG_STAMP_BACKFILL=1")
        return 3

    backup_path = args.backup_out
    if args.apply and backup_path is None:
        stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
        backup_path = Path("data") / "repair_backups" / f"rag_stamps_{stamp}.csv"

    if args.database_url:
        from sqlalchemy.orm import sessionmaker

        session_factory = sessionmaker(bind=create_engine(args.database_url))
    else:
        session_factory = SessionLocal

    with session_factory() as session:
        report = backfill_embedding_stamps(
            session,
            apply=args.apply,
            backup_path=backup_path,
            batch_size=args.batch_size,
            limit=args.limit,
            source_table=args.source_table,
        )

    logger.info("%s", report.summary_line())
    if report.by_source_table:
        top = ", ".join(f"{name}={count}" for name, count in report.by_source_table.most_common(8))
        logger.info("fillable by source_table: %s", top)
    if report.backup_path:
        logger.info("backup written to %s", report.backup_path)
    if not args.apply:
        logger.info("dry run; pass --apply with KBO_ALLOW_RAG_STAMP_BACKFILL=1 to write")
    return 0


if __name__ == "__main__":
    sys.exit(main())
