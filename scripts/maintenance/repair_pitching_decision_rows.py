"""Apply decision-based repairs to impossible player_season_pitching rows.

The companion audit (``audit_pitching_season_decisions``) classifies every
impossible stored row by what evidence a repair could use. This script writes
the repair for one class at a time, and by default only the safest one:
``RECOMPUTABLE_DECISION`` -- rows where the per-game ``decision`` counts and
the snapshot maxima are two independent derivations of the same totals.

What is written
---------------
Only the decision columns (wins/losses/saves/holds) are replaced. For the safe
class the replacement is the decision counts. For the review class it is the
element-wise maximum of the decision counts and the snapshot maxima, because
both are lower bounds of the same official totals and neither source is
complete for those seasons; a non-monotonic snapshot series is skipped instead,
since its maximum is not the final figure. ``games`` is raised in exactly the
case where the repaired decisions would still exceed it (one decision needs one
appearance, and the measured game rows are a floor too); ``games_started`` is
clamped in the same edit only when it exceeds the repaired ``games``. No other
column changes, and ``source`` is left as recorded: the row keeps saying where
it came from, and the backup CSV plus this script are the record of what was
changed.

Guards
------
``--apply`` requires ``KBO_ALLOW_PITCHING_DECISION_REPAIR=1`` and writes a
backup CSV of every affected row (old and new values, plus the evidence the
proposal came from) before it commits. Without the flag the script is a
read-only dry run: it opens a read-only transaction on PostgreSQL and writes
nothing. Re-running after an apply reports zero pending rows, because a
repaired row no longer violates the invariant the audit selects on.

Usage:
------
  python3 -m scripts.maintenance.repair_pitching_decision_rows
  python3 -m scripts.maintenance.repair_pitching_decision_rows --apply
  python3 -m scripts.maintenance.repair_pitching_decision_rows --classification RECOMPUTABLE_SNAPSHOT_REVIEW
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from scripts.maintenance.audit_pitching_season_decisions import (
    CLASS_DECISION,
    CLASS_DECISION_REVIEW,
    CLASS_SNAPSHOT_REVIEW,
    build_report,
)
from src.constants import KST

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

GUARD_ENV = "KBO_ALLOW_PITCHING_DECISION_REPAIR"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")

#: Classes a caller may apply. ``UNVERIFIED`` is absent on purpose: it has no
#: proposal, and a class with no evidence is not a repair scope.
APPLICABLE_CLASSES = (CLASS_DECISION, CLASS_SNAPSHOT_REVIEW, CLASS_DECISION_REVIEW)

_DECISION_COLUMNS = ("wins", "losses", "saves", "holds")

#: A KBO regular season is at most 144 games, so a pitcher cannot appear more
#: often than that, and no single decision column can exceed it either.
MAX_SEASON_APPEARANCES = 144
#: No KBO pitcher has ever won, lost, saved or held 60 games in a season; the
#: bound exists to reject a snapshot that is not a season total at all.
MAX_DECISION_PER_COLUMN = 60


def plan_repairs(
    report: list[dict[str, Any]],
    classification: str = CLASS_DECISION,
) -> list[dict[str, Any]]:
    """Return the rows to change and the exact old/new value of each column.

    Args:
        report: Rows from ``build_report``.
        classification: Only rows of this class are planned.

    Returns:
        One entry per row that would actually change: identity, evidence, and
        ``changes`` mapping column -> (old, new).

    """
    planned: list[dict[str, Any]] = []
    for row in report:
        if row["classification"] != classification:
            continue
        proposed = (
            row["proposed_wins"],
            row["proposed_losses"],
            row["proposed_saves"],
            row["proposed_holds"],
        )
        if any(value is None for value in proposed):
            continue
        if classification == CLASS_DECISION_REVIEW:
            proposed = _review_proposal(row, proposed)
            if proposed is None:
                continue

        changes = _planned_changes(row, proposed)
        if changes:
            planned.append(
                {
                    "player_id": row["player_id"],
                    "season": row["season"],
                    "league": row["league"],
                    "source": row["source"],
                    "team_code": row["team_code"],
                    "classification": row["classification"],
                    "game_rows": row["game_rows"],
                    "decisions": proposed,
                    "snapshots": (
                        row["snap_wins"],
                        row["snap_losses"],
                        row["snap_saves"],
                        row["snap_holds"],
                    ),
                    "changes": changes,
                },
            )
    return planned


def _review_proposal(
    row: dict[str, Any],
    decisions: tuple[int, int, int, int],
) -> tuple[int, int, int, int] | None:
    """Return the tighter of two lower bounds, or None when neither is usable.

    Both derivations are lower bounds of the same official totals: the decision
    column is only populated for part of these seasons, and a snapshot is the
    season-to-date figure printed on the games that were crawled. The
    element-wise maximum is therefore the tightest bound available -- but only
    when the snapshot series is monotonic (so its maximum is the final figure)
    and the result is plausible for a season at all.
    """
    snapshots = (row["snap_wins"], row["snap_losses"], row["snap_saves"], row["snap_holds"])
    if not row["snapshot_monotonic"] or any(value is None for value in snapshots):
        return None
    proposed = tuple(max(dec, snap or 0) for dec, snap in zip(decisions, snapshots, strict=True))
    if any(value > MAX_DECISION_PER_COLUMN for value in proposed) or sum(proposed) > MAX_SEASON_APPEARANCES:
        return None
    return proposed  # type: ignore[return-value]


def _planned_changes(row: dict[str, Any], proposed: tuple[int, ...]) -> dict[str, tuple[int, int]]:
    """Return column -> (old, new) for the decision columns and the counts they imply."""
    changes: dict[str, tuple[int, int]] = {}
    for column, new_value in zip(_DECISION_COLUMNS, proposed, strict=True):
        old_value = row[f"stored_{column}"] if row[f"stored_{column}"] is not None else 0
        if old_value != new_value:
            changes[column] = (old_value, new_value)

    new_games = row["stored_games"] if row["stored_games"] is not None else 0
    if sum(proposed) > new_games:
        # The stored appearance count cannot hold the decisions, so it is wrong
        # by the same argument. One decision needs one appearance, so the
        # decision total is a proven lower bound; the regular-season row count
        # is a measured one when it is larger.
        old_games = new_games
        new_games = max(new_games, sum(proposed), row["game_rows"])
        if old_games != new_games:
            changes["games"] = (old_games, new_games)
        stored_starts = row["stored_games_started"] if row["stored_games_started"] is not None else 0
        if stored_starts > new_games:
            evidence_starts = row["evidence_games_started"] or 0
            changes["games_started"] = (stored_starts, min(evidence_starts, new_games))
    return changes


#: One stored row is identified by all three components. Player alone is not
#: enough: a pitcher with repaired rows in several seasons would otherwise map
#: every season to whichever row was resolved last, silently leaving the other
#: seasons untouched while reporting them as written.
RowKey = tuple[int, int, str]


def _key(entry: dict[str, Any]) -> RowKey:
    return (int(entry["player_id"]), int(entry["season"]), str(entry["league"]))


def _row_ids(conn: Connection, planned: list[dict[str, Any]]) -> dict[RowKey, int]:
    """Resolve each planned (player, season, league) to exactly one stored row id.

    A player-season with several stored rows was excluded from the safe class
    by the audit, but this resolves ids explicitly rather than assuming one:
    an ambiguous key raises instead of picking a row.
    """
    resolved: dict[RowKey, int] = {}
    for entry in planned:
        ids = (
            conn.execute(
                text(
                    """
                    SELECT id FROM player_season_pitching
                    WHERE player_id = :player_id AND season = :season AND league = :league
                    ORDER BY id
                    """,
                ),
                {"player_id": entry["player_id"], "season": entry["season"], "league": entry["league"]},
            )
            .scalars()
            .all()
        )
        if len(ids) != 1:
            msg = (
                f"player {entry['player_id']} season {entry['season']}: expected one stored row, "
                f"found {len(ids)} -- refusing rather than choosing one"
            )
            raise RuntimeError(msg)
        resolved[_key(entry)] = int(ids[0])
    return resolved


def _write_backup(
    planned: list[dict[str, Any]],
    row_ids: dict[RowKey, int],
    backup_dir: Path,
) -> Path:
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"pitching_decision_repair_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "row_id",
                "player_id",
                "season",
                "league",
                "source",
                "team_code",
                "classification",
                "game_rows",
                "column",
                "old_value",
                "new_value",
                "decisions",
                "snapshots",
            ],
        )
        for entry in planned:
            for column, (old, new) in entry["changes"].items():
                writer.writerow(
                    [
                        row_ids[_key(entry)],
                        entry["player_id"],
                        entry["season"],
                        entry["league"],
                        entry["source"],
                        entry["team_code"],
                        entry["classification"],
                        entry["game_rows"],
                        column,
                        old,
                        new,
                        entry["decisions"],
                        entry["snapshots"],
                    ],
                )
    return path


def _apply(conn: Connection, planned: list[dict[str, Any]], row_ids: dict[RowKey, int]) -> int:
    written = 0
    for entry in planned:
        assignments = ", ".join(f"{column} = :{column}" for column in entry["changes"])
        params: dict[str, Any] = {column: new for column, (_old, new) in entry["changes"].items()}
        params["row_id"] = row_ids[_key(entry)]
        conn.execute(text(f"UPDATE player_season_pitching SET {assignments} WHERE id = :row_id"), params)
        written += 1
    return written


def _write_plan_csv(planned: list[dict[str, Any]], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["player_id", "season", "league", "source", "column", "old_value", "new_value"])
        for entry in planned:
            for column, (old, new) in entry["changes"].items():
                writer.writerow(
                    [entry["player_id"], entry["season"], entry["league"], entry["source"], column, old, new],
                )


def _run(
    conn: Connection,
    *,
    classification: str,
    apply: bool,
    backup_dir: Path,
    output: Path | None,
) -> int:
    if not apply and conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '1800s'"))
    planned = plan_repairs(build_report(conn), classification)

    column_counts: dict[str, int] = {}
    for entry in planned:
        for column in entry["changes"]:
            column_counts[column] = column_counts.get(column, 0) + 1
    sys.stdout.write(f"class {classification}: {len(planned)} row(s) to change\n")
    for column in sorted(column_counts):
        sys.stdout.write(f"  {column}: {column_counts[column]} row(s)\n")

    if output is not None and planned:
        _write_plan_csv(planned, output)
        sys.stdout.write(f"wrote {output}\n")

    if not planned:
        sys.stdout.write("nothing to repair -- the class is empty (already applied or never present)\n")
        return 0
    if not apply:
        sys.stdout.write("dry run: no rows written (pass --apply with the guard to write)\n")
        return 0

    row_ids = _row_ids(conn, planned)
    backup = _write_backup(planned, row_ids, backup_dir)
    sys.stdout.write(f"backup written: {backup}\n")
    written = _apply(conn, planned, row_ids)
    conn.commit()
    sys.stdout.write(f"applied {written} row(s)\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded repair when ``--apply`` is allowed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--apply", action="store_true", help=f"Write the repair. Requires {GUARD_ENV}=1.")
    parser.add_argument(
        "--classification",
        default=CLASS_DECISION,
        choices=APPLICABLE_CLASSES,
        help="Which class of audited rows to repair.",
    )
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--output", type=Path, default=None, help="Write the planned diff as CSV.")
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

    engine = create_engine(database_url)
    with engine.connect() as conn:
        return _run(
            conn,
            classification=args.classification,
            apply=args.apply,
            backup_dir=args.backup_dir,
            output=args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
