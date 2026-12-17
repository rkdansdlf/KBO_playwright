"""Apply externally verified pitching values to impossible ``player_season_pitching`` rows.

Why this exists
---------------
``repair_pitching_decision_rows`` repairs what the stored data can prove: the
season ``decision`` counts and the snapshot maxima. A row with no game rows at
all is ``UNVERIFIED`` there -- it has no independent derivation -- and the tool
refuses it on purpose. The only remaining evidence for such a row is an external
record (KBO archive, Baseball-Reference, a contemporaneous article), which a
person has to collect and judge.

The operator's judgement lives in ``data/manifests/t2_pitching_external_comparison_template.csv``:
every stored column is prefilled, and only ``공식값`` and ``판정`` are written by
hand. ``공식값`` is a ``KEY=value;`` string (``W=10;L=9;SV=0;IP=164⅔(494 outs)``);
``IP`` must carry an explicit ``(N outs)`` because a decimal innings figure is
ambiguous between baseball notation and a rounded fraction.

What is written
---------------
Only the columns named on the command line (default: the decision columns
``wins,losses,saves,holds``), and only where the official value differs from the
stored one. The row is re-read inside the write transaction and the pre-image is
compared with the plan; if anything changed since the plan was made the run
aborts without writing. A per-column backup CSV is written before the update.

Safety
------
The dry run is the default and needs nothing. ``--apply`` requires
``KBO_ALLOW_EXTERNAL_PITCHING_REPAIR=1`` and is refused with exit code 3 otherwise.

Usage
-----
  python3 -m scripts.maintenance.apply_external_pitching_values --csv <path>
  KBO_ALLOW_EXTERNAL_PITCHING_REPAIR=1 python3 -m scripts.maintenance.apply_external_pitching_values --csv <path> --apply
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from src.constants import KST

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

GUARD_ENV = "KBO_ALLOW_EXTERNAL_PITCHING_REPAIR"
DEFAULT_CSV = Path("data/manifests/t2_pitching_external_comparison_template.csv")
DEFAULT_BACKUP_DIR = Path("data/repair_backups")

#: ``공식값`` key -> stored column. Only these columns can be written.
COLUMN_MAP: dict[str, str] = {
    "G": "games",
    "GS": "games_started",
    "W": "wins",
    "L": "losses",
    "SV": "saves",
    "HLD": "holds",
    "IP": "innings_outs",
    "H": "hits_allowed",
    "HR": "home_runs_allowed",
    "BB": "walks_allowed",
    "SO": "strikeouts",
    "R": "runs_allowed",
    "ER": "earned_runs",
    "ERA": "era",
    "WHIP": "whip",
}

WRITABLE_COLUMNS = frozenset(COLUMN_MAP.values())
INTEGER_COLUMNS = WRITABLE_COLUMNS - {"era", "whip"}
DECISION_COLUMNS = ("wins", "losses", "saves", "holds")
_IP_OUTS_PATTERN = re.compile(r"\((\d+)\s*outs\)")


@dataclass(frozen=True)
class PlannedChange:
    """One column of one row that the official record disagrees with."""

    row_id: int
    player_id: int
    season: int
    column: str
    stored: Any
    official: Any


def parse_columns(raw: str) -> tuple[str, ...]:
    """Validate a comma-separated column list against the writable set."""
    columns = tuple(part.strip() for part in raw.split(",") if part.strip())
    unknown = sorted(column for column in columns if column not in WRITABLE_COLUMNS)
    if unknown:
        msg = f"unknown column(s) {', '.join(unknown)}; choose from {', '.join(sorted(WRITABLE_COLUMNS))}"
        raise ValueError(msg)
    return columns


def parse_official_values(raw: str) -> dict[str, Any]:
    """Parse a ``KEY=value;`` official record into stored-column values.

    ``?`` means "not sourced" and is skipped rather than written as zero.
    """
    values: dict[str, Any] = {}
    for raw_part in raw.split(";"):
        part = raw_part.strip()
        if not part:
            continue
        key, separator, value = part.partition("=")
        if not separator:
            msg = f"official value {part!r} is not KEY=value"
            raise ValueError(msg)
        key = key.strip()
        value = value.strip()
        column = COLUMN_MAP.get(key)
        if column is None:
            msg = f"unknown official key {key!r}"
            raise ValueError(msg)
        if value in ("", "?"):
            continue
        if column == "innings_outs":
            match = _IP_OUTS_PATTERN.search(value)
            if match is None:
                msg = f"IP {value!r} needs an explicit out count, e.g. '38(114 outs)'"
                raise ValueError(msg)
            values[column] = int(match.group(1))
        elif column in INTEGER_COLUMNS:
            values[column] = int(value)
        else:
            values[column] = float(value)
    return values


def _differs(stored: Any, official: Any) -> bool:
    if stored is None:
        return True
    if isinstance(official, int):
        return int(stored) != official
    return abs(float(stored) - float(official)) > 1e-6


def _unchanged(current: Any, planned: Any) -> bool:
    if current is None or planned is None:
        return current is planned
    if isinstance(planned, int):
        return int(current) == planned
    return abs(float(current) - float(planned)) <= 1e-6


def plan_changes(conn: Connection, csv_path: Path, columns: tuple[str, ...]) -> list[PlannedChange]:
    """Compare the official record with the stored rows, without writing."""
    planned: list[PlannedChange] = []
    with csv_path.open(encoding="utf-8", newline="") as handle:
        for index, row in enumerate(csv.DictReader(handle), start=2):
            raw_id = (row.get("id") or "").strip()
            if not raw_id:
                continue
            row_id = int(raw_id)
            stored = (
                conn.execute(text("SELECT * FROM player_season_pitching WHERE id = :row_id"), {"row_id": row_id})
                .mappings()
                .first()
            )
            if stored is None:
                msg = f"line {index}: player_season_pitching id={row_id} does not exist"
                raise RuntimeError(msg)
            for field in ("player_id", "season"):
                expected = (row.get(field) or "").strip()
                if expected and expected != str(stored[field]):
                    msg = (
                        f"line {index}: {field} {expected} in the CSV but {stored[field]} in the database "
                        "-- the template is stale, regenerate it"
                    )
                    raise RuntimeError(msg)
            official = parse_official_values(row.get("공식값") or "")
            for column in columns:
                if column not in official:
                    continue
                if _differs(stored[column], official[column]):
                    planned.append(
                        PlannedChange(
                            row_id=row_id,
                            player_id=int(stored["player_id"]),
                            season=int(stored["season"]),
                            column=column,
                            stored=stored[column],
                            official=official[column],
                        )
                    )
    return planned


def write_backup(changes: list[PlannedChange], backup_dir: Path) -> Path:
    """Write the pre-image of every planned change before anything is updated."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"external_pitching_values_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["row_id", "player_id", "season", "column", "stored_value", "official_value"])
        for change in changes:
            writer.writerow(
                [change.row_id, change.player_id, change.season, change.column, change.stored, change.official],
            )
    return path


def apply_changes(conn: Connection, changes: list[PlannedChange]) -> int:
    """Re-verify the pre-image, then update the planned columns row by row."""
    by_row: dict[int, list[PlannedChange]] = {}
    for change in changes:
        by_row.setdefault(change.row_id, []).append(change)

    for row_id, row_changes in by_row.items():
        current = (
            conn.execute(text("SELECT * FROM player_season_pitching WHERE id = :row_id"), {"row_id": row_id})
            .mappings()
            .first()
        )
        if current is None:
            msg = f"player_season_pitching id={row_id} disappeared after planning"
            raise RuntimeError(msg)
        for change in row_changes:
            if not _unchanged(current[change.column], change.stored):
                msg = (
                    f"id={row_id} {change.column} changed after planning "
                    f"(planned from {change.stored!r}, now {current[change.column]!r}) -- re-run the dry run"
                )
                raise RuntimeError(msg)

    for row_id, row_changes in by_row.items():
        assignments = ", ".join(f"{change.column} = :{change.column}" for change in row_changes)
        params: dict[str, Any] = {change.column: change.official for change in row_changes}
        params["row_id"] = row_id
        conn.execute(
            text(f"UPDATE player_season_pitching SET {assignments} WHERE id = :row_id"),
            params,
        )
    return len(by_row)


def _write_plan_csv(changes: list[PlannedChange], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["row_id", "player_id", "season", "column", "stored_value", "official_value"])
        for change in changes:
            writer.writerow(
                [change.row_id, change.player_id, change.season, change.column, change.stored, change.official],
            )


def _run(
    conn: Connection,
    *,
    csv_path: Path,
    columns: tuple[str, ...],
    apply: bool,
    backup_dir: Path,
    output: Path | None,
) -> int:
    if not apply and conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '1800s'"))

    changes = plan_changes(conn, csv_path, columns)
    by_column: dict[str, int] = {}
    for change in changes:
        by_column[change.column] = by_column.get(change.column, 0) + 1
    sys.stdout.write(f"{len({change.row_id for change in changes})} row(s), {len(changes)} column change(s)\n")
    for column in sorted(by_column):
        sys.stdout.write(f"  {column}: {by_column[column]}\n")
    for change in changes:
        sys.stdout.write(
            f"  id={change.row_id} player={change.player_id} season={change.season} "
            f"{change.column}: {change.stored!r} -> {change.official!r}\n",
        )

    if output is not None and changes:
        _write_plan_csv(changes, output)
        sys.stdout.write(f"wrote {output}\n")

    if not changes:
        sys.stdout.write("nothing to change -- the official record agrees with the stored values\n")
        return 0
    if not apply:
        sys.stdout.write("dry run: no rows written (pass --apply with the guard to write)\n")
        return 0

    backup = write_backup(changes, backup_dir)
    sys.stdout.write(f"backup written: {backup}\n")
    written = apply_changes(conn, changes)
    conn.commit()
    sys.stdout.write(f"applied {written} row(s)\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded update when ``--apply`` is allowed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV, help="External comparison template.")
    parser.add_argument(
        "--columns",
        default=",".join(DECISION_COLUMNS),
        help=f"Comma-separated stored columns to update (default: {','.join(DECISION_COLUMNS)}).",
    )
    parser.add_argument("--apply", action="store_true", help=f"Write the update. Requires {GUARD_ENV}=1.")
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--output", type=Path, default=None, help="Write the planned diff as CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    try:
        columns = parse_columns(args.columns)
    except ValueError as exc:
        parser.error(str(exc))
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
            csv_path=args.csv,
            columns=columns,
            apply=args.apply,
            backup_dir=args.backup_dir,
            output=args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
