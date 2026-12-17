"""Backfill lost walks/home runs on ``player_season_pitching`` rows from game rows.

Why this exists
---------------
The historical game-detail payloads print a pitcher's walks and home runs in
the ``4사구``/``홈런`` extra fields, but the stored season rows lost both
(``walks_allowed`` and ``home_runs_allowed`` read 0 while the pitcher has
hundreds of innings). The game rows still carry the values in
``game_pitching_stats.extra_stats``; the season aggregate never saw them.

This tool sums the game rows for a player-season and fills the season row only
when the game rows actually account for the season:

* inning coverage -- the game rows must cover at least ``--coverage`` of the
  stored season innings (a partial set of games is a lower bound, not a total);
* keyed coverage -- the same share of innings must come from rows that carry
  the ``4사구``/``홈런`` field, otherwise a missing field is mistaken for zero.

Both are required per key, so a season whose game rows are complete but whose
extra fields are missing is left alone instead of being undercounted.

What is written
---------------
Only ``walks_allowed`` and ``home_runs_allowed``, only on rows where the stored
value is 0/NULL and the game sum is greater than 0. The pre-image is re-read in
the write transaction and compared with the plan; a row that changed in between
aborts the run without writing. A backup CSV is written first.

Safety
------
The dry run is the default. ``--apply`` requires
``KBO_ALLOW_PITCHING_WALKS_BACKFILL=1`` and is refused with exit code 3 otherwise.

Usage
-----
  python3 -m scripts.maintenance.backfill_pitching_walks_from_game_rows
  KBO_ALLOW_PITCHING_WALKS_BACKFILL=1 python3 -m scripts.maintenance.backfill_pitching_walks_from_game_rows --apply
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from src.constants import KST

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

GUARD_ENV = "KBO_ALLOW_PITCHING_WALKS_BACKFILL"
DEFAULT_BACKUP_DIR = Path("data/repair_backups")
DEFAULT_MIN_INNINGS_OUTS = 90
DEFAULT_COVERAGE = 0.95

#: ``extra_stats`` key -> stored column it backfills.
EXTRA_KEY_TO_COLUMN: dict[str, str] = {"4사구": "walks_allowed", "홈런": "home_runs_allowed"}


@dataclass(frozen=True)
class PlannedFill:
    """One season column whose stored zero the game rows contradict."""

    row_id: int
    player_id: int
    season: int
    column: str
    stored: Any
    game_sum: int
    innings_coverage: float
    keyed_coverage: float
    game_rows: int

    @property
    def key(self) -> str:
        return f"{self.row_id}:{self.column}"


@dataclass(frozen=True)
class Candidate:
    """A season row and the game-row evidence gathered for it."""

    row_id: int
    player_id: int
    season: int
    innings_outs: int
    stored: dict[str, Any]
    game_rows: int
    game_outs: int
    keyed_outs: dict[str, int]
    sums: dict[str, int]

    def coverage(self) -> float:
        return self.game_outs / self.innings_outs if self.innings_outs else 0.0

    def keyed_coverage(self, column: str) -> float:
        return self.keyed_outs.get(column, 0) / self.innings_outs if self.innings_outs else 0.0


def _json_number(key: str, dialect: str) -> str:
    if dialect == "postgresql":
        return f"COALESCE((gps.extra_stats->>'{key}')::numeric, 0)"
    return f"COALESCE(CAST(json_extract(gps.extra_stats, '$.\"{key}\"') AS REAL), 0)"


def _json_present(key: str, dialect: str) -> str:
    if dialect == "postgresql":
        return f"(gps.extra_stats->>'{key}') IS NOT NULL"
    return f"json_extract(gps.extra_stats, '$.\"{key}\"') IS NOT NULL"


def load_candidates(
    conn: Connection,
    *,
    min_innings_outs: int = DEFAULT_MIN_INNINGS_OUTS,
) -> list[Candidate]:
    """Read season rows with a lost walks total and the matching game-row sums."""
    dialect = conn.dialect.name
    sums = ",\n".join(
        f"                   SUM({_json_number(key, dialect)}) AS sum_{column},\n"
        f"                   SUM(CASE WHEN {_json_present(key, dialect)} "
        f"THEN COALESCE(gps.innings_outs, 0) ELSE 0 END) AS keyed_{column}"
        for key, column in EXTRA_KEY_TO_COLUMN.items()
    )
    query = f"""
        WITH candidates AS (
            SELECT id, player_id, season, innings_outs, walks_allowed, home_runs_allowed
            FROM player_season_pitching
            WHERE league = 'REGULAR'
              AND innings_outs >= :min_innings_outs
              AND COALESCE(walks_allowed, 0) = 0
        ), evidence AS (
            SELECT gps.player_id, ks.season_year AS season,
                   COUNT(*) AS game_rows,
                   SUM(COALESCE(gps.innings_outs, 0)) AS game_outs,
{sums}
            FROM game_pitching_stats gps
            JOIN game gm ON gm.game_id = gps.game_id
            JOIN kbo_seasons ks ON ks.season_id = gm.season_id
            WHERE gps.player_id IN (SELECT player_id FROM candidates)
              AND ks.league_type_name = '정규시즌'
            GROUP BY 1, 2
        )
        SELECT c.id, c.player_id, c.season, c.innings_outs, c.walks_allowed, c.home_runs_allowed,
               e.game_rows, e.game_outs,
               e.keyed_walks_allowed, e.sum_walks_allowed,
               e.keyed_home_runs_allowed, e.sum_home_runs_allowed
        FROM candidates c
        LEFT JOIN evidence e ON e.player_id = c.player_id AND e.season = c.season
        ORDER BY c.id
    """
    candidates: list[Candidate] = []
    for row in conn.execute(text(query), {"min_innings_outs": min_innings_outs}).mappings():
        candidates.append(
            Candidate(
                row_id=int(row["id"]),
                player_id=int(row["player_id"]),
                season=int(row["season"]),
                innings_outs=int(row["innings_outs"] or 0),
                stored={"walks_allowed": row["walks_allowed"], "home_runs_allowed": row["home_runs_allowed"]},
                game_rows=int(row["game_rows"] or 0),
                game_outs=int(row["game_outs"] or 0),
                keyed_outs={column: int(row[f"keyed_{column}"] or 0) for column in EXTRA_KEY_TO_COLUMN.values()},
                sums={column: int(row[f"sum_{column}"] or 0) for column in EXTRA_KEY_TO_COLUMN.values()},
            )
        )
    return candidates


def plan_fills(
    candidates: list[Candidate],
    *,
    coverage: float = DEFAULT_COVERAGE,
    max_coverage: float | None = None,
) -> list[PlannedFill]:
    """Keep only the fills whose game evidence covers the season for that key."""
    planned: list[PlannedFill] = []
    for candidate in candidates:
        if candidate.innings_outs <= 0 or candidate.game_rows <= 0:
            continue
        innings_coverage = candidate.coverage()
        if innings_coverage < coverage:
            continue
        if max_coverage is not None and innings_coverage > max_coverage:
            continue
        for column in EXTRA_KEY_TO_COLUMN.values():
            if candidate.stored[column] not in (None, 0):
                continue
            game_sum = candidate.sums[column]
            keyed_coverage = candidate.keyed_coverage(column)
            if game_sum <= 0 or keyed_coverage < coverage:
                continue
            planned.append(
                PlannedFill(
                    row_id=candidate.row_id,
                    player_id=candidate.player_id,
                    season=candidate.season,
                    column=column,
                    stored=candidate.stored[column],
                    game_sum=game_sum,
                    innings_coverage=innings_coverage,
                    keyed_coverage=keyed_coverage,
                    game_rows=candidate.game_rows,
                )
            )
    return planned


def write_backup(fills: list[PlannedFill], backup_dir: Path) -> Path:
    """Write the pre-image of every planned fill before anything is updated."""
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    path = backup_dir / f"pitching_walks_backfill_{stamp}.csv"
    backup_dir.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["row_id", "player_id", "season", "column", "stored_value", "game_sum"])
        for fill in fills:
            writer.writerow([fill.row_id, fill.player_id, fill.season, fill.column, fill.stored, fill.game_sum])
    return path


def apply_fills(conn: Connection, fills: list[PlannedFill]) -> int:
    """Re-verify the pre-image, then update the planned columns row by row."""
    by_row: dict[int, list[PlannedFill]] = {}
    for fill in fills:
        by_row.setdefault(fill.row_id, []).append(fill)

    for row_id, row_fills in by_row.items():
        current = (
            conn.execute(text("SELECT * FROM player_season_pitching WHERE id = :row_id"), {"row_id": row_id})
            .mappings()
            .first()
        )
        if current is None:
            msg = f"player_season_pitching id={row_id} disappeared after planning"
            raise RuntimeError(msg)
        for fill in row_fills:
            if (current[fill.column] or 0) != (fill.stored or 0):
                msg = (
                    f"id={row_id} {fill.column} changed after planning "
                    f"(planned from {fill.stored!r}, now {current[fill.column]!r}) -- re-run the dry run"
                )
                raise RuntimeError(msg)

    for row_id, row_fills in by_row.items():
        assignments = ", ".join(f"{fill.column} = :{fill.column}" for fill in row_fills)
        params: dict[str, Any] = {fill.column: fill.game_sum for fill in row_fills}
        params["row_id"] = row_id
        conn.execute(
            text(f"UPDATE player_season_pitching SET {assignments} WHERE id = :row_id"),
            params,
        )
    return len(by_row)


def _write_plan_csv(fills: list[PlannedFill], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "row_id",
                "player_id",
                "season",
                "column",
                "stored_value",
                "game_sum",
                "innings_coverage",
                "keyed_coverage",
                "game_rows",
            ],
        )
        for fill in fills:
            writer.writerow(
                [
                    fill.row_id,
                    fill.player_id,
                    fill.season,
                    fill.column,
                    fill.stored,
                    fill.game_sum,
                    f"{fill.innings_coverage:.4f}",
                    f"{fill.keyed_coverage:.4f}",
                    fill.game_rows,
                ],
            )


def _run(
    conn: Connection,
    *,
    min_innings_outs: int,
    coverage: float,
    max_coverage: float | None,
    apply: bool,
    backup_dir: Path,
    output: Path | None,
) -> int:
    if not apply and conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '1800s'"))

    candidates = load_candidates(conn, min_innings_outs=min_innings_outs)
    fills = plan_fills(candidates, coverage=coverage, max_coverage=max_coverage)
    by_column: dict[str, int] = {}
    for fill in fills:
        by_column[fill.column] = by_column.get(fill.column, 0) + 1
    upper = f"{max_coverage:.0%}" if max_coverage is not None else "inf"
    sys.stdout.write(
        f"{len(candidates)} candidate row(s); {len({fill.row_id for fill in fills})} row(s), "
        f"{len(fills)} fill(s) at coverage in [{coverage:.0%}, {upper}]\n",
    )
    for column in sorted(by_column):
        sys.stdout.write(f"  {column}: {by_column[column]}\n")
    for fill in fills:
        sys.stdout.write(
            f"  id={fill.row_id} player={fill.player_id} season={fill.season} {fill.column}: "
            f"{fill.stored!r} -> {fill.game_sum} (innings {fill.innings_coverage:.2%}, "
            f"keyed {fill.keyed_coverage:.2%}, {fill.game_rows} game rows)\n",
        )

    if output is not None and fills:
        _write_plan_csv(fills, output)
        sys.stdout.write(f"wrote {output}\n")

    if not fills:
        sys.stdout.write("nothing to fill -- no candidate has complete enough game evidence\n")
        return 0
    if not apply:
        sys.stdout.write("dry run: no rows written (pass --apply with the guard to write)\n")
        return 0

    backup = write_backup(fills, backup_dir)
    sys.stdout.write(f"backup written: {backup}\n")
    written = apply_fills(conn, fills)
    conn.commit()
    sys.stdout.write(f"applied {written} row(s)\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the dry run, or the guarded backfill when ``--apply`` is allowed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--min-innings-outs", type=int, default=DEFAULT_MIN_INNINGS_OUTS)
    parser.add_argument(
        "--coverage",
        type=float,
        default=DEFAULT_COVERAGE,
        help="Minimum share of the season innings the game rows must account for.",
    )
    parser.add_argument(
        "--max-coverage",
        type=float,
        default=None,
        help="Maximum share of the season innings the game rows may account for (excludes over-count).",
    )
    parser.add_argument("--apply", action="store_true", help=f"Write the fills. Requires {GUARD_ENV}=1.")
    parser.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--output", type=Path, default=None, help="Write the planned fills as CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    if not 0.0 < args.coverage <= 1.0:
        parser.error("--coverage must be in (0, 1]")
    if args.max_coverage is not None and args.max_coverage < args.coverage:
        parser.error("--max-coverage must not be below --coverage")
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
            min_innings_outs=args.min_innings_outs,
            coverage=args.coverage,
            max_coverage=args.max_coverage,
            apply=args.apply,
            backup_dir=args.backup_dir,
            output=args.output,
        )


if __name__ == "__main__":
    raise SystemExit(main())
