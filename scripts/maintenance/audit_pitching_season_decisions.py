"""Read-only audit of physically impossible player_season_pitching decision rows.

Why this exists
---------------
The per-game pitching columns ``wins``/``losses``/``saves``/``holds`` in
``game_pitching_stats`` do not hold that game's decision. The boxscore prints
each pitcher's season-to-date totals, so a closer's rows read W=4,5,6,... and
S=6,7,8,... as the season advances. A legacy aggregator summed those columns
as if they were per-game decisions, producing season rows such as 377 wins and
761 saves in 66 appearances. The current aggregator counts the ``decision``
column instead and no longer reproduces the defect; the stored rows remain.

One appearance yields at most one decision (W/L/S/H are mutually exclusive)
and at most one start, so a row violating those bounds is impossible however
it was written. This script lists every such row -- plus rows whose wins or
losses alone exceed any KBO season -- and classifies what a repair could use
as evidence:

``RECOMPUTABLE_DECISION``
    The season's ``decision`` column is populated and the decision counts
    agree with the snapshot maxima. Two independent derivations of the same
    totals.
``RECOMPUTABLE_DECISION_REVIEW``
    Decision counts are derivable but disagree with the snapshot maxima, or
    the player has several stored rows for the season. Needs a human look
    before any value is proposed for application.
``RECOMPUTABLE_SNAPSHOT_REVIEW``
    The season has no usable ``decision`` column (2024 is 0% populated), but
    the snapshots are monotonic and their maxima are plausible season totals.
``UNVERIFIED``
    No game rows, or the snapshots are neither monotonic nor plausible, so
    there is no evidence to recompute from. These rows need an external
    source (official archive / profile crawl), not a derivation.

The script is strictly read-only: it opens a read-only transaction on
PostgreSQL and never issues a write on any dialect. Applying a repair is a
separate, separately approved step; this report is its input.

Usage:
------
  python3 -m scripts.maintenance.audit_pitching_season_decisions
      [--database-url URL] [--output PATH.csv]
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

#: Below this share of a season's regular-season pitching rows carrying a
#: ``decision``, the column cannot represent the season's decisions. Healthy
#: seasons sit at 30-42% (only decision appearances are flagged); 2010 reads
#: 0.5% and 2024 reads 0%, i.e. the column was not populated at all.
DECISION_COVERAGE_FLOOR = 0.10

#: No KBO regular season has produced 31 wins or losses... in fact no season
#: record approaches it, so a stored value past this line is implausible even
#: when the sum bound passes (a 40-win row in 58 appearances). Such rows join
#: the audit universe without joining the gate: the gate asserts impossibility,
#: this line only widens the report.
IMPLAUSIBLE_DECISION_LINE = 30

CLASS_DECISION = "RECOMPUTABLE_DECISION"
CLASS_DECISION_REVIEW = "RECOMPUTABLE_DECISION_REVIEW"
CLASS_SNAPSHOT_REVIEW = "RECOMPUTABLE_SNAPSHOT_REVIEW"
CLASS_UNVERIFIED = "UNVERIFIED"

_UNIVERSE_SQL = """
    SELECT id, player_id, season, league, source,
           COALESCE(canonical_team_code, team_code) AS team_code,
           games, games_started, wins, losses, saves, holds
    FROM player_season_pitching
    WHERE league = 'REGULAR'
      AND (
          COALESCE(wins, 0) + COALESCE(losses, 0) + COALESCE(saves, 0) + COALESCE(holds, 0)
              > COALESCE(games, 0)
          OR COALESCE(games_started, 0) > COALESCE(games, 0)
          OR COALESCE(wins, 0) < 0 OR COALESCE(losses, 0) < 0
          OR COALESCE(saves, 0) < 0 OR COALESCE(holds, 0) < 0
          OR COALESCE(games, 0) < 0 OR COALESCE(games_started, 0) < 0
          OR wins > :implausible_line OR losses > :implausible_line
      )
    ORDER BY season, player_id, id
"""

_SEASON_COVERAGE_SQL = """
    SELECT ks.season_year AS season,
           COUNT(*) AS pitching_rows,
           COUNT(gps.decision) AS decision_rows
    FROM game_pitching_stats gps
    JOIN game gm ON gm.game_id = gps.game_id
    JOIN kbo_seasons ks ON ks.season_id = gm.season_id
    WHERE ks.league_type_name = '정규시즌'
    GROUP BY ks.season_year
"""

_EVIDENCE_SQL = """
    SELECT gps.player_id AS player_id,
           ks.season_year AS season,
           COUNT(*) AS game_rows,
           COUNT(*) FILTER (WHERE gps.decision = 'W') AS dec_wins,
           COUNT(*) FILTER (WHERE gps.decision = 'L') AS dec_losses,
           COUNT(*) FILTER (WHERE gps.decision = 'S') AS dec_saves,
           COUNT(*) FILTER (WHERE gps.decision = 'H') AS dec_holds,
           SUM(CASE WHEN gps.is_starting THEN 1 ELSE 0 END) AS games_started
    FROM game_pitching_stats gps
    JOIN game gm ON gm.game_id = gps.game_id
    JOIN kbo_seasons ks ON ks.season_id = gm.season_id
    WHERE ks.league_type_name = '정규시즌'
      AND gps.player_id IS NOT NULL
    GROUP BY gps.player_id, ks.season_year
"""

_SEQUENCE_SQL = """
    SELECT gps.game_id,
           COALESCE(gps.team_code, '') AS team_code,
           gps.wins, gps.losses, gps.saves, gps.holds
    FROM game_pitching_stats gps
    JOIN game gm ON gm.game_id = gps.game_id
    JOIN kbo_seasons ks ON ks.season_id = gm.season_id
    WHERE gps.player_id = :player_id
      AND ks.league_type_name = '정규시즌'
      AND ks.season_year = :season
    ORDER BY gps.game_id
"""

#: Snapshot columns that hold season-to-date totals.
SNAPSHOT_COLUMNS = ("wins", "losses", "saves", "holds")


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _plain_int(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _is_monotonic(values: list[int | None]) -> bool:
    """Check whether every observed snapshot value is >= the previous observed one."""
    seen: list[int] = []
    for value in values:
        if value is None:
            continue
        if seen and value < seen[-1]:
            return False
        seen.append(value)
    return True


def team_interval_snapshot_maxima(
    sequence: list[Any],
) -> tuple[tuple[int | None, ...] | None, bool]:
    """Season snapshot totals summed over contiguous team intervals.

    The snapshot columns are season-to-date totals *per team*: when a player
    changes teams the counter restarts, so the season total is the sum of each
    interval's maximum, not one global maximum. Within one interval the
    sequence must still be non-decreasing; a reset without a team change is a
    data defect, not a new interval, so it keeps the interval non-monotonic.

    Args:
        sequence: Per-appearance rows ordered by game id, with ``team_code``
            and the ``SNAPSHOT_COLUMNS`` values.

    Returns:
        ``(maxima, monotonic)`` where ``maxima`` is a (W, L, S, H) tuple or
        None when no interval observed a value.

    """
    intervals: list[list[Any]] = []
    current_team: Any = object()
    for entry in sequence:
        team = entry["team_code"]
        if not intervals or team != current_team:
            intervals.append([])
            current_team = team
        intervals[-1].append(entry)

    totals: dict[str, int | None] = dict.fromkeys(SNAPSHOT_COLUMNS)
    monotonic = True
    for interval in intervals:
        for column in SNAPSHOT_COLUMNS:
            values = [_int_or_none(entry[column]) for entry in interval]
            if not _is_monotonic(values):
                monotonic = False
            observed = [value for value in values if value is not None]
            if not observed:
                continue
            maximum = max(observed)
            totals[column] = maximum if totals[column] is None else totals[column] + maximum

    maxima = tuple(totals[column] for column in SNAPSHOT_COLUMNS)
    return (None if all(value is None for value in maxima) else maxima), monotonic


def classify(
    *,
    game_rows: int,
    decision_counts: tuple[int, int, int, int] | None,
    snapshot_maxima: tuple[int | None, int | None, int | None, int | None] | None,
    snapshot_monotonic: bool,
    season_decision_coverage: float,
    multiple_stored_rows: bool,
) -> tuple[str, tuple[int, int, int, int] | None, str]:
    """Classify one stored row and propose replacement decisions when evidence allows.

    Args:
        game_rows: Regular-season game-level rows for this player and season.
        decision_counts: (W, L, S, H) counted from the ``decision`` column, or
            None when the season's column is judged unpopulated.
        snapshot_maxima: (W, L, S, H) maxima of the cumulative snapshot columns.
        snapshot_monotonic: Whether every snapshot column is non-decreasing
            across the season's games in game-id order.
        season_decision_coverage: Share of the season's pitching rows carrying
            a decision, computed by the caller.
        multiple_stored_rows: Whether more than one stored row exists for this
            player, season and league, so a player-season total cannot be
            assigned to this row without choosing between rows.

    Returns:
        (classification, proposed (W, L, S, H) or None, reason).

    """
    if game_rows == 0:
        return CLASS_UNVERIFIED, None, "no regular-season game rows for this player-season"

    if season_decision_coverage >= DECISION_COVERAGE_FLOOR and decision_counts is not None:
        snapshot_agrees = (
            snapshot_maxima is not None and tuple(_plain_int(value) for value in snapshot_maxima) == decision_counts
        )
        if multiple_stored_rows:
            return (
                CLASS_DECISION_REVIEW,
                decision_counts,
                "decision counts derivable but several stored rows share this player-season",
            )
        if snapshot_agrees:
            return CLASS_DECISION, decision_counts, "decision counts agree with snapshot maxima"
        return (
            CLASS_DECISION_REVIEW,
            decision_counts,
            "decision counts derivable but disagree with snapshot maxima",
        )

    if snapshot_maxima is None:
        return CLASS_UNVERIFIED, None, "decision column unpopulated and no snapshot values"
    proposed: tuple[int, int, int, int] = (
        _plain_int(snapshot_maxima[0]),
        _plain_int(snapshot_maxima[1]),
        _plain_int(snapshot_maxima[2]),
        _plain_int(snapshot_maxima[3]),
    )
    if not snapshot_monotonic:
        return CLASS_UNVERIFIED, None, "decision column unpopulated and snapshots are not monotonic"
    if sum(proposed) > game_rows:
        return CLASS_UNVERIFIED, None, "decision column unpopulated and snapshot maxima exceed appearances"
    return (
        CLASS_SNAPSHOT_REVIEW,
        proposed,
        "decision column unpopulated; snapshot maxima are monotonic and plausible",
    )


def build_report(conn: Connection) -> list[dict[str, Any]]:
    """Build the audit rows for every impossible or implausible stored row.

    Read-only: only SELECTs are issued. On PostgreSQL the caller is expected
    to have opened a read-only transaction (see ``main``).
    """
    stored_rows = (
        conn.execute(
            text(_UNIVERSE_SQL),
            {"implausible_line": IMPLAUSIBLE_DECISION_LINE},
        )
        .mappings()
        .all()
    )

    coverage_by_season: dict[int, float] = {}
    for row in conn.execute(text(_SEASON_COVERAGE_SQL)).mappings().all():
        total = _plain_int(row["pitching_rows"])
        coverage_by_season[int(row["season"])] = (_plain_int(row["decision_rows"]) / total) if total else 0.0

    evidence_by_key: dict[tuple[int, int], Any] = {}
    for row in conn.execute(text(_EVIDENCE_SQL)).mappings().all():
        evidence_by_key[(int(row["player_id"]), int(row["season"]))] = row

    rows_per_key: Counter[tuple[int, int]] = Counter((int(row["player_id"]), int(row["season"])) for row in stored_rows)

    # Sequences are fetched only for universe players -- a few thousand rows --
    # rather than materialising every pitching row in Python.
    sequences: dict[tuple[int, int], list[Any]] = {}
    for player_id, season in rows_per_key:
        sequences[(player_id, season)] = (
            conn.execute(
                text(_SEQUENCE_SQL),
                {"player_id": player_id, "season": season},
            )
            .mappings()
            .all()
        )

    report: list[dict[str, Any]] = []
    for stored in stored_rows:
        player_id, season = int(stored["player_id"]), int(stored["season"])
        evidence = evidence_by_key.get((player_id, season))
        sequence = sequences[(player_id, season)]
        snapshot_maxima, monotonic = team_interval_snapshot_maxima(sequence)
        if evidence is None:
            classification, proposed, reason = classify(
                game_rows=0,
                decision_counts=None,
                snapshot_maxima=None,
                snapshot_monotonic=monotonic,
                season_decision_coverage=coverage_by_season.get(season, 0.0),
                multiple_stored_rows=rows_per_key[(player_id, season)] > 1,
            )
            game_rows = 0
            decision_counts = snapshot_maxima = None
            evidence_games_started = None
        else:
            decision_counts = (
                _plain_int(evidence["dec_wins"]),
                _plain_int(evidence["dec_losses"]),
                _plain_int(evidence["dec_saves"]),
                _plain_int(evidence["dec_holds"]),
            )
            game_rows = _plain_int(evidence["game_rows"])
            evidence_games_started = _plain_int(evidence["games_started"])
            classification, proposed, reason = classify(
                game_rows=game_rows,
                decision_counts=decision_counts,
                snapshot_maxima=snapshot_maxima,
                snapshot_monotonic=monotonic,
                season_decision_coverage=coverage_by_season.get(season, 0.0),
                multiple_stored_rows=rows_per_key[(player_id, season)] > 1,
            )

        report.append(
            {
                "player_id": player_id,
                "season": season,
                "league": stored["league"],
                "source": stored["source"],
                "team_code": stored["team_code"],
                "stored_games": stored["games"],
                "stored_games_started": stored["games_started"],
                "stored_wins": stored["wins"],
                "stored_losses": stored["losses"],
                "stored_saves": stored["saves"],
                "stored_holds": stored["holds"],
                "game_rows": game_rows,
                "evidence_games_started": evidence_games_started,
                "dec_wins": decision_counts[0] if decision_counts else None,
                "dec_losses": decision_counts[1] if decision_counts else None,
                "dec_saves": decision_counts[2] if decision_counts else None,
                "dec_holds": decision_counts[3] if decision_counts else None,
                "snap_wins": snapshot_maxima[0] if snapshot_maxima else None,
                "snap_losses": snapshot_maxima[1] if snapshot_maxima else None,
                "snap_saves": snapshot_maxima[2] if snapshot_maxima else None,
                "snap_holds": snapshot_maxima[3] if snapshot_maxima else None,
                "snapshot_monotonic": monotonic,
                "season_decision_coverage": round(coverage_by_season.get(season, 0.0), 4),
                "classification": classification,
                "proposed_wins": proposed[0] if proposed else None,
                "proposed_losses": proposed[1] if proposed else None,
                "proposed_saves": proposed[2] if proposed else None,
                "proposed_holds": proposed[3] if proposed else None,
                "reason": reason,
            },
        )
    return report


def _write_csv(report: list[dict[str, Any]], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(report[0]))
        writer.writeheader()
        writer.writerows(report)


def main(argv: list[str] | None = None) -> int:
    """Run the audit. Read-only; prints a summary and optionally writes CSV."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--output", type=Path, default=None, help="Write the per-row report as CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")

    engine = create_engine(database_url)
    with engine.connect() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(text("SET TRANSACTION READ ONLY"))
            conn.execute(text("SET LOCAL statement_timeout = '1800s'"))
        report = build_report(conn)

    by_classification = Counter(row["classification"] for row in report)
    by_source = Counter(row["source"] for row in report)
    sys.stdout.write(f"audited {len(report)} impossible/implausible pitching season row(s)\n")
    for label, counts in (("classification", by_classification), ("source", by_source)):
        for key in sorted(counts):
            sys.stdout.write(f"  {label}={key}: {counts[key]}\n")

    if args.output is not None:
        if not report:
            sys.stdout.write("no rows to write\n")
            return 0
        _write_csv(report, args.output)
        sys.stdout.write(f"wrote {args.output} ({len(report)} rows)\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
