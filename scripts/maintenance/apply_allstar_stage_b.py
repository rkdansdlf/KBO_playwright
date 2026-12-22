"""Stage B of the all-star cleanup: subtract the all-star share from season rows.

What this does
--------------
The audit (``data/audit_20261221/allstar_audit_refresh.py``) showed that some
``player_season_*`` rows store ``regular season + all-star game``. This tool
re-derives that comparison against the database, decides **per column**, and
writes only the columns where the stored value is exactly the regular plus the
all-star sum. Nothing is guessed:

* ``stored == regular``            -> no change (the all-star share is already absent)
* ``stored == regular + allstar``  -> subtract the all-star share
* anything else                   -> held, with a reason; never written

Ratio columns (AVG/OBP/SLG/OPS/ISO/BABIP, ERA/WHIP/K9/BB9/KBB/FIP) are never
subtracted; they are recomputed from the corrected counts with the project's
``BattingStatCalculator`` / ``PitchingStatCalculator``, and only on rows where
a count actually changed.

What is deliberately not written
--------------------------------
``wins``/``losses``/``saves``/``holds`` are protected. The game-level values are
cumulative season snapshots, so summing them explodes (a 2013 pitcher sums to
136 wins); there is no evidence from which an all-star increment could be
derived. ``avg_against`` and the columns with no game-level source are held for
the same reason: no evidence.

Units
-----
``B1``  delete the placeholder season rows (all-star-only identities)
``B2``  subtract for the exact batting rows
``B3``  subtract for the exact pitching rows
``B6``  delete the EA/WE pseudo-team rows in ``player_season_fielding``/``_baserunning``

Safety
------
Dry run is the default. ``--apply`` requires ``KBO_ALLOW_ALLSTAR_STAGE_B=1`` and
exits 3 otherwise. Every unit backs up the full rows as CSV with a SHA-256
manifest before writing, pins each write to the row id plus the old values, runs
in one transaction, and verifies on a **separate connection**. A rollback mode
restores a manifest.

Usage
-----
  python3 -m scripts.maintenance.apply_allstar_stage_b
  python3 -m scripts.maintenance.apply_allstar_stage_b --unit B2
  KBO_ALLOW_ALLSTAR_STAGE_B=1 python3 -m scripts.maintenance.apply_allstar_stage_b --apply --unit B2
  python3 -m scripts.maintenance.apply_allstar_stage_b --rollback data/repair_backups/<manifest>.json

"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from src.config.env_loader import load_project_env
from src.services.stat_calculator import BattingStatCalculator, PitchingStatCalculator

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, Engine

GUARD_ENV = "KBO_ALLOW_ALLSTAR_STAGE_B"
PLAN_PATH = Path("data/audit_20261221/allstar_b_row_plan.csv")
BACKUP_DIR = Path("data/repair_backups")
ASG_TEAMS = ("EA", "WE")

SEASON_TABLE = {
    "player_season_batting": "player_game_batting",
    "player_season_pitching": "player_game_pitching",
}

#: Season column -> game column. ``None`` means "count distinct games".
BATTING_SOURCES: dict[str, str | None] = {
    "games": None,
    "plate_appearances": "plate_appearances",
    "at_bats": "at_bats",
    "runs": "runs",
    "hits": "hits",
    "doubles": "doubles",
    "triples": "triples",
    "home_runs": "home_runs",
    "rbi": "rbi",
    "walks": "walks",
    "intentional_walks": "intentional_walks",
    "hbp": "hbp",
    "strikeouts": "strikeouts",
    "stolen_bases": "stolen_bases",
    "caught_stealing": "caught_stealing",
    "sacrifice_hits": "sacrifice_hits",
    "sacrifice_flies": "sacrifice_flies",
    "gdp": "gdp",
}
PITCHING_SOURCES: dict[str, str | None] = {
    "games": None,
    "games_started": "is_starting",
    "wins": "wins",
    "losses": "losses",
    "saves": "saves",
    "holds": "holds",
    "innings_outs": "innings_outs",
    "hits_allowed": "hits_allowed",
    "runs_allowed": "runs_allowed",
    "earned_runs": "earned_runs",
    "home_runs_allowed": "home_runs_allowed",
    "walks_allowed": "walks_allowed",
    "hit_batters": "hit_batters",
    "wild_pitches": "wild_pitches",
    "balks": "balks",
    "tbf": "batters_faced",
    "strikeouts": "strikeouts",
}

SOURCES = {"player_season_batting": BATTING_SOURCES, "player_season_pitching": PITCHING_SOURCES}

#: Columns whose game-level values are cumulative snapshots: measured, never written.
PROTECTED_COLUMNS = frozenset({"wins", "losses", "saves", "holds"})

BATTING_RATIOS = ("avg", "obp", "slg", "ops", "iso", "babip")
PITCHING_RATIOS = ("era", "whip", "k_per_nine", "bb_per_nine", "kbb", "fip")

#: Columns used by the audit verdict, per table.
AUDIT_COLUMNS = {
    "player_season_batting": ("games", "plate_appearances", "at_bats", "hits"),
    "player_season_pitching": ("games", "innings_outs", "earned_runs", "strikeouts"),
}

SUBTRACT = "subtract"
NOOP = "noop"
HOLD = "hold"


@dataclass(frozen=True)
class ColumnDecision:
    """What to do with one column of one row."""

    column: str
    action: str
    stored: int
    regular: int
    allstar: int
    reason: str = ""

    @property
    def new_value(self) -> int:
        """Return the value the column should hold after the write."""
        return self.stored - self.allstar if self.action == SUBTRACT else self.stored


@dataclass
class RowPlan:
    """One season row and the decisions for its columns."""

    unit: str
    table: str
    row_id: int
    player_id: int
    season: int
    team_code: str | None
    stored: dict[str, Any] = field(default_factory=dict)
    decisions: dict[str, ColumnDecision] = field(default_factory=dict)
    ratio_updates: dict[str, tuple[Any, Any]] = field(default_factory=dict)
    ratio_holds: dict[str, str] = field(default_factory=dict)
    derived_updates: dict[str, tuple[Any, Any]] = field(default_factory=dict)

    @property
    def updates(self) -> dict[str, Any]:
        """Return ``{column: new value}`` for every column that changes."""
        changed = {name: d.new_value for name, d in self.decisions.items() if d.action == SUBTRACT}
        changed.update({name: new for name, (_old, new) in self.ratio_updates.items()})
        changed.update({name: new for name, (_old, new) in self.derived_updates.items()})
        return {name: value for name, value in changed.items() if value != self.stored.get(name)}

    @property
    def holds(self) -> dict[str, str]:
        """Return ``{column: reason}`` for the columns that are not written."""
        return {name: d.reason for name, d in self.decisions.items() if d.action == HOLD}


def decide_column(column: str, stored: int | None, regular: int, allstar: int) -> ColumnDecision:
    """Decide one column from the stored, regular, and all-star sums.

    Args:
        column: Column name (for the record only).
        stored: Current season value; ``None`` is held.
        regular: Sum over regular-season games.
        allstar: Sum over all-star games.

    Returns:
        The decision. ``stored == regular + allstar`` is the only case that
        subtracts; ``stored == regular`` is a no-op; everything else is held.

    """
    if column in PROTECTED_COLUMNS:
        return ColumnDecision(
            column, HOLD, stored or 0, regular, allstar, "snapshot semantics: no derivable all-star increment"
        )
    if stored is None:
        return ColumnDecision(column, HOLD, 0, regular, allstar, "stored value is NULL")
    if stored == regular:
        return ColumnDecision(column, NOOP, stored, regular, allstar)
    if stored == regular + allstar:
        return ColumnDecision(column, SUBTRACT, stored, regular, allstar)
    return ColumnDecision(column, HOLD, stored, regular, allstar, "stored is neither regular nor regular+allstar")


def _counts_inputs(table: str, values: dict[str, Any]) -> dict[str, Any]:
    """Return the calculator input dictionary for one season table."""
    if table == "player_season_batting":
        return {
            "at_bats": values.get("at_bats", 0),
            "hits": values.get("hits", 0),
            "walks": values.get("walks", 0),
            "hbp": values.get("hbp", 0),
            "sacrifice_flies": values.get("sacrifice_flies", 0),
            "sacrifice_hits": values.get("sacrifice_hits", 0),
            "doubles": values.get("doubles", 0),
            "triples": values.get("triples", 0),
            "home_runs": values.get("home_runs", 0),
            "strikeouts": values.get("strikeouts", 0),
            "plate_appearances": values.get("plate_appearances", 0),
            "intentional_walks": values.get("intentional_walks", 0),
            "stolen_bases": values.get("stolen_bases", 0),
            "caught_stealing": values.get("caught_stealing", 0),
            "gdp": values.get("gdp", 0),
        }
    return {
        "innings_outs": values.get("innings_outs", 0),
        "earned_runs": values.get("earned_runs", 0),
        "hits_allowed": values.get("hits_allowed", 0),
        "walks_allowed": values.get("walks_allowed", 0),
        "strikeouts": values.get("strikeouts", 0),
        "home_runs_allowed": values.get("home_runs_allowed", 0),
        "hit_batters": values.get("hit_batters", 0),
        "batters_faced": values.get("tbf", 0),
    }


def recalculate_ratios(table: str, values: dict[str, Any]) -> dict[str, Any]:
    """Recompute the ratio columns from the (already corrected) counts.

    Args:
        table: Season table name.
        values: Post-update column values.

    Returns:
        Ratio column mapped to its recomputed value, limited to the columns
        the table actually has.

    """
    data = _counts_inputs(table, values)
    if table == "player_season_batting":
        ratios = BattingStatCalculator.calculate_ratios(data)
        wanted = BATTING_RATIOS
    else:
        ratios = PitchingStatCalculator.calculate_ratios(data)
        wanted = PITCHING_RATIOS
    return {name: ratios[name] for name in wanted if name in ratios}


def _fill_ratio_outputs(plan: RowPlan, table: str, corrected: dict[str, Any], existing_columns: set[str]) -> None:
    """Record the ratio and derived updates for one corrected row.

    A ratio is only rewritten when the stored value already agrees with its own
    counts. Otherwise it came from a different input (e.g. walks were zero when
    it was computed), and recomputing would change it for reasons that have
    nothing to do with the all-star share.
    """
    stored_ratios = recalculate_ratios(table, plan.stored)
    corrected_ratios = recalculate_ratios(table, corrected)
    for column, value in corrected_ratios.items():
        if column not in existing_columns:
            continue
        if stored_ratios.get(column) != plan.stored.get(column):
            plan.ratio_holds[column] = "stored ratio does not match its own counts"
        elif plan.stored.get(column) != value:
            plan.ratio_updates[column] = (plan.stored.get(column), value)
    if table != "player_season_pitching" or "innings_pitched" not in existing_columns:
        return
    old_outs = plan.stored.get("innings_outs") or 0
    new_pitched = round((corrected.get("innings_outs") or 0) / 3.0, 1)
    if plan.stored.get("innings_pitched") != round(old_outs / 3.0, 1):
        plan.ratio_holds["innings_pitched"] = "stored value does not match its own innings_outs"
    elif plan.stored.get("innings_pitched") != new_pitched:
        plan.derived_updates["innings_pitched"] = (plan.stored.get("innings_pitched"), new_pitched)


def build_row_plan(
    *,
    unit: str,
    table: str,
    stored: dict[str, Any],
    regular: dict[str, int],
    allstar: dict[str, int],
    existing_columns: set[str],
) -> RowPlan:
    """Build the full decision set for one season row.

    Args:
        unit: Approval unit the row belongs to.
        table: Season table name.
        stored: Current row values.
        regular: Regular-season sums per column.
        allstar: All-star sums per column.
        existing_columns: Columns the ratio step may write.

    Returns:
        The row plan with column decisions, ratio updates, and derived updates.

    """
    plan = RowPlan(
        unit=unit,
        table=table,
        row_id=int(stored["id"]),
        player_id=int(stored["player_id"]),
        season=int(stored["season"]),
        team_code=stored.get("team_code"),
        stored=dict(stored),
    )
    for column in SOURCES[table]:
        plan.decisions[column] = decide_column(
            column, stored.get(column), regular.get(column, 0), allstar.get(column, 0)
        )

    if not any(d.action == SUBTRACT for d in plan.decisions.values()):
        return plan

    corrected = dict(stored)
    for column, decision in plan.decisions.items():
        if decision.action == SUBTRACT:
            corrected[column] = decision.new_value
    _fill_ratio_outputs(plan, table, corrected, existing_columns)
    return plan


def load_plan(path: Path = PLAN_PATH) -> dict[str, list[dict[str, str]]]:
    """Return the approved plan grouped by unit.

    Args:
        path: Plan CSV written from the audit.

    Returns:
        Unit mapped to its rows.

    """
    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    with path.open(encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            grouped[row["unit"]].append(row)
    return dict(grouped)


def _regular_allstar_clause() -> str:
    return (
        "CASE WHEN g.away_team IN ('EA','WE') OR g.home_team IN ('EA','WE') THEN 'asg' "
        "WHEN ks.league_type_code = 0 THEN 'reg' ELSE 'other' END"
    )


def _sum_game_rows(
    conn: Connection, table: str, player_ids: list[int]
) -> dict[tuple[int, int], dict[str, dict[str, int]]]:
    """Return ``{(player_id, season): {'reg'|'asg': {column: value}}}`` from the game log.

    Args:
        conn: Open connection.
        table: Season table whose game counterpart is read.
        player_ids: Players to read.

    Returns:
        Nested sums. ``games`` counts distinct game ids; ``games_started``
        counts starting appearances.

    """
    sources = SOURCES[table]
    game_table = SEASON_TABLE[table]
    selected = [f"p.{column} AS {column}" for column in sources.values() if column]
    statement = text(
        f"""SELECT p.player_id, EXTRACT(YEAR FROM g.game_date)::int AS season, p.game_id, {_regular_allstar_clause()} AS bucket,
                   {", ".join(selected)}
            FROM {game_table} p JOIN game g ON g.game_id = p.game_id
            LEFT JOIN kbo_seasons ks ON ks.season_id = g.season_id
            WHERE p.player_id = ANY(:pids)"""
    )
    sums: dict[tuple[int, int], dict[str, dict[str, int]]] = defaultdict(
        lambda: {"reg": defaultdict(int), "asg": defaultdict(int)}
    )
    seen_games: dict[tuple[int, int, str], set[str]] = defaultdict(set)
    started: dict[tuple[int, int, str], int] = defaultdict(int)
    for row in conn.execute(statement, {"pids": player_ids}).mappings():
        bucket = row["bucket"]
        if bucket == "other":
            continue
        key = (int(row["player_id"]), int(row["season"]))
        target = sums[key][bucket]
        seen_games[(*key, bucket)].add(row["game_id"])
        for column, source in sources.items():
            if source is None:
                continue
            if source == "is_starting":
                started[(*key, bucket)] += 1 if row[source] else 0
            else:
                target[column] += int(row[source] or 0)
    for key, buckets in sums.items():
        for bucket, values in buckets.items():
            values["games"] = len(seen_games[(*key, bucket)])
            if "games_started" in SOURCES[table]:
                values["games_started"] = started[(*key, bucket)]
    return sums


def _table_columns(conn: Connection, table: str) -> set[str]:
    """Return the column names of one table."""
    rows = conn.execute(
        text("SELECT column_name FROM information_schema.columns WHERE table_name = :table"),
        {"table": table},
    )
    return {row[0] for row in rows}


def _fetch_rows(conn: Connection, table: str, ids: list[int]) -> list[dict[str, Any]]:
    """Return full rows for ``ids`` as dictionaries."""
    result = conn.execute(text(f"SELECT * FROM {table} WHERE id = ANY(:ids) ORDER BY id"), {"ids": ids})
    return [dict(row) for row in result.mappings()]


def _write_backup(table: str, rows: list[dict[str, Any]], stamp: str, unit: str) -> dict[str, Any]:
    """Write one CSV backup and return its manifest entry."""
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    path = BACKUP_DIR / f"{table}_allstar_b_{unit}_{stamp}.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return {
        "table": table,
        "csv": str(path),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "rows": len(rows),
        "ids": [int(row["id"]) for row in rows],
    }


def _guarded_update(conn: Connection, table: str, row: dict[str, Any], updates: dict[str, Any]) -> int:
    """Run one guarded UPDATE and return its rowcount."""
    assignments = ", ".join(f"{column} = :new_{column}" for column in updates)
    guards = " AND ".join(f"{column} IS NOT DISTINCT FROM :old_{column}" for column in updates)
    params: dict[str, Any] = {"row_id": row["id"]}
    params.update({f"new_{column}": value for column, value in updates.items()})
    params.update({f"old_{column}": row.get(column) for column in updates})
    result = conn.execute(
        text(f"UPDATE {table} SET {assignments} WHERE id = :row_id AND {guards}"),
        params,
    )
    return int(result.rowcount)


def _guarded_delete(conn: Connection, table: str, row_id: int, guards: dict[str, Any]) -> int:
    """Run one guarded DELETE and return its rowcount."""
    clause = " AND ".join(f"{column} IS NOT DISTINCT FROM :{column}" for column in guards)
    result = conn.execute(
        text(f"DELETE FROM {table} WHERE id = :row_id AND {clause}"),
        {"row_id": row_id, **guards},
    )
    return int(result.rowcount)


def _verify_subtraction(conn: Connection, table: str, plans: list[RowPlan]) -> list[str]:
    """Return the remaining problems after a subtraction unit.

    Only the audit columns are checked: a row still storing
    ``regular + allstar`` means the write missed it. Held columns are not
    checked because the plan never intended to change them.
    """
    sums = _sum_game_rows(conn, table, [plan.player_id for plan in plans])
    rows = {int(row["id"]): row for row in _fetch_rows(conn, table, [plan.row_id for plan in plans])}
    problems: list[str] = []
    for plan in plans:
        row = rows.get(plan.row_id)
        if row is None:
            problems.append(f"{table} id={plan.row_id}: row is gone")
            continue
        regular = sums.get((plan.player_id, plan.season), {}).get("reg", {})
        allstar = sums.get((plan.player_id, plan.season), {}).get("asg", {})
        for column in AUDIT_COLUMNS[table]:
            stored = row.get(column) or 0
            if stored == regular.get(column, 0) + allstar.get(column, 0) and allstar.get(column, 0):
                problems.append(f"{table} id={plan.row_id} {column}: still regular+allstar stored={stored}")
    return problems


def _apply_subtraction(conn: Connection, table: str, plans: list[RowPlan]) -> int:
    """Write every planned subtraction for one table inside the open transaction."""
    written = 0
    for plan in plans:
        updates = plan.updates
        if not updates:
            continue
        count = _guarded_update(conn, table, plan.stored, updates)
        if count != 1:
            msg = f"guard failed for {table} id={plan.row_id}: rowcount={count}"
            raise RuntimeError(msg)
        written += 1
    return written


def _apply_deletes(conn: Connection, table: str, rows: list[dict[str, Any]]) -> int:
    """Delete backed-up rows, guarded by their id, player, and team column."""
    deleted = 0
    for row in rows:
        guards: dict[str, Any] = {}
        if "player_id" in row:
            guards["player_id"] = row["player_id"]
        team_column = next((column for column in ("team_code", "team_id") if column in row), None)
        if team_column:
            guards[team_column] = row[team_column]
        count = _guarded_delete(conn, table, int(row["id"]), guards)
        if count != 1:
            msg = f"guard failed for {table} id={row['id']}: rowcount={count}"
            raise RuntimeError(msg)
        deleted += count
    return deleted


def _unit_rows(
    conn: Connection, unit: str, entries: list[dict[str, str]]
) -> tuple[list[RowPlan], dict[str, list[dict[str, Any]]]]:
    """Build the row plans (B2/B3) or the deletion rows per table (B1/B6)."""
    if unit in {"B1", "B6"}:
        deletes: dict[str, list[dict[str, Any]]] = {}
        if unit == "B1":
            for table in SEASON_TABLE:
                expected = {int(e["row_id"]): int(e["player_id"]) for e in entries if e["source_table"] == table}
                rows = _fetch_rows(conn, table, list(expected))
                stale = [
                    (row["id"], row["player_id"], expected[int(row["id"])])
                    for row in rows
                    if int(row["player_id"]) != expected[int(row["id"])]
                ]
                if stale:
                    msg = f"B1 plan is stale: (row, stored player, planned player) {stale}; re-run the audit"
                    raise RuntimeError(msg)
                deletes[table] = rows
        else:
            for table in ("player_season_fielding", "player_season_baserunning"):
                deletes[table] = [
                    dict(row)
                    for row in conn.execute(
                        text(f"SELECT * FROM {table} WHERE TRIM(team_id) IN ('EA','WE') ORDER BY id")
                    ).mappings()
                ]
        return [], deletes

    if unit == "B8":
        plans: list[RowPlan] = []
        for table in SEASON_TABLE:
            table_entries = [entry for entry in entries if entry["source_table"] == table]
            if table_entries:
                plans.extend(_subtraction_plans(conn, unit, table, table_entries))
        return plans, {}

    table = "player_season_batting" if unit == "B2" else "player_season_pitching"
    return _subtraction_plans(conn, unit, table, entries), {}


def _subtraction_plans(conn: Connection, unit: str, table: str, entries: list[dict[str, str]]) -> list[RowPlan]:
    """Build the per-column plans of one season table."""
    ids = [int(entry["row_id"]) for entry in entries]
    stored_rows = _fetch_rows(conn, table, ids)
    if len({(row["player_id"], row["season"]) for row in stored_rows}) != len(stored_rows):
        msg = f"{unit}: a player-season appears twice; the subtraction target is ambiguous"
        raise RuntimeError(msg)
    sums = _sum_game_rows(conn, table, [int(row["player_id"]) for row in stored_rows])
    columns = _table_columns(conn, table)
    return [
        build_row_plan(
            unit=unit,
            table=table,
            stored=row,
            regular=sums.get((int(row["player_id"]), int(row["season"])), {}).get("reg", {}),
            allstar=sums.get((int(row["player_id"]), int(row["season"])), {}).get("asg", {}),
            existing_columns=columns,
        )
        for row in stored_rows
    ]


def _report(unit: str, plans: list[RowPlan], deletes: dict[str, list[dict[str, Any]]]) -> None:
    """Print one unit's plan."""
    if deletes:
        total = sum(len(rows) for rows in deletes.values())
        print(f"[{unit}] rows to delete: {total}")
        for table, rows in sorted(deletes.items()):
            for row in rows:
                print(
                    f"  delete {table} id={row['id']} team={row.get('team_code', row.get('team_id'))} player={row.get('player_id')}"
                )
        return
    subtracts = sum(1 for plan in plans if any(d.action == SUBTRACT for d in plan.decisions.values()))
    holds: dict[str, int] = defaultdict(int)
    for plan in plans:
        for column in plan.holds:
            holds[column] += 1
        for column in plan.ratio_holds:
            holds[f"{column}(ratio)"] += 1
    print(f"[{unit}] rows={len(plans)} with_subtraction={subtracts}")
    print(f"  held columns: {dict(sorted(holds.items()))}")
    for plan in plans[:5]:
        changed = {name: (plan.stored.get(name), value) for name, value in plan.updates.items()}
        print(
            f"  id={plan.row_id} player={plan.player_id} season={plan.season} team={plan.team_code} updates={changed}"
        )


def run_units(
    engine: Engine, units: list[str], *, apply: bool, limit: int | None = None, plan_path: Path = PLAN_PATH
) -> int:
    """Run the requested units; return the process exit code.

    ``limit`` narrows each unit to its first N plan rows so a pilot can run the
    whole write path (backup, guarded update, separate-connection verify) before
    the full unit. Verification is narrowed the same way on purpose: a limited
    apply must not be judged against rows it never intended to touch.
    """
    grouped = load_plan(plan_path)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    with engine.connect() as conn:
        for unit in units:
            entries = grouped.get(unit, [])
            if limit is not None:
                entries = entries[:limit]
            if not entries and unit != "B6":
                print(f"[{unit}] no rows in the plan; skipped")
                continue
            plans, deletes = _unit_rows(conn, unit, entries)
            _report(unit, plans, deletes)
            if not apply:
                continue
            targets = (
                {
                    table: [plan.row_id for plan in plans if plan.table == table]
                    for table in {plan.table for plan in plans}
                }
                if plans
                else {table: [int(row["id"]) for row in rows] for table, rows in deletes.items()}
            )
            manifest: dict[str, Any] = {"unit": unit, "stamp": stamp, "tables": []}
            for table, ids in sorted(targets.items()):
                if not ids:
                    continue
                manifest["tables"].append(_write_backup(table, _fetch_rows(conn, table, ids), stamp, unit))
            conn.commit()
            with conn.begin():
                if deletes:
                    written = sum(_apply_deletes(conn, table, rows) for table, rows in deletes.items())
                else:
                    written = sum(
                        _apply_subtraction(conn, table, [plan for plan in plans if plan.table == table])
                        for table in sorted({plan.table for plan in plans})
                    )
            print(f"[{unit}] applied: {written} row(s)")
            manifest_path = BACKUP_DIR / f"allstar_b_{unit}_manifest_{stamp}.json"
            manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
            print(f"[{unit}] manifest: {manifest_path}")

    if not apply:
        print("dry run: nothing written")
        return 0
    return verify(engine, units, limit=limit, plan_path=plan_path)


def _verify_unit_subtraction(conn: Connection, unit: str, entries: list[dict[str, str]]) -> list[str]:
    """Rebuild one unit's plans from the live rows and report what still stores regular+allstar."""
    problems: list[str] = []
    tables = (
        sorted({entry["source_table"] for entry in entries})
        if unit == "B8"
        else ["player_season_batting" if unit == "B2" else "player_season_pitching"]
    )
    for table in tables:
        ids = [int(entry["row_id"]) for entry in entries if entry["source_table"] == table]
        stored_rows = _fetch_rows(conn, table, ids)
        sums = _sum_game_rows(conn, table, [int(row["player_id"]) for row in stored_rows])
        plans = [
            build_row_plan(
                unit=unit,
                table=table,
                stored=row,
                regular=sums.get((int(row["player_id"]), int(row["season"])), {}).get("reg", {}),
                allstar=sums.get((int(row["player_id"]), int(row["season"])), {}).get("asg", {}),
                existing_columns=_table_columns(conn, table),
            )
            for row in stored_rows
        ]
        problems.extend(_verify_subtraction(conn, table, plans))
    return problems


def verify(engine: Engine, units: list[str], *, limit: int | None = None, plan_path: Path = PLAN_PATH) -> int:
    """Verify the applied units on a separate connection."""
    grouped = load_plan(plan_path)
    failures: list[str] = []
    with engine.connect() as conn:
        for unit in units:
            entries = grouped.get(unit, [])
            if limit is not None:
                entries = entries[:limit]
            if unit == "B1":
                for table in SEASON_TABLE:
                    ids = [int(entry["row_id"]) for entry in entries if entry["source_table"] == table]
                    surviving = [int(row["id"]) for row in _fetch_rows(conn, table, ids)]
                    if surviving:
                        failures.append(f"{table}: placeholder rows survived {surviving}")
                continue
            if unit == "B6":
                for table in ("player_season_fielding", "player_season_baserunning"):
                    left = conn.execute(
                        text(f"SELECT COUNT(*) FROM {table} WHERE TRIM(team_id) IN ('EA','WE')")
                    ).scalar()
                    if left:
                        failures.append(f"{table}: {left} EA/WE row(s) left")
                continue
            failures.extend(_verify_unit_subtraction(conn, unit, entries))
    for failure in failures[:40]:
        print(f"  VERIFY {failure}")
    print(f"verify: {len(failures)} problem(s)")
    return 0 if not failures else 1


def rollback(engine: Engine, manifest_path: Path) -> int:
    """Restore the rows recorded in a manifest."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    with engine.connect() as conn, conn.begin():
        for entry in manifest["tables"]:
            table = entry["table"]
            known = _table_columns(conn, table)
            with Path(entry["csv"]).open(encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            for row in rows:
                values = {column: (None if row[column] == "" else row[column]) for column in row if column in known}
                row_id = int(values.pop("id"))
                restored = conn.execute(
                    text(f"UPDATE {table} SET {', '.join(f'{c} = :{c}' for c in values)} WHERE id = :row_id"),
                    {**values, "row_id": row_id},
                ).rowcount
                if restored == 0:
                    columns = ["id", *values]
                    conn.execute(
                        text(
                            f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(':' + c for c in columns)})"
                        ),
                        {"id": row_id, **values},
                    )
            print(f"restored {table}: {len(rows)} row(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the Stage B tool.

    Args:
        argv: Command-line arguments.

    Returns:
        Process exit code. 3 means the write guard denied ``--apply``.

    """
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--unit", choices=["all", "B1", "B2", "B3", "B6", "B8"], default="all")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--plan", type=Path, default=PLAN_PATH, help="Plan CSV (default: the audit plan)")
    parser.add_argument("--limit", type=int, default=None, help="Pilot: only the first N plan rows of each unit")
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
        units = ["B1", "B2", "B3", "B6"] if args.unit == "all" else [args.unit]
        return run_units(engine, units, apply=args.apply, limit=args.limit, plan_path=args.plan)
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
