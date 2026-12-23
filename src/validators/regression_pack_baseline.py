"""Baseline and unrecoverable-row records for the data quality regression pack.

The pack compares what fails now against what failed before, and that comparison
is larger than the runner that triggers it: it reads and writes both a file and a
database record, and it has to reason about scope. Kept here so the runner stays
a runner and the record-keeping can be tested on its own.
"""

from __future__ import annotations

import contextlib
import json
from datetime import datetime
from pathlib import Path  # noqa: TC003 - a runtime dependency: read_text/write_text/mkdir
from typing import TYPE_CHECKING, Any

from sqlalchemy import inspect, text

from src.constants import KST
from src.validators.regression_check_registry import _CHECKS
from src.validators.regression_pack_models import (
    BaselineUnreadableError,
    BaselineVerdict,
    UnrecoverableVerdict,
    _append_scope_predicate,
    _missing_columns,
    _scope_predicate,
    _table_exists,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection


def _violated_rows(conn: Connection, check_id: str, *, season: int | None = None) -> tuple[tuple[int, str], ...]:
    """Return every ``(season, player_id)`` a check reports, not a sample of them.

    The pack's own result carries a count and five samples, which cannot say
    *which* rows are at fault, and a baseline comparison is entirely about which
    rows those are.

    The season comes back with each row rather than being applied to the query.
    452 of the 760 recorded players fail in more than one season, so a bare set
    of player ids cannot answer "is 2026 getting worse" -- the other seasons'
    rows are indistinguishable from repairs. Selecting the season here lets the
    comparison narrow both sides to the same set of rows.

    A run with no season filter reads every season, and each row keeps its own.
    """
    check = next((item for item in _CHECKS if item.check_id == check_id), None)
    if check is None:
        return ()
    if not _table_exists(conn, check.table):
        return ()
    columns = {column["name"] for column in inspect(conn).get_columns(check.table)}
    # A schema that cannot answer the check has no row to record. Raising here
    # instead would make the baseline recorder crash on the same lean database the
    # pack is built to report as "unmeasurable", which turns a missing migration
    # into a traceback rather than a note on the report.
    if _missing_columns(columns, check.required_columns):
        return ()
    # A table with no season column cannot say which run its rows belong to, so
    # the season falls back to the one the caller asked about. Only the season
    # tables carry one, and those are the ones being compared.
    has_season = season is not None or "season" in columns
    if has_season:
        sql = check.count_sql.replace(
            "SELECT COUNT(*)",
            "SELECT COALESCE(CAST(season AS TEXT), '0'), COALESCE(CAST(player_id AS TEXT), 'NULL')",
        )
    else:
        sql = check.count_sql.replace(
            "SELECT COUNT(*)",
            "SELECT '0', COALESCE(CAST(player_id AS TEXT), 'NULL')",
        )
    predicate, params, _ = _scope_predicate(check.table, target_date=None, season=season)
    sql = _append_scope_predicate(sql, predicate)
    found = {(str(row[0]), str(row[1])) for row in conn.execute(text(sql), params).all()}
    if season is not None:
        # The predicate already narrowed the query, so the season it filtered on
        # is the season every row belongs to.
        return tuple(sorted((season, player_id) for _, player_id in found))
    return tuple(sorted((int(row_season), player_id) for row_season, player_id in found if row_season.isdigit()))


def _violated_player_ids(conn: Connection, check_id: str, *, season: int | None = None) -> tuple[str, ...]:
    """Return the player ids a check reports, without their seasons.

    Used where only membership matters. The comparison itself uses
    ``_violated_rows``, because dropping the season is what makes a record look
    like repairs.
    """
    return tuple(sorted({player_id for _, player_id in _violated_rows(conn, check_id, season=season)}))


def _load_baseline(path: Path) -> dict[str, Any]:
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        msg = f"baseline is unreadable: {path}"
        raise BaselineUnreadableError(msg) from exc
    if not isinstance(body, dict) or not isinstance(body.get("checks"), dict):
        msg = f"baseline has no checks section: {path}"
        raise BaselineUnreadableError(msg)
    return body


def write_baseline(conn: Connection, path: Path, *, season: int | None = None) -> dict[str, Any]:
    """Record the rows currently failing so a later run can diff against them.

    Only the season PA checks are recorded. The others report game-level rows
    keyed by game id and are compared by count elsewhere, and mixing them in
    would make a game's absence look like a player being repaired.

    The scope is written into the file rather than left implicit. 452 of the 760
    players in the current set fail in more than one season, so a baseline
    recorded over all seasons and read by a ``--year`` run would call most of
    them repaired every time.
    """
    body: dict[str, Any] = {
        "version": 1,
        # The season rows carry no timestamp of their own, so this is the only
        # evidence of when the snapshot was taken. Without it a later reader
        # cannot tell whether a new row appeared after this or whether the file
        # was taken after it, and the comparison it enables has no anchor.
        "recorded_at": datetime.now(KST).isoformat(),
        "scope": {"season": season},
        "checks": {
            check_id: {"player_ids": list(_violated_player_ids(conn, check_id, season=season))}
            for check_id in sorted(_BASELINE_CHECK_IDS)
        },
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return body


def compare_against_baseline(conn: Connection, path: Path, *, season: int | None = None) -> BaselineVerdict:
    """Diff the current violations against a baseline, row by row.

    A row is compared by player id across all recorded checks rather than per
    check, because a row legitimately changes bucket: the unaccounted and
    unreconciled checks turn on whether a sacrifice was recorded, so backfilling
    one moves a failing row between them while the defect is unchanged. Keying on
    the check would report that move as new damage.

    A scope disagreement is reported rather than resolved. Reading a whole-history
    baseline from a single-season run would mark hundreds of players repaired, and
    that verdict reads like progress.
    """
    baseline = _load_baseline(path)
    recorded = baseline["checks"]
    recorded_season = (baseline.get("scope") or {}).get("season")

    now: set[str] = set()
    for check_id in sorted(set(recorded) | set(_BASELINE_CHECK_IDS)):
        now.update(_violated_player_ids(conn, check_id, season=season))

    before: set[str] = set()
    for entry in recorded.values():
        ids = entry.get("player_ids") if isinstance(entry, dict) else None
        if isinstance(ids, list):
            before.update(str(value) for value in ids)

    return BaselineVerdict(
        new_violations=tuple(sorted(now - before)),
        baseline_violations=tuple(sorted(now & before)),
        resolved_violations=tuple(sorted(before - now)),
        unknown_checks=tuple(sorted(set(recorded) - set(_BASELINE_CHECK_IDS))),
        is_scope_mismatch=recorded_season != season,
    )


#: The season checks a baseline is recorded for, named explicitly so that
#: retiring one is visible in ``unknown_checks`` rather than silent. The
#: pitching-decision check joins the PA four because its rows are keyed by
#: player and season the same way, and its standing backlog is recorded the
#: same way so that only new damage reports.
#:
#: The pre-2001 half is included even though it reports as ``warn``. Its rows are
#: static only while nobody writes them, and approved historical backfills are
#: exactly the case where somebody does -- so a baseline is what notices those
#: rows changing, which is a different question from whether they should block
#: the daily run.
_BASELINE_CHECK_IDS = frozenset(
    {
        "player_season_batting_unaccounted_pa",
        "player_season_batting_unaccounted_pa_pre2001",
        "player_season_batting_unreconciled_pa",
        "player_season_batting_missing_pa",
        "player_season_pitching_impossible_decisions",
    },
)


#: Season rows whose counting columns are absent *and* whose totals no longer
#: reconcile. A NULL where a zero belongs is excluded: reading it as zero
#: satisfies the formula, so no queried number is wrong and there is nothing lost.
#:
#: A recorded sacrifice is also required, which separates this from the
#: unaccounted shape. When both sacrifice columns are zero the formula failing
#: only says the sacrifices were never written -- the identity holds once they are
#: filled in, and no value is missing. Where a sacrifice *was* recorded the
#: arithmetic was possible and still came out short, so a count really is gone.
_UNRECOVERABLE_SQL = """
    SELECT COALESCE(CAST(player_id AS TEXT), 'NULL'), season, league, source
    FROM player_season_batting
    WHERE (walks IS NULL OR hbp IS NULL)
      AND (COALESCE(sacrifice_hits, 0) > 0 OR COALESCE(sacrifice_flies, 0) > 0)
      AND COALESCE(plate_appearances, 0) !=
        COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
        + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
"""

#: Why these rows are not repaired, stated so a reader does not assume they were.
#: The source page is disallowed by robots.txt, and the game-level rows these
#: seasons would be re-derived from are absent, so there is no lawful path back to
#: the values. Recomputing them from the PA identity would fabricate statistics.
_UNRECOVERABLE_REASON = "SOURCE_UNAVAILABLE"
_UNRECOVERABLE_DETAIL = (
    "walk/HBP columns lost to the crawler's per-layout merge; cannot be re-collected (source disallowed by robots.txt)"
)


def _unrecoverable_rows(conn: Connection) -> tuple[dict[str, Any], ...]:
    return tuple(
        {
            "player_id": str(row[0]),
            "season": row[1],
            "league": row[2],
            "source": row[3],
            "reason": _UNRECOVERABLE_REASON,
            "detail": _UNRECOVERABLE_DETAIL,
        }
        for row in conn.execute(text(_UNRECOVERABLE_SQL))
    )


def write_unrecoverable(conn: Connection, path: Path) -> dict[str, Any]:
    """Record the season rows that cannot be repaired, and why.

    The rows are left exactly as they are. This writes a record beside them, not
    a correction over them: the missing values came from a source that is now
    disallowed and from game-level rows that are not there, so any number derived
    from the PA identity would be an invention rather than a recovery.
    """
    body: dict[str, Any] = {
        "version": 1,
        "note": "recorded, not repaired: these values cannot be recovered from any lawful source",
        "rows": [dict(row) for row in _unrecoverable_rows(conn)],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return body


def compare_unrecoverable(conn: Connection, path: Path) -> UnrecoverableVerdict:
    """Report rows that became unfixable since the record was written.

    A row that can no longer be repaired is a different event from one that never
    could be. A crawler that starts losing values is still running and still
    writing, so this is where new damage of that shape surfaces.
    """
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        msg = f"unrecoverable record is unreadable: {path}"
        raise BaselineUnreadableError(msg) from exc

    recorded = {str(entry.get("player_id")) for entry in body.get("rows", []) if isinstance(entry, dict)}
    now = {str(entry["player_id"]) for entry in _unrecoverable_rows(conn)}

    return UnrecoverableVerdict(
        newly_unrecoverable=tuple(sorted(now - recorded)),
        still_unrecoverable=tuple(sorted(now & recorded)),
    )


#: Season scope written into the record when a run covers every season. Zero
#: rather than NULL because the scope is part of the primary key, and no KBO
#: season is shorter than four digits.
ALL_SEASONS_SCOPE = 0

BASELINE_TABLE = "pa_violation_baseline"
UNRECOVERABLE_TABLE = "pa_unrecoverable"

#: Explains the one way an operator can fix this, which is running the migrations.
BASELINE_TABLE_MISSING = f"{BASELINE_TABLE} is absent; run the migrations"


def _delete_baseline_scope(conn: Connection, *, season: int | None) -> None:
    """Remove a record so a later one can be written in its place.

    A season-scoped write removes only that season's rows; a whole-history write
    removes every row. Merging instead would keep naming rows that have been
    repaired, which makes the comparison unable to notice repairs at all.
    """
    if season is None:
        conn.execute(text("DELETE FROM pa_violation_baseline"))
        return
    conn.execute(
        text("DELETE FROM pa_violation_baseline WHERE scope_season = :scope"),
        {"scope": season},
    )


def write_baseline_to_db(conn: Connection, *, season: int | None = None) -> dict[str, Any]:
    """Record the rows currently failing, replacing any record for this scope.

    The write replaces rather than merges so a backlog that shrank reads as
    smaller; a merge would keep reporting rows that have been repaired and make
    the comparison incapable of noticing the other direction either.

    Each row keeps the season it was found in. Recording a scope and storing a
    bare player id inside it cannot answer a narrower question: 452 of the 760
    players fail in more than one season, so a ``--year`` run would see every
    other season's row as a repair. The season is what lets a season run select
    exactly the rows it is being compared against.

    Storing the record rather than writing a file is what makes this usable: the
    scheduler runs on a different host from the one holding the repository, so a
    repository-relative file would leave the daily gate permanently uncompared.
    """
    if not _table_exists(conn, BASELINE_TABLE):
        raise BaselineUnreadableError(BASELINE_TABLE_MISSING)
    stamp = datetime.now(KST)
    recorded: dict[str, Any] = {
        "version": 2,
        "scope": {"season": season},
        "recorded_at": stamp.isoformat(),
        "checks": {},
    }

    _delete_baseline_scope(conn, season=season)
    for check_id in sorted(_BASELINE_CHECK_IDS):
        rows = _violated_rows(conn, check_id, season=season)
        recorded["checks"][check_id] = {
            "rows": [{"season": row_season, "player_id": player_id} for row_season, player_id in rows],
        }
        for row_season, player_id in rows:
            conn.execute(
                text(
                    """
                    INSERT INTO pa_violation_baseline (check_id, scope_season, player_id, recorded_at)
                    VALUES (:check_id, :scope, :player_id, :recorded_at)
                    """,
                ),
                {
                    "check_id": check_id,
                    "scope": row_season,
                    "player_id": int(player_id),
                    "recorded_at": stamp,
                },
            )
    return recorded


def compare_against_baseline_db(conn: Connection, *, season: int | None = None) -> BaselineVerdict:
    """Diff the current violations against the recorded ones, in the database.

    An absent table or an absent scope is reported as "not compared". Reading a
    missing record as an empty one would report the whole historical backlog as
    new damage on the first night, and those counts are subtracted from a score.
    """
    if not _table_exists(conn, BASELINE_TABLE):
        return BaselineVerdict((), (), (), unknown_checks=(), baseline_available=False)

    current: dict[str, set[int]] = {}
    now: set[str] = set()
    for check_id in sorted(_BASELINE_CHECK_IDS):
        rows_for_check = _violated_rows(conn, check_id, season=season)
        current[check_id] = {row_season for row_season, _ in rows_for_check}
        now.update(player_id for _, player_id in rows_for_check)

    recorded: list[tuple[str, int, int]] = []
    with contextlib.suppress(Exception):  # a missing table means not compared
        recorded = [
            (str(row[0]), int(row[1]), int(row[2]))
            for row in conn.execute(text("SELECT check_id, scope_season, player_id FROM pa_violation_baseline")).all()
        ]

    if not recorded:
        # No rows is an absent record, not an empty one. Reading it as empty
        # would report every historical violation as new damage on the first run,
        # and these counts are subtracted from a score.
        return BaselineVerdict(
            new_violations=(),
            baseline_violations=(),
            resolved_violations=(),
            unknown_checks=(),
            baseline_available=False,
        )

    if season is None:
        # A record taken for one season cannot answer a whole-history run: every
        # other season's violations would read as new damage, and those counts are
        # deducted from the quality score.
        recorded_seasons = {row_season for _, row_season, _ in recorded}
        failing_now = set().union(*current.values()) if current else set()
        if not failing_now <= recorded_seasons:
            return BaselineVerdict(
                new_violations=(),
                baseline_violations=(),
                resolved_violations=(),
                unknown_checks=(),
                is_scope_mismatch=True,
                baseline_available=False,
            )

    before_rows = {str(player_id) for _, row_season, player_id in recorded if season is None or row_season == season}
    recorded_checks = {check_id for check_id, _, _ in recorded}
    return BaselineVerdict(
        new_violations=tuple(sorted(now - before_rows)),
        baseline_violations=tuple(sorted(now & before_rows)),
        resolved_violations=tuple(sorted(before_rows - now)),
        unknown_checks=tuple(sorted(recorded_checks - set(_BASELINE_CHECK_IDS))),
    )


def write_unrecoverable_to_db(conn: Connection) -> dict[str, Any]:
    """Record the season rows that cannot be repaired, in the database.

    Stored beside the baseline for the same reason: the scheduler does not run
    where the repository is checked out, so a file would make the record exist on
    the machine that wrote it and nowhere else.
    """
    if not _table_exists(conn, UNRECOVERABLE_TABLE):
        return {"version": 1, "rows": []}
    rows = _unrecoverable_rows(conn)
    conn.execute(text("DELETE FROM pa_unrecoverable"))
    for row in rows:
        conn.execute(
            text(
                """
                INSERT INTO pa_unrecoverable
                    (player_id, season, league, source, reason, detail, recorded_at)
                VALUES (:player_id, :season, :league, :source, :reason, :detail, :recorded_at)
                """,
            ),
            {
                "player_id": int(row["player_id"]),
                "season": row["season"],
                "league": row["league"],
                "source": row["source"],
                "reason": row["reason"],
                "detail": row["detail"],
                "recorded_at": datetime.now(KST),
            },
        )
    return {"version": 1, "rows": [dict(row) for row in rows]}


def compare_unrecoverable_db(conn: Connection) -> UnrecoverableVerdict:
    """Report rows that became unrecoverable since the last record.

    A row that can no longer be repaired is a different event from one that never
    could be, and the crawler that loses counts is still running, so this is where
    damage of that shape surfaces.
    """
    recorded: set[str] = set()
    with contextlib.suppress(Exception):  # a missing table means nothing was recorded
        recorded = {str(row[0]) for row in conn.execute(text("SELECT player_id FROM pa_unrecoverable")).all()}
    now = {str(entry["player_id"]) for entry in _unrecoverable_rows(conn)}
    return UnrecoverableVerdict(
        newly_unrecoverable=tuple(sorted(now - recorded)),
        still_unrecoverable=tuple(sorted(now & recorded)),
    )
