r"""Merge duplicate ``kbo_seasons`` rows onto the row that already holds the season.

Why this exists
---------------
``kbo_seasons`` is meant to carry one row per ``(season_year, league_type_code)``.
Production carries 736 rows for 393 pairs: 290 duplicate groups and 343 extra
rows. Three writers minted ids with three conventions -- ``year * 100 + code``
(``202500``), ``year * 10`` (``20250``) and a legacy sequential counter (``259``,
and ``1``-``99`` for 1982-1998) -- and every one of them looked for an existing
row *before* inserting, so the duplicates are the residue of writers that never
agreed on the convention, not of a writer that inserted twice.

The damage is not the row count. ``_query_db_season_by_code`` resolves a season
with ``MIN(season_id)``, and in 207 of the 290 groups that row is a barren
placeholder: for 1982-1998 the counter rows hold no games at all while the
``YYYY00`` row holds 241-532 of them. A game saved today is assigned to the
empty row, so the season splits across two ids *with data on both sides* -- which
is harder to unpick than the empty row that is there now.

The survivor rule is therefore neither "smallest id" nor "newest convention". It
is the row that already holds the season:

1. the most ``game`` rows (the games are the data; a label can be copied);
2. then a complete ``start_date``/``end_date`` span (``LeagueStageResolver``
   reads it for stage dates);
3. then the most ``rag_chunks`` rows;
4. then the ``year * 100 + code`` id, then the lowest id (deterministic).

Against production this retires 343 rows and moves **zero** ``game`` rows: every
group's games already sit on the survivor, and the two candidate rules never
disagree. The only references that move are ``rag_chunks.season_id`` (3,184
rows), which is search metadata. When a survivor does lack a span that a retired
row carries, the span is copied onto the survivor rather than the games being
moved.

What it will not do
-------------------
It will not merge a group whose rows carry two different complete spans. A span
drives stage resolution, so two spans are two claims about when the postseason
happened and neither is a duplicate of the other; those groups go to ``review``
and stay untouched. A differing ``league_type_name`` is *not* blocking: the
survivor's name is kept and the retired row's name is recorded in the plan, so
retiring a label no reference points at loses nothing.

``rag_chunks_bak_20261021`` also has a ``season_id`` column and is left alone: it
is an inactive snapshot of the index as it stood on 2026-10-21, and rewriting it
would claim the snapshot was taken after this repair.

Safety
------
Dry-run by default: it writes a plan file and prints a summary. Writing needs
``--apply`` **and** ``KBO_ALLOW_SEASON_DEDUPE=1``, plus ``--plan``. The plan is
hash-pinned, so the rows that are deleted are the rows that were reviewed, and
every reference count in it is re-checked against the database before the first
UPDATE. A JSON snapshot of every affected row and every moved reference is
written before any write; ``--rollback <file> --apply`` restores it.

Usage
-----
    python3 -m scripts.maintenance.dedupe_kbo_seasons
    python3 -m scripts.maintenance.dedupe_kbo_seasons --year 2025
    KBO_ALLOW_SEASON_DEDUPE=1 python3 -m scripts.maintenance.dedupe_kbo_seasons \\
        --plan data/repair_backups/kbo_seasons_plan_<stamp>.json --apply
    KBO_ALLOW_SEASON_DEDUPE=1 python3 -m scripts.maintenance.dedupe_kbo_seasons \\
        --rollback data/repair_backups/kbo_seasons_dedupe_<stamp>.json --apply
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import bindparam, text

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

logger = logging.getLogger(__name__)

#: Both are required to write, matching the other data-repair scripts.
APPLY_FLAG = "--apply"
ENV_GATE = "KBO_ALLOW_SEASON_DEDUPE"

#: Where the plan, the snapshot and the rollback source are written.
ARCHIVE_DIR = Path("data/repair_backups")

#: Tables whose ``season_id`` points at ``kbo_seasons``.
REFERENCE_TABLES = ("game", "rag_chunks")

#: ``kbo_seasons`` columns a survivor may inherit from a row it retires.
MERGE_COLUMNS = ("league_type_name", "start_date", "end_date")

#: Exit codes.
EXIT_OK = 0
EXIT_INVALID = 2
EXIT_DENIED = 3

_SEASONS_SQL = text(
    "select season_id, season_year, league_type_code, league_type_name, start_date, end_date from kbo_seasons",
)
_GAME_REFS_SQL = text("select season_id, count(*) from game where season_id is not null group by season_id")
_RAG_REFS_SQL = text("select season_id, count(*) from rag_chunks where season_id is not null group by season_id")
_GAME_TOTAL_SQL = text("select count(*) from game")
_DUPLICATE_GROUPS_SQL = text(
    "select season_year, league_type_code, count(*) from kbo_seasons "
    "group by season_year, league_type_code having count(*) > 1",
)
_REF_ROWS_SQL = {
    "game": text("select id, season_id from game where season_id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
    "rag_chunks": text("select id, season_id from rag_chunks where season_id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
}
_REASSIGN_SQL = {
    "game": text("update game set season_id = :canonical where season_id = :retired"),
    "rag_chunks": text("update rag_chunks set season_id = :canonical where season_id = :retired"),
}
_REFS_LEFT_SQL = {
    "game": text("select count(*) from game where season_id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
    "rag_chunks": text("select count(*) from rag_chunks where season_id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
}
_DELETE_SEASONS_SQL = text("delete from kbo_seasons where season_id in :ids").bindparams(
    bindparam("ids", expanding=True),
)
_SEASON_EXISTS_SQL = text("select season_year, league_type_code from kbo_seasons where season_id = :season_id")
_INSERT_SEASON_SQL = text(
    "insert into kbo_seasons "
    "(season_id, season_year, league_type_code, league_type_name, start_date, end_date) "
    "values (:season_id, :season_year, :league_type_code, :league_type_name, :start_date, :end_date)",
)
_FILL_SQL = {
    "league_type_name": text(
        "update kbo_seasons set league_type_name = :value where season_id = :season_id and league_type_name is null",
    ),
    "start_date": text(
        "update kbo_seasons set start_date = :value where season_id = :season_id and start_date is null",
    ),
    "end_date": text("update kbo_seasons set end_date = :value where season_id = :season_id and end_date is null"),
}
_RESTORE_COLUMN_SQL = {
    "league_type_name": text("update kbo_seasons set league_type_name = :value where season_id = :season_id"),
    "start_date": text("update kbo_seasons set start_date = :value where season_id = :season_id"),
    "end_date": text("update kbo_seasons set end_date = :value where season_id = :season_id"),
}
_RESTORE_REFS_SQL = {
    "game": text("update game set season_id = :season_id where id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
    "rag_chunks": text("update rag_chunks set season_id = :season_id where id in :ids").bindparams(
        bindparam("ids", expanding=True),
    ),
}


def _iso(value: Any) -> str | None:
    """Render a date-like value as an ISO string for the plan and the snapshot."""
    if value is None:
        return None
    if isinstance(value, date | datetime):
        return value.isoformat()
    return str(value)


@dataclass(frozen=True)
class SeasonRow:
    """One ``kbo_seasons`` row together with how many rows point at it."""

    season_id: int
    season_year: int
    league_type_code: int
    league_type_name: str | None
    start_date: Any
    end_date: Any
    game_refs: int = 0
    rag_refs: int = 0

    @property
    def has_span(self) -> bool:
        """Whether both ends of the season window are recorded."""
        return self.start_date is not None and self.end_date is not None

    @property
    def convention_id(self) -> int:
        """The ``year * 100 + code`` id the current writers create."""
        return self.season_year * 100 + self.league_type_code

    @property
    def references(self) -> int:
        """Total rows pointing at this season."""
        return self.game_refs + self.rag_refs


def survivor_key(row: SeasonRow) -> tuple[int, int, int, int, int]:
    """Rank the rows of one group; the highest key survives.

    Games come first because they are the data being kept; a span is a label
    that can be copied onto the survivor, while 500 game rows cannot be moved
    without touching operational rows for no gain.
    """
    return (
        row.game_refs,
        1 if row.has_span else 0,
        row.rag_refs,
        1 if row.season_id == row.convention_id else 0,
        -row.season_id,
    )


@dataclass(frozen=True)
class RetiredRow:
    """A row that loses its identity, with the references that must move first."""

    season_id: int
    game_refs: int
    rag_refs: int


@dataclass(frozen=True)
class SeasonMerge:
    """One duplicate group collapsed onto its survivor."""

    season_year: int
    league_type_code: int
    canonical: int
    retired: tuple[RetiredRow, ...]
    inherited: dict[str, str] = field(default_factory=dict)
    notes: tuple[str, ...] = ()

    @property
    def reassign_game(self) -> int:
        """Game rows that change season id."""
        return sum(row.game_refs for row in self.retired)

    @property
    def reassign_rag(self) -> int:
        """Chunk rows that change season id."""
        return sum(row.rag_refs for row in self.retired)


@dataclass(frozen=True)
class ReviewGroup:
    """A group left untouched because merging it would need a decision."""

    season_year: int
    league_type_code: int
    reason: str
    rows: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class DedupePlan:
    """The reviewed list of merges, pinned by digest."""

    generated_at_utc: str
    git_commit: str
    scope_years: tuple[int, ...] | None
    merges: tuple[SeasonMerge, ...]
    review: tuple[ReviewGroup, ...]
    plan_sha256: str

    @property
    def retired_rows(self) -> int:
        """Rows this plan deletes."""
        return sum(len(merge.retired) for merge in self.merges)

    @property
    def reassign_game(self) -> int:
        """Game rows this plan moves."""
        return sum(merge.reassign_game for merge in self.merges)

    @property
    def reassign_rag(self) -> int:
        """Chunk rows this plan moves."""
        return sum(merge.reassign_rag for merge in self.merges)

    def to_dict(self) -> dict[str, Any]:
        """Render the plan as JSON-ready data."""
        return {
            "generated_at_utc": self.generated_at_utc,
            "git_commit": self.git_commit,
            "scope_years": list(self.scope_years) if self.scope_years is not None else None,
            "plan_sha256": self.plan_sha256,
            "totals": {
                "groups": len(self.merges),
                "retired_rows": self.retired_rows,
                "reassign_game": self.reassign_game,
                "reassign_rag": self.reassign_rag,
                "review_groups": len(self.review),
            },
            "merges": [
                {
                    "season_year": merge.season_year,
                    "league_type_code": merge.league_type_code,
                    "canonical": merge.canonical,
                    "retired": [
                        {
                            "season_id": row.season_id,
                            "game_refs": row.game_refs,
                            "rag_refs": row.rag_refs,
                        }
                        for row in merge.retired
                    ],
                    "inherited": merge.inherited,
                    "notes": list(merge.notes),
                }
                for merge in self.merges
            ],
            "review": [
                {
                    "season_year": group.season_year,
                    "league_type_code": group.league_type_code,
                    "reason": group.reason,
                    "rows": list(group.rows),
                }
                for group in self.review
            ],
        }


def plan_digest(merges: Sequence[SeasonMerge]) -> str:
    """Hash the decisions that delete rows, so an edited plan cannot be applied.

    Only the identity moves are hashed. Counts and notes are deliberately
    excluded: they are evidence about the database at planning time, and the
    apply step re-reads them anyway.
    """
    payload = [{"canonical": merge.canonical, "retired": [row.season_id for row in merge.retired]} for merge in merges]
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _inherit(survivor: SeasonRow, retired: Sequence[SeasonRow]) -> tuple[dict[str, str], list[str], str | None]:
    """Decide which fields the survivor takes from the rows it retires."""
    inherited: dict[str, str] = {}
    notes: list[str] = []
    for column in MERGE_COLUMNS:
        current = getattr(survivor, column)
        candidates = {getattr(row, column) for row in retired if getattr(row, column) is not None}
        if current is None:
            if len(candidates) == 1:
                inherited[column] = _iso(candidates.pop()) or ""
            elif len(candidates) > 1:
                rendered = sorted(_iso(value) or "" for value in candidates)
                return inherited, notes, f"cannot inherit {column}: {rendered}"
        else:
            for value in sorted(candidates, key=str):
                if value != current:
                    notes.append(f"retires a row whose {column}={_iso(value)!r}; keeping {_iso(current)!r}")
    return inherited, notes, None


def _group_rows(rows: Sequence[SeasonRow]) -> dict[tuple[int, int], list[SeasonRow]]:
    groups: dict[tuple[int, int], list[SeasonRow]] = defaultdict(list)
    for row in rows:
        groups[(row.season_year, row.league_type_code)].append(row)
    return groups


def build_plan(
    rows: Sequence[SeasonRow],
    *,
    years: Sequence[int] | None = None,
    now: datetime | None = None,
    git_commit: str = "unknown",
) -> DedupePlan:
    """Decide, for every duplicate group, which row survives.

    Pure: it reads the rows it is given and nothing else, so the survivor rule
    can be tested without a database.
    """
    scope = tuple(sorted(set(years))) if years is not None else None
    merges: list[SeasonMerge] = []
    review: list[ReviewGroup] = []
    for (season_year, league_type_code), members in sorted(_group_rows(rows).items()):
        if scope is not None and season_year not in scope:
            continue
        if len(members) < 2:
            continue
        spans = {(_iso(row.start_date), _iso(row.end_date)) for row in members if row.has_span}
        if len(spans) > 1:
            review.append(
                ReviewGroup(
                    season_year=season_year,
                    league_type_code=league_type_code,
                    reason="two complete spans disagree",
                    rows=tuple(
                        {
                            "season_id": row.season_id,
                            "start_date": _iso(row.start_date),
                            "end_date": _iso(row.end_date),
                            "game_refs": row.game_refs,
                            "rag_refs": row.rag_refs,
                        }
                        for row in sorted(members, key=lambda item: item.season_id)
                    ),
                ),
            )
            continue
        survivor = max(members, key=survivor_key)
        losers = sorted(
            (row for row in members if row.season_id != survivor.season_id),
            key=lambda row: row.season_id,
        )
        inherited, notes, ambiguous = _inherit(survivor, losers)
        if ambiguous is not None:
            review.append(
                ReviewGroup(
                    season_year=season_year,
                    league_type_code=league_type_code,
                    reason=ambiguous,
                    rows=tuple(
                        {
                            "season_id": row.season_id,
                            "league_type_name": row.league_type_name,
                            "game_refs": row.game_refs,
                            "rag_refs": row.rag_refs,
                        }
                        for row in sorted(members, key=lambda item: item.season_id)
                    ),
                ),
            )
            continue
        merges.append(
            SeasonMerge(
                season_year=season_year,
                league_type_code=league_type_code,
                canonical=survivor.season_id,
                retired=tuple(
                    RetiredRow(season_id=row.season_id, game_refs=row.game_refs, rag_refs=row.rag_refs)
                    for row in losers
                ),
                inherited=inherited,
                notes=tuple(notes),
            ),
        )
    stamp = (now or datetime.now(UTC)).isoformat()
    return DedupePlan(
        generated_at_utc=stamp,
        git_commit=git_commit,
        scope_years=scope,
        merges=tuple(merges),
        review=tuple(review),
        plan_sha256=plan_digest(merges),
    )


def load_rows(connection: Connection) -> list[SeasonRow]:
    """Read every season row with its reference counts."""
    game_refs = {int(season_id): int(count) for season_id, count in connection.execute(_GAME_REFS_SQL)}
    rag_refs = {int(season_id): int(count) for season_id, count in connection.execute(_RAG_REFS_SQL)}
    return [
        SeasonRow(
            season_id=int(row["season_id"]),
            season_year=int(row["season_year"]),
            league_type_code=int(row["league_type_code"]),
            league_type_name=row["league_type_name"],
            start_date=row["start_date"],
            end_date=row["end_date"],
            game_refs=game_refs.get(int(row["season_id"]), 0),
            rag_refs=rag_refs.get(int(row["season_id"]), 0),
        )
        for row in connection.execute(_SEASONS_SQL).mappings()
    ]


def _row_payload(row: SeasonRow) -> dict[str, Any]:
    return {
        "season_id": row.season_id,
        "season_year": row.season_year,
        "league_type_code": row.league_type_code,
        "league_type_name": row.league_type_name,
        "start_date": _iso(row.start_date),
        "end_date": _iso(row.end_date),
    }


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def write_plan(plan: DedupePlan, path: Path) -> Path:
    """Persist the plan so the reviewed decisions are the applied decisions."""
    _write_json(path, plan.to_dict())
    return path


def load_plan(path: Path) -> DedupePlan:
    """Read a plan and verify its digest."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        message = f"invalid JSON in plan {path}: {exc}"
        raise ValueError(message) from exc
    merges = tuple(
        SeasonMerge(
            season_year=int(entry["season_year"]),
            league_type_code=int(entry["league_type_code"]),
            canonical=int(entry["canonical"]),
            retired=tuple(
                RetiredRow(
                    season_id=int(row["season_id"]),
                    game_refs=int(row["game_refs"]),
                    rag_refs=int(row["rag_refs"]),
                )
                for row in entry["retired"]
            ),
            inherited={str(key): str(value) for key, value in entry.get("inherited", {}).items()},
            notes=tuple(entry.get("notes", ())),
        )
        for entry in payload["merges"]
    )
    digest = plan_digest(merges)
    if digest != payload.get("plan_sha256"):
        message = f"plan digest mismatch: file={payload.get('plan_sha256')}, recomputed={digest}"
        raise ValueError(message)
    scope = payload.get("scope_years")
    return DedupePlan(
        generated_at_utc=str(payload.get("generated_at_utc", "unknown")),
        git_commit=str(payload.get("git_commit", "unknown")),
        scope_years=tuple(int(year) for year in scope) if scope is not None else None,
        merges=merges,
        review=(),
        plan_sha256=digest,
    )


def _verify_retired(retired: RetiredRow, gone: SeasonRow | None, survivor: SeasonRow) -> None:
    """Refuse to retire a row the plan did not describe."""
    if gone is None:
        message = f"season {retired.season_id} is already gone; the plan is stale"
        raise ValueError(message)
    if (gone.season_year, gone.league_type_code) != (survivor.season_year, survivor.league_type_code):
        message = (
            f"season {retired.season_id} is ({gone.season_year},{gone.league_type_code}), "
            f"survivor {survivor.season_id} is ({survivor.season_year},{survivor.league_type_code})"
        )
        raise ValueError(message)
    if (gone.game_refs, gone.rag_refs) != (retired.game_refs, retired.rag_refs):
        message = (
            f"season {retired.season_id}: plan says game={retired.game_refs} rag={retired.rag_refs}, "
            f"database holds game={gone.game_refs} rag={gone.rag_refs}; re-plan"
        )
        raise ValueError(message)


def _verify_plan(plan: DedupePlan, rows: dict[int, SeasonRow]) -> None:
    """Re-check every reviewed row against the database before the first write."""
    for merge in plan.merges:
        survivor = rows.get(merge.canonical)
        if survivor is None:
            message = f"canonical season {merge.canonical} is not in kbo_seasons"
            raise ValueError(message)
        for retired in merge.retired:
            _verify_retired(retired, rows.get(retired.season_id), survivor)


def _capture_snapshot(
    connection: Connection,
    plan: DedupePlan,
    rows: dict[int, SeasonRow],
    *,
    retired_ids: Sequence[int],
    canonical_ids: Sequence[int],
    archive_dir: Path,
    now: datetime | None,
) -> Path:
    """Write the rollback source before the first write."""
    snapshot = {
        "generated_at_utc": (now or datetime.now(UTC)).isoformat(),
        "plan_sha256": plan.plan_sha256,
        "plan_generated_at_utc": plan.generated_at_utc,
        "git_commit": plan.git_commit,
        "seasons": [_row_payload(rows[season_id]) for season_id in sorted({*canonical_ids, *retired_ids})],
        "references": {
            table: [[int(pk), int(season_id)] for pk, season_id in connection.execute(sql, {"ids": retired_ids})]
            for table, sql in _REF_ROWS_SQL.items()
        },
        "merges": [
            {
                "season_year": merge.season_year,
                "league_type_code": merge.league_type_code,
                "canonical": merge.canonical,
                "retired": [row.season_id for row in merge.retired],
                "inherited": merge.inherited,
            }
            for merge in plan.merges
        ],
    }
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    snapshot_path = archive_dir / f"kbo_seasons_dedupe_{stamp}.json"
    _write_json(snapshot_path, snapshot)
    return snapshot_path


def _fill_inherited(connection: Connection, plan: DedupePlan) -> dict[str, int]:
    """Copy the fields a survivor lacks from the rows it retires."""
    filled: dict[str, int] = {}
    for merge in plan.merges:
        for column, value in merge.inherited.items():
            if column not in _FILL_SQL:
                message = f"plan inherits unknown column {column!r}"
                raise ValueError(message)
            moved = connection.execute(
                _FILL_SQL[column],
                {"value": value, "season_id": merge.canonical},
            ).rowcount
            filled[column] = filled.get(column, 0) + int(moved or 0)
    return filled


def _reassign_references(connection: Connection, plan: DedupePlan) -> dict[str, int]:
    """Move every reference off the retired ids; the count must match the plan."""
    moved_refs = dict.fromkeys(REFERENCE_TABLES, 0)
    for merge in plan.merges:
        for retired in merge.retired:
            for table, sql in _REASSIGN_SQL.items():
                actual = int(
                    connection.execute(
                        sql,
                        {"canonical": merge.canonical, "retired": retired.season_id},
                    ).rowcount
                    or 0,
                )
                expected = retired.game_refs if table == "game" else retired.rag_refs
                if actual != expected:
                    message = f"season {retired.season_id}: moved {actual} {table} rows, plan expected {expected}"
                    raise ValueError(message)
                moved_refs[table] += actual
    return moved_refs


def _delete_and_verify(
    connection: Connection,
    plan: DedupePlan,
    retired_ids: Sequence[int],
    games_before: int,
) -> int:
    """Delete the retired rows and prove nothing was orphaned or lost."""
    for table, sql in _REFS_LEFT_SQL.items():
        left = int(connection.execute(sql, {"ids": retired_ids}).scalar_one())
        if left:
            message = f"{left} {table} rows still point at a retired season; nothing deleted"
            raise ValueError(message)

    deleted = int(connection.execute(_DELETE_SEASONS_SQL, {"ids": retired_ids}).rowcount or 0)
    if deleted != len(retired_ids):
        message = f"deleted {deleted} rows, plan retires {len(retired_ids)}"
        raise ValueError(message)

    duplicates = [tuple(row) for row in connection.execute(_DUPLICATE_GROUPS_SQL)]
    if plan.scope_years is not None:
        in_scope = set(plan.scope_years)
        duplicates = [row for row in duplicates if int(row[0]) in in_scope]
    if duplicates:
        message = f"duplicate groups remain after the merge: {duplicates[:5]}"
        raise ValueError(message)

    games_after = int(connection.execute(_GAME_TOTAL_SQL).scalar_one())
    if games_after != games_before:
        message = f"game row count changed: {games_before} -> {games_after}"
        raise ValueError(message)
    return deleted


def apply_plan(
    connection: Connection,
    plan: DedupePlan,
    *,
    archive_dir: Path = ARCHIVE_DIR,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Merge every group in the plan; the caller owns the transaction."""
    retired_ids = sorted({row.season_id for merge in plan.merges for row in merge.retired})
    if not retired_ids:
        return {"status": "NOTHING_TO_DO", "retired": 0, "reassign_game": 0, "reassign_rag": 0}
    canonical_ids = sorted({merge.canonical for merge in plan.merges})
    overlap = set(canonical_ids) & set(retired_ids)
    if overlap:
        message = f"plan retires a survivor: {sorted(overlap)}"
        raise ValueError(message)

    rows = {row.season_id: row for row in load_rows(connection)}
    _verify_plan(plan, rows)
    games_before = int(connection.execute(_GAME_TOTAL_SQL).scalar_one())
    snapshot_path = _capture_snapshot(
        connection,
        plan,
        rows,
        retired_ids=retired_ids,
        canonical_ids=canonical_ids,
        archive_dir=archive_dir,
        now=now,
    )
    filled = _fill_inherited(connection, plan)
    moved_refs = _reassign_references(connection, plan)
    deleted = _delete_and_verify(connection, plan, retired_ids, games_before)

    return {
        "status": "MERGED",
        "groups": len(plan.merges),
        "retired": deleted,
        "reassign_game": moved_refs["game"],
        "reassign_rag": moved_refs["rag_chunks"],
        "filled": filled,
        "snapshot": str(snapshot_path),
    }


def _restore_seasons(connection: Connection, snapshot: dict[str, Any]) -> int:
    """Re-insert the retired rows, refusing to overwrite a different season."""
    restored = 0
    for season in snapshot["seasons"]:
        season_id = int(season["season_id"])
        existing = connection.execute(_SEASON_EXISTS_SQL, {"season_id": season_id}).first()
        if existing is not None:
            if (int(existing[0]), int(existing[1])) != (int(season["season_year"]), int(season["league_type_code"])):
                message = f"season {season_id} exists with another year/code; refusing to overwrite"
                raise ValueError(message)
            continue
        connection.execute(_INSERT_SEASON_SQL, {**season, "season_id": season_id})
        restored += 1
    return restored


def _restore_references(connection: Connection, snapshot: dict[str, Any]) -> int:
    """Point the recorded rows back at the season they had before the merge."""
    restored = 0
    for table, pairs in snapshot["references"].items():
        by_season: dict[int, list[int]] = defaultdict(list)
        for pk, season_id in pairs:
            by_season[int(season_id)].append(int(pk))
        for season_id, ids in by_season.items():
            restored += int(
                connection.execute(_RESTORE_REFS_SQL[table], {"season_id": season_id, "ids": ids}).rowcount or 0,
            )
    return restored


def _restore_columns(connection: Connection, snapshot: dict[str, Any]) -> None:
    """Put back the span and name each row carried when the snapshot was taken.

    ``None`` is restored as ``None``: the snapshot is the state to return to, and
    a span this repair copied onto a survivor must be cleared again or the undo
    would leave the row claiming a window it did not have.
    """
    for season in snapshot["seasons"]:
        for column in MERGE_COLUMNS:
            connection.execute(
                _RESTORE_COLUMN_SQL[column],
                {"value": season.get(column), "season_id": int(season["season_id"])},
            )


def rollback(connection: Connection, snapshot_path: Path) -> dict[str, Any]:
    """Restore the seasons and references recorded in a snapshot; caller owns the transaction."""
    try:
        snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        message = f"invalid JSON in snapshot {snapshot_path}: {exc}"
        raise ValueError(message) from exc
    if not isinstance(snapshot, dict) or not {"seasons", "references"} <= set(snapshot):
        message = f"{snapshot_path} is not a dedupe snapshot (expected 'seasons' and 'references')"
        raise ValueError(message)

    restored_seasons = _restore_seasons(connection, snapshot)
    restored_refs = _restore_references(connection, snapshot)
    _restore_columns(connection, snapshot)

    return {
        "status": "ROLLED_BACK",
        "restored_seasons": restored_seasons,
        "restored_refs": restored_refs,
        "snapshot": str(snapshot_path),
    }


def _denied_reason(apply: bool) -> str | None:
    if not apply:
        return None
    if os.getenv(ENV_GATE) != "1":
        return f"{APPLY_FLAG} needs {ENV_GATE}=1"
    return None


def _git_commit() -> str:
    """Return the current commit, or ``unknown`` when git is unavailable."""
    import subprocess

    try:
        result = subprocess.run(
            ["/usr/bin/git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            cwd=Path.cwd(),
        )
    except subprocess.CalledProcessError, FileNotFoundError, OSError:
        return "unknown"
    return result.stdout.strip() or "unknown"


def _open_connection(db_url: str | None) -> Connection:
    from src.db.engine import Engine, create_engine_for_url

    target = Engine if db_url is None else create_engine_for_url(db_url)
    return target.connect()


def main(argv: Sequence[str] | None = None) -> int:
    """Preview, apply or roll back the season merge.

    Args:
        argv: Command-line arguments.

    Returns:
        Process exit code.

    """
    logging.basicConfig(level=logging.INFO, format="%(levelname)s:%(name)s:%(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--year", type=int, action="append", dest="years", help="Restrict to a season year (repeatable)"
    )
    parser.add_argument("--plan", type=Path, help=f"Apply this reviewed plan (needs {APPLY_FLAG} and {ENV_GATE}=1)")
    parser.add_argument("--plan-out", type=Path, help="Where the dry-run plan is written")
    parser.add_argument("--rollback", type=Path, help=f"Restore this snapshot (needs {APPLY_FLAG} and {ENV_GATE}=1)")
    parser.add_argument("--apply", action="store_true", help="Write; dry-run is the default")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Render JSON output")
    parser.add_argument("--db-url", default=None, help="Target database URL (default: the configured engine)")
    args = parser.parse_args(argv)

    if args.rollback is not None and args.plan is not None:
        sys.stderr.write("dedupe_invalid: --rollback and --plan are exclusive\n")
        return EXIT_INVALID
    if args.apply and args.rollback is None and args.plan is None:
        sys.stderr.write(f"dedupe_invalid: {APPLY_FLAG} needs --plan (or --rollback); dry-run wrote nothing\n")
        return EXIT_INVALID
    denied = _denied_reason(args.apply)
    if denied is not None:
        sys.stderr.write(f"dedupe_denied: {denied}\n")
        return EXIT_DENIED

    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    connection = _open_connection(args.db_url)
    try:
        if args.rollback is not None:
            if not args.apply:
                sys.stderr.write(f"dedupe_invalid: --rollback needs {APPLY_FLAG}\n")
                return EXIT_INVALID
            with connection.begin():
                report = rollback(connection, args.rollback)
            return _render(report, args.as_json)

        if args.plan is not None:
            if not args.apply:
                sys.stderr.write(f"dedupe_invalid: --plan needs {APPLY_FLAG}\n")
                return EXIT_INVALID
            try:
                plan = load_plan(args.plan)
            except ValueError as exc:
                sys.stderr.write(f"dedupe_invalid: {exc}\n")
                return EXIT_INVALID
            try:
                with connection.begin():
                    report = apply_plan(connection, plan)
            except ValueError as exc:
                sys.stderr.write(f"dedupe_aborted: {exc}\n")
                return EXIT_INVALID
            report["plan"] = str(args.plan)
            return _render(report, args.as_json)

        plan = build_plan(load_rows(connection), years=args.years, git_commit=_git_commit())
        plan_path = args.plan_out or ARCHIVE_DIR / f"kbo_seasons_plan_{stamp}.json"
        write_plan(plan, plan_path)
    finally:
        connection.close()

    summary = {
        "status": "DRY_RUN",
        "plan": str(plan_path),
        "groups": len(plan.merges),
        "retired_rows": plan.retired_rows,
        "reassign_game": plan.reassign_game,
        "reassign_rag": plan.reassign_rag,
        "review_groups": len(plan.review),
        "plan_sha256": plan.plan_sha256,
        "review": [
            {
                "season_year": group.season_year,
                "league_type_code": group.league_type_code,
                "reason": group.reason,
            }
            for group in plan.review
        ],
    }
    return _render(summary, args.as_json)


def _render(report: dict[str, Any], as_json: bool) -> int:
    if as_json:
        sys.stdout.write(json.dumps(report, ensure_ascii=False, default=str) + "\n")
        return EXIT_OK
    for key, value in report.items():
        if key == "review":
            continue
        sys.stdout.write(f"{key}={value}\n")
    for group in report.get("review", ()):
        sys.stdout.write(
            f"    review ({group['season_year']},{group['league_type_code']}): {group['reason']}\n",
        )
    if report.get("status") == "DRY_RUN":
        sys.stdout.write(
            f"next: review the plan, then run with {APPLY_FLAG} and {ENV_GATE}=1\n",
        )
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
