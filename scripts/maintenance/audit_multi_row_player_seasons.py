"""Read-only audit of player-season rows that share one identity.

Why this exists
---------------
The season tables are keyed by ``(player_id, season, league, level, team_code)``,
yet the same season is stored several times: the raw team label and the
canonical team code disagree, a profile row and an aggregated row carry the same
numbers, or a mid-season move produced two rows. A backfill cannot decide which
row to write without a rule, so it skips them; this audit applies the proposed
rules and reports what each group would need before anything is merged.

Rules
-----
* **Group key**: ``(player_id, season, normalized team)`` where the normalized
  team is ``COALESCE(canonical_team_code, team_code)``. Measured on the stored
  rows, the canonical code matches the game rows more often than the raw label
  (pitching 23 vs 5 game-count wins, batting 31 vs 7), so it is the key.
* **Winner**: the quality gate's own source priority
  (``CUMULATIVE_SOURCE_PRIORITY``), then larger volume, then more non-null
  compared columns, then the lowest id. Deriving it from the gate instead of
  copying the order keeps validation and repair pointed at the same row.
* **Action**:
  - ``RETIRE_DUPLICATE`` -- every row in the group has the same stat signature.
  - ``REVIEW_VALUES`` -- the rows disagree on at least one compared column.
  - ``REVIEW_TEAM`` -- a row's raw team label disagrees with its canonical code,
    or the same stat signature appears under two team keys in one season.
  - ``KEEP_BOTH`` -- a ``REVIEW_TEAM`` pair an operator confirmed as two real rows
    (see *Accepted pairs* below).
  Only ``RETIRE_DUPLICATE`` is ever a candidate for an automated retire, and
  this tool writes nothing: it produces the review CSV.

Accepted pairs
--------------
A pair can be confirmed as "keep both" (two teams really played this player in
one season). The acceptance is a CSV row keyed by the two row ids and a
signature digest, so it stops applying the moment any compared value, team
label or row id changes -- an acceptance never hides a later edit. Use
``--accepted PATH`` to load one; ``scripts.maintenance.resolve_review_team_pairs
--record-keep-both PATH`` writes the pairs it held.

Usage
-----
  python3 -m scripts.maintenance.audit_multi_row_player_seasons [--output PATH.csv]
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import create_engine, text

from src.constants import KST
from src.validators.quality_gate import CUMULATIVE_SOURCE_PRIORITY

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

TABLE = {"pitching": "player_season_pitching", "batting": "player_season_batting"}
VOLUME_COLUMN = {"pitching": "innings_outs", "batting": "plate_appearances"}
COMPARED_COLUMNS: dict[str, tuple[str, ...]] = {
    "pitching": (
        "games",
        "innings_outs",
        "wins",
        "losses",
        "saves",
        "holds",
        "hits_allowed",
        "home_runs_allowed",
        "walks_allowed",
        "strikeouts",
        "earned_runs",
    ),
    "batting": (
        "plate_appearances",
        "at_bats",
        "hits",
        "walks",
        "hbp",
        "sacrifice_hits",
        "sacrifice_flies",
        "strikeouts",
        "home_runs",
    ),
}

ACTION_RETIRE = "RETIRE_DUPLICATE"
ACTION_VALUES = "REVIEW_VALUES"
ACTION_TEAM = "REVIEW_TEAM"
ACTION_KEEP_BOTH = "KEEP_BOTH"

_SOURCE_RANK = {source: rank for rank, source in enumerate(CUMULATIVE_SOURCE_PRIORITY)}


@dataclass(frozen=True)
class SeasonRow:
    """One ``REGULAR`` / ``KBO1`` season row reduced to what the rules compare."""

    row_id: int
    player_id: int
    season: int
    domain: str
    source: str | None
    team_code: str | None
    canonical_team_code: str | None
    values: dict[str, Any]

    @property
    def team(self) -> str:
        return str(self.canonical_team_code or self.team_code or "")

    @property
    def non_null(self) -> int:
        return sum(1 for column in COMPARED_COLUMNS[self.domain] if self.values.get(column) is not None)


@dataclass(frozen=True)
class AuditRow:
    """One row of the review CSV: a season row plus its group's verdict."""

    domain: str
    group_team: str
    group_rows: int
    group_variants: int
    team_conflict: bool
    cross_team_duplicate: bool
    action: str
    is_winner: bool
    rank: int
    row: SeasonRow
    detail: str = field(default="")

    def as_csv(self) -> list[Any]:
        return [
            self.domain,
            self.row.player_id,
            self.row.season,
            self.group_team,
            self.group_rows,
            self.row.row_id,
            self.row.source or "",
            self.row.team_code or "",
            self.row.canonical_team_code or "",
            self.row.values.get(VOLUME_COLUMN[self.domain]),
            self.row.non_null,
            self.rank,
            "yes" if self.is_winner else "no",
            self.group_variants,
            "yes" if self.team_conflict else "no",
            "yes" if self.cross_team_duplicate else "no",
            self.action,
            self.detail,
        ]


CSV_HEADER = [
    "domain",
    "player_id",
    "season",
    "group_team",
    "rows_in_group",
    "row_id",
    "source",
    "team_code",
    "canonical_team_code",
    "volume",
    "non_null",
    "rank",
    "is_winner",
    "group_stat_variants",
    "team_conflict",
    "cross_team_duplicate",
    "action",
    "detail",
]

ACCEPTANCE_HEADER = [
    "domain",
    "player_id",
    "season",
    "row_ids",
    "teams",
    "signature_sha256",
    "reason",
    "decided_at",
]


@dataclass(frozen=True)
class Acceptance:
    """One operator-confirmed keep-both pair, bound to the current row state."""

    domain: str
    player_id: int
    season: int
    row_ids: tuple[int, int]
    teams: str
    signature_sha256: str
    reason: str
    decided_at: str = ""

    @classmethod
    def for_pair(cls, domain: str, rows: list[SeasonRow], reason: str) -> Acceptance:
        """Build the acceptance for one two-row pair."""
        first, second = sorted(row.row_id for row in rows)
        return cls(
            domain=domain,
            player_id=rows[0].player_id,
            season=rows[0].season,
            row_ids=(first, second),
            teams="|".join(sorted({row.team for row in rows if row.team})),
            signature_sha256=pair_digest(domain, rows),
            reason=reason,
            decided_at=datetime.now(KST).isoformat(timespec="seconds"),
        )

    @property
    def key(self) -> tuple[str, int, int, tuple[int, ...]]:
        """Return the lookup key shared with :func:`load_acceptances`."""
        return (self.domain, self.player_id, self.season, self.row_ids)


def pair_digest(domain: str, rows: list[SeasonRow]) -> str:
    """Hash everything an acceptance vouches for, so any edit expires it."""
    payload = {
        "domain": domain,
        "player_id": rows[0].player_id,
        "season": rows[0].season,
        "rows": sorted(
            (
                row.row_id,
                row.team_code or "",
                row.canonical_team_code or "",
                [row.values.get(column) for column in COMPARED_COLUMNS[domain]],
            )
            for row in rows
        ),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def write_acceptances(acceptances: list[Acceptance], path: Path) -> None:
    """Persist keep-both acceptances as CSV."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(ACCEPTANCE_HEADER)
        for item in acceptances:
            writer.writerow(
                [
                    item.domain,
                    item.player_id,
                    item.season,
                    "-".join(str(row_id) for row_id in item.row_ids),
                    item.teams,
                    item.signature_sha256,
                    item.reason,
                    item.decided_at,
                ],
            )


def load_acceptances(path: Path | None) -> dict[tuple[str, int, int, tuple[int, ...]], str]:
    """Read keep-both acceptances, keyed by pair identity."""
    if path is None or not path.exists():
        return {}
    with path.open(encoding="utf-8") as handle:
        return {
            (
                row["domain"],
                int(row["player_id"]),
                int(row["season"]),
                tuple(sorted(int(part) for part in row["row_ids"].split("-"))),
            ): row["signature_sha256"]
            for row in csv.DictReader(handle)
        }


def annotate_accepted(
    audit: list[AuditRow],
    acceptances: dict[tuple[str, int, int, tuple[int, ...]], str],
) -> list[AuditRow]:
    """Mark accepted pairs ``KEEP_BOTH`` while their digest still matches."""
    if not acceptances:
        return audit
    by_player: dict[tuple[str, int, int], list[AuditRow]] = defaultdict(list)
    for item in audit:
        by_player[(item.domain, item.row.player_id, item.row.season)].append(item)

    accepted: set[int] = set()
    for (domain, player_id, season), items in by_player.items():
        clusters: dict[tuple[Any, ...], list[SeasonRow]] = defaultdict(list)
        for item in items:
            clusters[_row_signature(item.row)].append(item.row)
        for rows in clusters.values():
            if len(rows) != 2:
                continue
            row_ids = tuple(sorted(row.row_id for row in rows))
            digest = acceptances.get((domain, player_id, season, row_ids))
            if digest is not None and digest == pair_digest(domain, rows):
                accepted.update(row_ids)
    return [replace(item, action=ACTION_KEEP_BOTH) if item.row.row_id in accepted else item for item in audit]


def load_season_rows(conn: Connection, domain: str) -> list[SeasonRow]:
    """Read every ``REGULAR`` / ``KBO1`` row of one season table."""
    table = TABLE[domain]
    columns = ", ".join(COMPARED_COLUMNS[domain])
    query = f"""
        SELECT id, player_id, season, source, team_code, canonical_team_code, {columns}
        FROM {table}
        WHERE league = 'REGULAR' AND level = 'KBO1'
        ORDER BY player_id, season, id
    """
    rows: list[SeasonRow] = []
    for mapping in conn.execute(text(query)).mappings():
        rows.append(
            SeasonRow(
                row_id=int(mapping["id"]),
                player_id=int(mapping["player_id"]),
                season=int(mapping["season"]),
                domain=domain,
                source=mapping["source"],
                team_code=mapping["team_code"],
                canonical_team_code=mapping["canonical_team_code"],
                values={column: mapping[column] for column in COMPARED_COLUMNS[domain]},
            ),
        )
    return rows


def _rank_key(row: SeasonRow) -> tuple[int, int, int, int]:
    source = (row.source or "").strip().upper()
    return (
        _SOURCE_RANK.get(source, len(_SOURCE_RANK)),
        -(int(row.values.get(VOLUME_COLUMN[row.domain]) or 0)),
        -row.non_null,
        row.row_id,
    )


def _row_signature(row: SeasonRow) -> tuple[Any, ...]:
    return tuple(row.values.get(column) for column in COMPARED_COLUMNS[row.domain])


def _team_conflict(row: SeasonRow) -> bool:
    return bool(
        row.team_code
        and row.canonical_team_code
        and str(row.team_code).strip() != str(row.canonical_team_code).strip(),
    )


def _classify_group(
    group: list[SeasonRow],
    signatures_by_player: dict[tuple[int, int], dict[tuple[Any, ...], set[str]]],
) -> tuple[list[SeasonRow], int, bool, bool, str, str]:
    """Rank one team group and decide its action."""
    first = group[0]
    ranked = sorted(group, key=_rank_key)
    variants = len({_row_signature(row) for row in group})
    team_conflict = any(_team_conflict(row) for row in group)
    cross_team = any(
        len(signatures_by_player[(first.player_id, first.season)][_row_signature(row)]) > 1 for row in group
    )
    if team_conflict or cross_team:
        action = ACTION_TEAM
    elif variants > 1:
        action = ACTION_VALUES
    else:
        action = ACTION_RETIRE
    detail = ""
    if cross_team:
        detail = "the same stat signature also appears under another team key"
    elif team_conflict:
        detail = "team_code and canonical_team_code disagree"
    elif variants > 1:
        detail = f"{variants} stat signatures in one team group"
    return ranked, variants, team_conflict, cross_team, action, detail


def build_audit(rows: list[SeasonRow]) -> list[AuditRow]:
    """Apply the group/winner/action rules to one domain's rows."""
    by_team: dict[tuple[int, int, str], list[SeasonRow]] = defaultdict(list)
    for row in rows:
        by_team[(row.player_id, row.season, row.team)].append(row)

    signatures_by_player: dict[tuple[int, int], dict[tuple[Any, ...], set[str]]] = defaultdict(
        lambda: defaultdict(set),
    )
    for (player_id, season, team), group in by_team.items():
        for row in group:
            signatures_by_player[(player_id, season)][_row_signature(row)].add(team)

    audit: list[AuditRow] = []
    for (_player_id, _season, team), group in sorted(by_team.items()):
        ranked, variants, team_conflict, cross_team, action, detail = _classify_group(
            group,
            signatures_by_player,
        )
        if len(group) < 2 and not cross_team:
            continue
        audit.extend(
            AuditRow(
                domain=row.domain,
                group_team=team,
                group_rows=len(group),
                group_variants=variants,
                team_conflict=team_conflict,
                cross_team_duplicate=cross_team,
                action=action,
                is_winner=rank == 0,
                rank=rank,
                row=row,
                detail=detail,
            )
            for rank, row in enumerate(ranked)
        )
    return audit


def write_audit_csv(audit: list[AuditRow], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(CSV_HEADER)
        for item in audit:
            writer.writerow(item.as_csv())


def _run(conn: Connection, *, domains: tuple[str, ...], output: Path | None, accepted: Path | None) -> int:
    if conn.dialect.name == "postgresql":
        conn.execute(text("SET TRANSACTION READ ONLY"))
    audit: list[AuditRow] = []
    for domain in domains:
        audit.extend(build_audit(load_season_rows(conn, domain)))
    audit = annotate_accepted(audit, load_acceptances(accepted))

    actions = Counter(item.action for item in audit)
    groups = len({(item.domain, item.row.player_id, item.row.season, item.group_team) for item in audit})
    sys.stdout.write(f"{groups} multi-row group(s), {len(audit)} row(s)\n")
    for action in (ACTION_RETIRE, ACTION_VALUES, ACTION_TEAM, ACTION_KEEP_BOTH):
        sys.stdout.write(f"  {action}: {actions[action]} row(s)\n")
    if output is not None:
        write_audit_csv(audit, output)
        sys.stdout.write(f"wrote {output}\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the read-only audit."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--database-url", default=None, help="Defaults to DATABASE_URL.")
    parser.add_argument("--domain", choices=("all", "pitching", "batting"), default="all")
    parser.add_argument("--output", type=Path, default=None, help="Write the review rows as CSV.")
    parser.add_argument("--accepted", type=Path, default=None, help="Keep-both acceptance CSV.")
    args = parser.parse_args(argv)

    database_url = args.database_url or os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    domains = ("pitching", "batting") if args.domain == "all" else (args.domain,)

    engine = create_engine(database_url)
    with engine.connect() as conn:
        return _run(conn, domains=domains, output=args.output, accepted=args.accepted)


if __name__ == "__main__":
    raise SystemExit(main())
