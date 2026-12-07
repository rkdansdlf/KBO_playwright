"""Repair one season's boxscore discrepancies and merge duplicate game aliases.

The command scans every completed game in the requested calendar year, rather
than relying on the repair service's bounded candidate query. It is a dry run by
default. Applying changes requires both ``--apply`` and
``KBO_ALLOW_SEASON_BATCH_REPAIR=1``; a JSON snapshot of every candidate and alias
pair is written to ``data/repair_backups`` before the first database write.

Usage::

    python -m scripts.maintenance.repair_season_batch --year 2025
    KBO_ALLOW_SEASON_BATCH_REPAIR=1 python -m scripts.maintenance.repair_season_batch --year 2025 --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, delete, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.schema import UniqueConstraint

import src.models  # noqa: F401  Register all mapped game-linked tables.
from src.constants import KST
from src.db.engine import SessionLocal
from src.models.base import Base
from src.models.game import Game, GameIdAlias
from src.services.boxscore_repair_service import RepairCandidate, RepairOutcome
from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES
from src.validators.boxscore_verifier import verify_game_db_boxscore_integrity

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

BACKUP_DIR = Path("data/repair_backups")
ENV_GATE = "KBO_ALLOW_SEASON_BATCH_REPAIR"
IGNORED_MERGE_COLUMNS = frozenset({"id", "game_id", "created_at", "updated_at"})
PARENT_IDENTITY_COLUMNS = frozenset(
    {
        "id",
        "game_id",
        "game_date",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "season_id",
        "is_primary",
        "created_at",
        "updated_at",
    },
)
MERGE_AUXILIARY_TABLES = frozenset({"game_broadcasts", "game_mvps"})


@dataclass(frozen=True)
class AliasMergePlan:
    """One explicit alias-to-canonical pair found in a season."""

    alias_game_id: str
    canonical_game_id: str
    game_date: date
    issues: tuple[str, ...] = ()


@dataclass
class ConcurrentRepairReport:
    """Aggregate per-game results from the asynchronous repair workers."""

    total_candidates: int = 0
    repaired: int = 0
    failed: int = 0
    discrepancies: int = 0
    outcomes: list[RepairOutcome] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable report."""
        return {
            "total_candidates": self.total_candidates,
            "repaired": self.repaired,
            "failed": self.failed,
            "discrepancies": self.discrepancies,
            "outcomes": [asdict(outcome) for outcome in self.outcomes],
        }


@dataclass
class SeasonBatchReport:
    """Planning, execution, and post-validation results for one season."""

    year: int
    dry_run: bool
    games_scanned: int = 0
    candidates_found: int = 0
    repaired: int = 0
    failed: int = 0
    discrepancies: int = 0
    aliases_detected: int = 0
    aliases_merged: int = 0
    candidate_games: list[dict[str, Any]] = field(default_factory=list)
    alias_pairs: list[dict[str, Any]] = field(default_factory=list)
    alias_errors: list[str] = field(default_factory=list)
    remaining_candidates: list[dict[str, Any]] = field(default_factory=list)
    outcomes: list[RepairOutcome] = field(default_factory=list)
    backup_path: str | None = None
    post_validation_passed: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable report."""
        return {
            "year": self.year,
            "dry_run": self.dry_run,
            "games_scanned": self.games_scanned,
            "candidates_found": self.candidates_found,
            "repaired": self.repaired,
            "failed": self.failed,
            "discrepancies": self.discrepancies,
            "aliases_detected": self.aliases_detected,
            "aliases_merged": self.aliases_merged,
            "candidate_games": self.candidate_games,
            "alias_pairs": self.alias_pairs,
            "alias_errors": self.alias_errors,
            "remaining_candidates": self.remaining_candidates,
            "outcomes": [asdict(outcome) for outcome in self.outcomes],
            "backup_path": self.backup_path,
            "post_validation_passed": self.post_validation_passed,
        }


RepairWorker = Callable[[RepairCandidate], Awaitable[RepairOutcome]]


def scan_season_candidates(session: Session, year: int) -> tuple[list[Game], list[RepairCandidate]]:
    """Scan every completed game in a calendar year and run DB integrity checks."""
    start = date(year, 1, 1)
    end = date(year, 12, 31)
    games = list(
        session.scalars(
            select(Game).where(Game.game_date >= start, Game.game_date <= end).order_by(Game.game_date, Game.game_id),
        ).all(),
    )
    candidates: list[RepairCandidate] = []
    for game in games:
        if game.game_status not in COMPLETED_LIKE_GAME_STATUSES:
            continue
        is_valid, errors = verify_game_db_boxscore_integrity(session, game.game_id)
        if not is_valid:
            candidates.append(
                RepairCandidate(
                    game_id=game.game_id,
                    game_date=game.game_date.isoformat(),
                    source="integrity_checker",
                    reasons=errors,
                ),
            )
    return games, candidates


def find_alias_duplicates(session: Session, year: int) -> list[AliasMergePlan]:
    """Find alias links for which both duplicate game rows still exist."""
    alias_rows = list(session.scalars(select(GameIdAlias).order_by(GameIdAlias.alias_game_id)).all())
    all_ids = {row.alias_game_id for row in alias_rows} | {row.canonical_game_id for row in alias_rows}
    games = (
        {game.game_id: game for game in session.scalars(select(Game).where(Game.game_id.in_(all_ids))).all()}
        if all_ids
        else {}
    )
    alias_targets = {row.alias_game_id: row.canonical_game_id for row in alias_rows}

    plans: list[AliasMergePlan] = []
    for row in alias_rows:
        alias_game = games.get(row.alias_game_id)
        canonical_game = games.get(row.canonical_game_id)
        if alias_game is None or canonical_game is None:
            continue
        if year not in {alias_game.game_date.year, canonical_game.game_date.year}:
            continue

        issues: list[str] = []
        if row.alias_game_id == row.canonical_game_id:
            issues.append("alias points to itself")
        if row.canonical_game_id in alias_targets:
            issues.append("alias chain detected; refusing automatic merge")
        if alias_game.game_date != canonical_game.game_date:
            issues.append("alias and canonical dates differ")
        if (
            alias_game.away_score is not None
            and canonical_game.away_score is not None
            and alias_game.away_score != canonical_game.away_score
        ):
            issues.append("away scores conflict")
        if (
            alias_game.home_score is not None
            and canonical_game.home_score is not None
            and alias_game.home_score != canonical_game.home_score
        ):
            issues.append("home scores conflict")
        if (
            alias_game.season_id is not None
            and canonical_game.season_id is not None
            and alias_game.season_id != canonical_game.season_id
        ):
            issues.append("season ids conflict")
        plans.append(
            AliasMergePlan(
                alias_game_id=row.alias_game_id,
                canonical_game_id=row.canonical_game_id,
                game_date=alias_game.game_date,
                issues=tuple(issues),
            ),
        )
    return plans


def game_linked_tables() -> tuple[Any, ...]:
    """Return mapped tables with a direct game_id foreign key to game."""
    tables = []
    for table in Base.metadata.sorted_tables:
        if table.name == Game.__tablename__ or "game_id" not in table.c:
            continue
        if any(foreign_key.target_fullname == "game.game_id" for foreign_key in table.c.game_id.foreign_keys):
            tables.append(table)
    return tuple(tables)


def game_snapshot_tables() -> tuple[Any, ...]:
    """Return mapped tables with game_id columns, including preserved history."""
    return tuple(
        table for table in Base.metadata.sorted_tables if table.name != Game.__tablename__ and "game_id" in table.c
    )


def alias_merge_tables() -> tuple[Any, ...]:
    """Return game children to move, including legacy game tables without FKs."""
    linked = {table.name: table for table in game_linked_tables()}
    linked.update(
        {table.name: table for table in game_snapshot_tables() if table.name in MERGE_AUXILIARY_TABLES},
    )
    return tuple(linked[name] for name in sorted(linked))


def capture_game_snapshot(session: Session, game_ids: Sequence[str]) -> dict[str, Any]:
    """Capture parent, alias, and every mapped game-linked row for rollback evidence."""
    ids = sorted(set(game_ids))
    tables: dict[str, list[dict[str, Any]]] = {}
    if not ids:
        return {"game_ids": [], "tables": tables}

    for table in (Game.__table__, *game_snapshot_tables()):
        rows = session.execute(select(table).where(table.c.game_id.in_(ids))).mappings().all()
        tables[table.name] = [dict(row) for row in rows]

    alias_table = GameIdAlias.__table__
    alias_rows = (
        session.execute(
            select(alias_table).where(
                or_(alias_table.c.alias_game_id.in_(ids), alias_table.c.canonical_game_id.in_(ids)),
            ),
        )
        .mappings()
        .all()
    )
    tables[alias_table.name] = [dict(row) for row in alias_rows]
    return {"game_ids": ids, "tables": tables}


def write_snapshot(
    payload: dict[str, Any],
    *,
    year: int,
    backup_dir: Path = BACKUP_DIR,
    filename: str | None = None,
) -> Path:
    """Persist a never-overwritten JSON snapshot before database writes."""
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S%f")
    name = filename or f"repair_season_batch_{year}_{stamp}.json"
    path = backup_dir / name
    snapshot = {
        "kind": "repair_season_batch",
        "year": year,
        "created_at_kst": datetime.now(KST).isoformat(),
        **payload,
    }
    with path.open("x", encoding="utf-8") as handle:
        json.dump(snapshot, handle, ensure_ascii=False, indent=2, default=str)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    return path


def _unique_key_sets(table: Any) -> tuple[tuple[str, ...], ...]:
    """Collect primary and unique keys used to detect child-row collisions."""
    keys = []
    if table.primary_key.columns:
        keys.append(tuple(column.name for column in table.primary_key.columns))
    keys.extend(
        tuple(column.name for column in constraint.columns)
        for constraint in table.constraints
        if isinstance(constraint, UniqueConstraint)
    )
    keys.extend(tuple(column.name for column in index.columns) for index in table.indexes if index.unique)
    return tuple(dict.fromkeys(keys))


def _row_identity_clause(table: Any, row: dict[str, Any]):
    """Build a primary-key predicate for a captured mapped row."""
    primary_key = tuple(table.primary_key.columns)
    if not primary_key:
        message = f"cannot safely merge rows from {table.name}: table has no primary key"
        raise ValueError(message)
    return and_(*(column == row[column.name] for column in primary_key))


def _find_unique_collision(
    table: Any,
    source: dict[str, Any],
    canonical_rows: list[dict[str, Any]],
    canonical_game_id: str,
) -> dict[str, Any] | None:
    """Find a canonical row that would violate a unique key after reassignment."""
    matches: dict[tuple[Any, ...], dict[str, Any]] = {}
    primary_key = tuple(column.name for column in table.primary_key.columns)
    for key in _unique_key_sets(table):
        if any(source.get(name) is None for name in key):
            continue
        expected = tuple(canonical_game_id if name == "game_id" else source.get(name) for name in key)
        for candidate in canonical_rows:
            actual = tuple(candidate.get(name) for name in key)
            if actual == expected and candidate != source:
                identity = tuple(candidate.get(name) for name in primary_key)
                matches[identity] = candidate
    if len(matches) > 1:
        message = f"ambiguous unique collisions in {table.name}"
        raise ValueError(message)
    return next(iter(matches.values()), None)


def _merge_colliding_row(table: Any, source: dict[str, Any], target: dict[str, Any], session: Session) -> None:
    """Union a duplicate row only when overlapping non-null values agree."""
    merged: dict[str, Any] = {}
    for name, source_value in source.items():
        if name in IGNORED_MERGE_COLUMNS or source_value is None:
            continue
        target_value = target.get(name)
        if target_value is None:
            merged[name] = source_value
        elif target_value != source_value:
            message = f"conflicting unique row in {table.name} on column {name}"
            raise ValueError(message)
    if merged:
        session.execute(update(table).where(_row_identity_clause(table, target)).values(**merged))
    session.execute(delete(table).where(_row_identity_clause(table, source)))


def _merge_child_rows(session: Session, table: Any, alias_game_id: str, canonical_game_id: str) -> int:
    """Move alias children, merging only identical/non-conflicting unique rows."""
    alias_rows = [
        dict(row) for row in session.execute(select(table).where(table.c.game_id == alias_game_id)).mappings().all()
    ]
    moved = 0
    for source in alias_rows:
        canonical_rows = [
            dict(row)
            for row in session.execute(select(table).where(table.c.game_id == canonical_game_id)).mappings().all()
        ]
        collision = _find_unique_collision(table, source, canonical_rows, canonical_game_id)
        if collision is not None:
            _merge_colliding_row(table, source, collision, session)
        else:
            session.execute(
                update(table).where(_row_identity_clause(table, source)).values(game_id=canonical_game_id),
            )
        moved += 1
    return moved


def _load_alias_game_pair(session: Session, plan: AliasMergePlan) -> tuple[Game, Game]:
    """Load and validate both parent rows and their non-negotiable identity fields."""
    if plan.issues:
        message = f"cannot merge {plan.alias_game_id}: {'; '.join(plan.issues)}"
        raise ValueError(message)
    alias_game = session.execute(select(Game).where(Game.game_id == plan.alias_game_id)).scalar_one_or_none()
    canonical_game = session.execute(select(Game).where(Game.game_id == plan.canonical_game_id)).scalar_one_or_none()
    if alias_game is None or canonical_game is None:
        message = "both alias and canonical game rows must exist"
        raise ValueError(message)
    if alias_game.game_date != canonical_game.game_date:
        message = "alias and canonical dates differ"
        raise ValueError(message)
    for field_name in ("away_score", "home_score", "season_id"):
        alias_value = getattr(alias_game, field_name)
        canonical_value = getattr(canonical_game, field_name)
        if alias_value is not None and canonical_value is not None and alias_value != canonical_value:
            message = f"conflicting parent value: {field_name}"
            raise ValueError(message)
    return alias_game, canonical_game


def _merge_parent_values(alias_game: Game, canonical_game: Game) -> None:
    """Fill unset canonical parent fields without replacing identity evidence."""
    for column in Game.__table__.columns:
        name = column.name
        if name in PARENT_IDENTITY_COLUMNS:
            continue
        if getattr(canonical_game, name) is None and getattr(alias_game, name) is not None:
            setattr(canonical_game, name, getattr(alias_game, name))


def _verify_alias_merge(session: Session, plan: AliasMergePlan) -> None:
    """Require the duplicate parent and all its game-linked rows to be gone."""
    alias_parent = session.execute(select(Game.game_id).where(Game.game_id == plan.alias_game_id)).scalar_one_or_none()
    if alias_parent is not None:
        message = f"alias game row survived merge: {plan.alias_game_id}"
        raise ValueError(message)
    remaining = [
        table.name
        for table in alias_merge_tables()
        if session.execute(select(table.c.game_id).where(table.c.game_id == plan.alias_game_id).limit(1)).first()
    ]
    if remaining:
        message = f"game-linked rows remain on alias: {', '.join(remaining)}"
        raise ValueError(message)
    alias_link = session.get(GameIdAlias, plan.alias_game_id)
    if alias_link is None or alias_link.canonical_game_id != plan.canonical_game_id:
        message = f"alias mapping did not survive merge: {plan.alias_game_id}"
        raise ValueError(message)


def merge_alias_snapshot(session: Session, plan: AliasMergePlan) -> dict[str, int]:
    """Merge one alias game's parent and child snapshots into its canonical row."""
    alias_game, canonical_game = _load_alias_game_pair(session, plan)
    _merge_parent_values(alias_game, canonical_game)

    moved: dict[str, int] = {}
    for table in alias_merge_tables():
        moved[table.name] = _merge_child_rows(session, table, plan.alias_game_id, plan.canonical_game_id)

    session.flush()
    session.delete(alias_game)
    session.flush()
    _verify_alias_merge(session, plan)
    return moved


async def _default_repair_worker(candidate: RepairCandidate) -> RepairOutcome:
    """Run the existing single-game repair with an independently owned session."""
    from src.services.boxscore_repair_service import _crawl_and_repair_single

    return await _crawl_and_repair_single(candidate, dry_run=False, session=None)


async def repair_candidates_async(
    candidates: Sequence[RepairCandidate],
    *,
    max_concurrency: int = 4,
    repair_one: RepairWorker | None = None,
) -> ConcurrentRepairReport:
    """Run candidate repairs concurrently without sharing database sessions."""
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be at least 1")
    worker = repair_one or _default_repair_worker
    semaphore = asyncio.Semaphore(max_concurrency)

    async def bounded(candidate: RepairCandidate) -> RepairOutcome:
        async with semaphore:
            try:
                return await worker(candidate)
            except Exception as exc:
                logger.exception("Repair worker crashed for %s", candidate.game_id)
                return RepairOutcome(
                    game_id=candidate.game_id,
                    game_date=candidate.game_date,
                    status="worker_failed",
                    errors=[str(exc)],
                    persisted=False,
                )

    outcomes = list(await asyncio.gather(*(bounded(candidate) for candidate in candidates)))
    report = ConcurrentRepairReport(total_candidates=len(candidates), outcomes=outcomes)
    for outcome in outcomes:
        if outcome.status == "repaired":
            report.repaired += 1
        elif outcome.status in {"crawl_failed", "save_failed", "worker_failed"}:
            report.failed += 1
        else:
            report.discrepancies += 1
    return report


def _candidate_snapshot_ids(candidates: Sequence[RepairCandidate], aliases: Sequence[AliasMergePlan]) -> list[str]:
    """Return every game id whose current row or child snapshot may be changed."""
    ids = {candidate.game_id for candidate in candidates}
    for pair in aliases:
        ids.add(pair.alias_game_id)
        ids.add(pair.canonical_game_id)
    return sorted(ids)


def run_season_batch(
    year: int,
    *,
    apply: bool = False,
    max_concurrency: int = 4,
    session_factory: Callable[[], Session] = SessionLocal,
    backup_dir: Path = BACKUP_DIR,
    repair_one: RepairWorker | None = None,
) -> SeasonBatchReport:
    """Plan or run one season's alias merges, repairs, and post-validation."""
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be at least 1")
    if apply and os.getenv(ENV_GATE) != "1":
        message = f"refusing writes: set {ENV_GATE}=1 before applying a season batch"
        raise PermissionError(message)
    report = SeasonBatchReport(year=year, dry_run=not apply)
    with session_factory() as session:
        games, candidates = scan_season_candidates(session, year)
        aliases = find_alias_duplicates(session, year)
        report.games_scanned = len(games)
        report.candidates_found = len(candidates)
        report.aliases_detected = len(aliases)
        report.candidate_games = [
            {"game_id": candidate.game_id, "game_date": candidate.game_date, "reasons": candidate.reasons}
            for candidate in candidates
        ]
        report.alias_pairs = [
            {
                "alias_game_id": pair.alias_game_id,
                "canonical_game_id": pair.canonical_game_id,
                "game_date": pair.game_date.isoformat(),
                "issues": list(pair.issues),
            }
            for pair in aliases
        ]
        report.alias_errors = [
            f"{pair.alias_game_id} -> {pair.canonical_game_id}: {'; '.join(pair.issues)}"
            for pair in aliases
            if pair.issues
        ]

        if not apply or report.alias_errors:
            return report

        targets = _candidate_snapshot_ids(candidates, aliases)
        if targets:
            payload = capture_game_snapshot(session, targets)
            payload["repair_candidates"] = report.candidate_games
            payload["alias_pairs"] = report.alias_pairs
            path = write_snapshot(payload, year=year, backup_dir=backup_dir)
            report.backup_path = str(path)

        try:
            for pair in aliases:
                merge_alias_snapshot(session, pair)
                report.aliases_merged += 1
            session.commit()
        except (SQLAlchemyError, ValueError) as exc:
            session.rollback()
            report.alias_errors.append(str(exc))
            report.aliases_merged = 0
            return report

        _, candidates = scan_season_candidates(session, year)
        report.candidates_found = len(candidates)
        report.candidate_games = [
            {"game_id": candidate.game_id, "game_date": candidate.game_date, "reasons": candidate.reasons}
            for candidate in candidates
        ]

    repair_report = asyncio.run(
        repair_candidates_async(
            candidates,
            max_concurrency=max_concurrency,
            repair_one=repair_one,
        ),
    )
    report.repaired = repair_report.repaired
    report.failed = repair_report.failed
    report.discrepancies = repair_report.discrepancies
    report.outcomes = repair_report.outcomes

    with session_factory() as session:
        _, remaining = scan_season_candidates(session, year)
        unresolved_aliases = find_alias_duplicates(session, year)
    report.remaining_candidates = [
        {"game_id": candidate.game_id, "game_date": candidate.game_date, "reasons": candidate.reasons}
        for candidate in remaining
    ]
    if unresolved_aliases:
        report.alias_errors.extend(
            f"unmerged alias remains: {pair.alias_game_id} -> {pair.canonical_game_id}" for pair in unresolved_aliases
        )
    report.post_validation_passed = (
        not report.remaining_candidates and not report.alias_errors and report.failed == 0 and report.discrepancies == 0
    )
    return report


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI options, enforce the write guard, and render a JSON summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--year",
        "--season",
        dest="year",
        type=int,
        required=True,
        help="Calendar year to scan and repair",
    )
    parser.add_argument("--apply", action="store_true", help="Persist merges and repairs (requires env guard)")
    parser.add_argument(
        "--max-concurrency",
        "--concurrency",
        dest="max_concurrency",
        type=int,
        default=4,
        help="Maximum in-flight game crawls",
    )
    parser.add_argument("--backup-dir", type=Path, default=BACKUP_DIR, help="Permanent pre-write JSON snapshot root")
    parser.add_argument("--report", type=Path, help="Optional JSON report output path")
    args = parser.parse_args(argv)

    if args.max_concurrency < 1:
        parser.error("--max-concurrency must be at least 1")
    if args.apply and os.getenv(ENV_GATE) != "1":
        print(f"Refusing writes: set {ENV_GATE}=1 and pass --apply", file=sys.stderr)
        return 3

    report = run_season_batch(
        args.year,
        apply=args.apply,
        max_concurrency=args.max_concurrency,
        backup_dir=args.backup_dir,
    )
    rendered = json.dumps(report.to_dict(), ensure_ascii=False, indent=2)
    print(rendered)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(rendered + "\n", encoding="utf-8")
    return 1 if report.alias_errors or (args.apply and report.post_validation_passed is not True) else 0


if __name__ == "__main__":
    sys.exit(main())
