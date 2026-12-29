"""CLI module for validating and importing historical boxscore manifests (2001-2009)."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from src.constants import GAME_ID_YEAR_END, GAME_ID_YEAR_LEN
from src.crawlers.legacy_game_detail_crawler import LegacyGameDetailCrawler
from src.db.engine import SessionLocal
from src.repositories.game_repository import save_game_detail
from src.services.historical_boxscore_repair import (
    GUARD_ENV_HISTORICAL_IMPORT,
    PlannedBoxscoreItem,
    default_probe_games,
    execute_historical_boxscore_repair,
)
from src.services.player_id_resolver import PlayerIdResolver
from src.services.repair_ledger import RepairLedger
from src.validators.boxscore_payload import validate_boxscore_payload

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


@dataclass
class ImportContext:
    """Import context for processing historical manifest entries."""

    manifest_dir: Path
    crawler: LegacyGameDetailCrawler
    session: Session | None
    dry_run: bool
    strict: bool


#: Entry fields that can name an entry's payload file, strongest first.
#: ``locator`` is the historical archive's own field, ``payload_path`` is the
#: R2-style manifest's, and the rest are legacy aliases.
SOURCE_FIELDS: tuple[str, ...] = ("locator", "payload_path", "file", "path", "site_game_id")

#: Payload types the HTML extractor can read. Anything else is reported as
#: unsupported instead of being handed to the HTML parser.
HTML_PAYLOAD_TYPES = frozenset({"", "kbo_html", "html"})

#: Flat lists in the JSON archive and the per-side payload list each maps onto.
JSON_SIDE_TABLES: tuple[tuple[str, str], ...] = (("hitters", "batting"), ("pitchers", "pitching"))


@dataclass(frozen=True)
class ManifestDiagnostic:
    """One reason an entry (or the manifest itself) was not accepted."""

    index: int
    game_id: str | None
    level: str
    code: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        """Return the diagnostic as a JSON-serializable mapping."""
        return {
            "index": self.index,
            "game_id": self.game_id,
            "level": self.level,
            "code": self.code,
            "message": self.message,
        }


@dataclass
class ManifestLoadResult:
    """Manifest entries that survived normalization, plus what did not."""

    entries: list[dict[str, Any]]
    raw_entry_count: int
    skipped_non_ok: int
    rejected_entry_count: int
    diagnostics: list[ManifestDiagnostic]

    @property
    def error_count(self) -> int:
        """Number of error-level diagnostics."""
        return sum(1 for diagnostic in self.diagnostics if diagnostic.level == "error")

    @property
    def warning_count(self) -> int:
        """Number of warning-level diagnostics."""
        return sum(1 for diagnostic in self.diagnostics if diagnostic.level == "warning")


def _read_raw_manifest_entries(manifest_path: Path, diagnostics: list[ManifestDiagnostic]) -> list[dict[str, Any]]:
    """Read the manifest file into a list of raw entry dicts, recording shape problems."""
    try:
        if manifest_path.suffix.lower() == ".json":
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(data, list):
                raw: Any = data
            elif isinstance(data, dict) and "entries" in data:
                raw = data["entries"]
            else:
                diagnostics.append(
                    ManifestDiagnostic(
                        index=-1,
                        game_id=None,
                        level="error",
                        code="invalid_manifest_shape",
                        message="JSON manifest is neither a list nor an object with an 'entries' key",
                    )
                )
                return []
        else:
            with manifest_path.open(encoding="utf-8") as f:
                raw = [dict(row) for row in csv.DictReader(f)]
    except (OSError, json.JSONDecodeError, csv.Error) as exc:
        diagnostics.append(
            ManifestDiagnostic(
                index=-1,
                game_id=None,
                level="error",
                code="unreadable_manifest",
                message=f"{type(exc).__name__}: {exc}",
            )
        )
        return []

    if not isinstance(raw, list):
        diagnostics.append(
            ManifestDiagnostic(
                index=-1,
                game_id=None,
                level="error",
                code="invalid_manifest_shape",
                message=f"manifest entries must be a list, got {type(raw).__name__}",
            )
        )
        return []

    entries: list[dict[str, Any]] = []
    for index, entry in enumerate(raw):
        if isinstance(entry, dict):
            entries.append(entry)
        else:
            diagnostics.append(
                ManifestDiagnostic(
                    index=index,
                    game_id=None,
                    level="error",
                    code="invalid_entry",
                    message=f"entry must be an object, got {type(entry).__name__}",
                )
            )
    return entries


def _normalize_entry(index: int, entry: dict[str, Any], diagnostics: list[ManifestDiagnostic]) -> dict[str, Any] | None:
    """Normalize one raw manifest entry, or return None with a recorded reason."""
    game_id = str(entry.get("game_id") or "").strip()

    source_field = next((field for field in SOURCE_FIELDS if str(entry.get(field) or "").strip()), None)
    locator_value = str(entry.get("locator") or "").strip()
    payload_path_value = str(entry.get("payload_path") or "").strip()
    if locator_value and payload_path_value and Path(locator_value) != Path(payload_path_value):
        diagnostics.append(
            ManifestDiagnostic(
                index=index,
                game_id=game_id or None,
                level="warning",
                code="locator_payload_path_conflict",
                message=f"both locator={locator_value!r} and payload_path={payload_path_value!r}; using locator",
            )
        )

    if not game_id:
        diagnostics.append(
            ManifestDiagnostic(
                index=index,
                game_id=None,
                level="error",
                code="missing_game_id",
                message="entry has no game_id",
            )
        )
        return None
    if source_field is None:
        diagnostics.append(
            ManifestDiagnostic(
                index=index,
                game_id=game_id,
                level="error",
                code="missing_source_field",
                message=f"entry has none of {', '.join(SOURCE_FIELDS)}",
            )
        )
        return None

    locator = str(entry[source_field]).strip()
    payload_type = str(entry.get("payload_type") or "").strip().lower()
    if not Path(locator).suffix:
        locator = f"{locator}.json" if payload_type == "json_boxscore" else f"{locator}.html"
    if not payload_type:
        payload_type = "json_boxscore" if Path(locator).suffix.lower() == ".json" else "kbo_html"

    season_str = str(entry.get("season") or "").strip()
    year_prefix = game_id[:GAME_ID_YEAR_END]
    season = (
        int(season_str)
        if season_str.isdigit()
        else (int(year_prefix) if len(year_prefix) == GAME_ID_YEAR_LEN and year_prefix.isdigit() else None)
    )

    return {
        "game_id": game_id,
        "locator": locator,
        "season": season,
        "captured_at": entry.get("captured_at"),
        "sha256": entry.get("sha256"),
        "format": entry.get("format") or payload_type,
        "payload_type": payload_type,
        "source_field": source_field,
    }


def load_boxscore_manifest(manifest_path: Path) -> ManifestLoadResult:
    """Load a CSV or JSON boxscore manifest and report everything it dropped."""
    diagnostics: list[ManifestDiagnostic] = []
    raw_entries = _read_raw_manifest_entries(manifest_path, diagnostics)

    entries: list[dict[str, Any]] = []
    skipped_non_ok = 0
    rejected = 0
    for index, entry in enumerate(raw_entries):
        status = str(entry.get("status") or "").strip()
        if status and status != "ok":
            skipped_non_ok += 1
            continue
        normalized = _normalize_entry(index, entry, diagnostics)
        if normalized is None:
            rejected += 1
        else:
            entries.append(normalized)

    if not raw_entries and not diagnostics:
        diagnostics.append(
            ManifestDiagnostic(
                index=-1,
                game_id=None,
                level="warning",
                code="empty_manifest",
                message="manifest contains no entries",
            )
        )

    return ManifestLoadResult(
        entries=entries,
        raw_entry_count=len(raw_entries),
        skipped_non_ok=skipped_non_ok,
        rejected_entry_count=rejected,
        diagnostics=diagnostics,
    )


def read_boxscore_manifest_entries(manifest_path: Path) -> list[dict[str, Any]]:
    """Read boxscore manifest entries from a CSV or JSON manifest file.

    Thin compatibility wrapper around :func:`load_boxscore_manifest` that logs
    every rejection instead of dropping entries silently.
    """
    result = load_boxscore_manifest(manifest_path)
    for diagnostic in result.diagnostics:
        log = logger.error if diagnostic.level == "error" else logger.warning
        log(
            "manifest %s entry %s (%s): %s - %s",
            manifest_path,
            diagnostic.index,
            diagnostic.game_id or "-",
            diagnostic.code,
            diagnostic.message,
        )
    return result.entries


def normalize_json_boxscore_payload(data: dict[str, Any], *, game_id: str, game_date: str) -> dict[str, Any]:
    """Convert an archived JSON boxscore into the canonical game-detail payload shape.

    The JSON archive keeps batters and pitchers in flat lists tagged with a team
    code, while the HTML parser produces per-side lists under ``teams``. A row
    whose team is neither side is refused instead of guessed into a dugout.
    """
    if not isinstance(data, dict):
        msg = f"payload must be an object, got {type(data).__name__}"
        raise TypeError(msg)
    home = str(data.get("home_team") or "").strip()
    away = str(data.get("away_team") or "").strip()
    if not home or not away:
        msg = "payload is missing home_team/away_team"
        raise ValueError(msg)
    if home == away:
        msg = f"home_team and away_team are both {home!r}"
        raise ValueError(msg)
    side_by_team = {home: "home", away: "away"}

    payload: dict[str, Any] = {
        "game_id": game_id,
        "game_date": game_date,
        "metadata": {key: data[key] for key in ("stadium", "note") if data.get(key)},
        "teams": {
            "away": {"code": away, "score": data.get("away_score")},
            "home": {"code": home, "score": data.get("home_score")},
        },
        "home_team_code": home,
        "away_team_code": away,
        "hitters": {"away": [], "home": []},
        "pitchers": {"away": [], "home": []},
    }
    if data.get("game_status"):
        payload["game_status"] = data["game_status"]

    for target, source in JSON_SIDE_TABLES:
        rows = data.get(source) or []
        if not isinstance(rows, list):
            msg = f"{source} must be a list, got {type(rows).__name__}"
            raise TypeError(msg)
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                msg = f"{source}[{index}] must be an object"
                raise TypeError(msg)
            team = str(row.get("team_code") or "").strip()
            side = side_by_team.get(team)
            if side is None:
                msg = f"{source}[{index}] has unknown team_code {team!r} (home={home}, away={away})"
                raise ValueError(msg)
            payload[target][side].append(dict(row))
    return payload


def _process_single_entry(entry: dict[str, Any], ctx: ImportContext) -> dict[str, Any]:
    game_id = entry["game_id"]
    season = entry["season"]
    locator = entry["locator"]

    file_path = Path(locator)
    if not file_path.is_absolute():
        file_path = ctx.manifest_dir / file_path

    if not file_path.is_file():
        return {
            "game_id": game_id,
            "season": season,
            "status": "error",
            "reason": f"file_not_found: {file_path}",
        }

    payload_type = str(entry.get("payload_type") or "").strip().lower()
    is_json = payload_type == "json_boxscore" or file_path.suffix.lower() == ".json"
    if not is_json and payload_type not in HTML_PAYLOAD_TYPES:
        return {
            "game_id": game_id,
            "season": season,
            "status": "error",
            "reason": (
                f"unsupported_payload_type: {payload_type or file_path.suffix.lstrip('.') or 'unknown'} "
                "(only HTML and JSON boxscores are parsed)"
            ),
        }

    raw_bytes = file_path.read_bytes()
    if entry.get("sha256"):
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha.lower() != str(entry["sha256"]).lower():
            return {
                "game_id": game_id,
                "season": season,
                "status": "error",
                "reason": f"sha256_mismatch (expected {entry['sha256']}, got {actual_sha})",
            }

    game_date = game_id[:8]
    if is_json:
        try:
            raw_payload = json.loads(raw_bytes.decode("utf-8"))
            payload = normalize_json_boxscore_payload(raw_payload, game_id=game_id, game_date=game_date)
        except (UnicodeDecodeError, TypeError, ValueError) as exc:
            return {
                "game_id": game_id,
                "season": season,
                "status": "error",
                "reason": f"invalid_json_payload: {exc}",
            }
    else:
        html = raw_bytes.decode("utf-8", errors="replace")
        payload = ctx.crawler.extract_from_html(html, game_id=game_id, game_date=game_date, db_session=ctx.session)

    is_valid, err_reason = validate_boxscore_payload(payload, strict=ctx.strict)

    if not is_valid:
        status = "empty" if "incomplete" in (err_reason or "") else "error"
        return {
            "game_id": game_id,
            "season": season,
            "status": status,
            "reason": err_reason,
        }

    planned_item = PlannedBoxscoreItem(
        game_id=game_id,
        payload=payload,
        source_sha256=str(entry.get("sha256") or ""),
    )
    return {
        "game_id": game_id,
        "season": season,
        "status": "valid",
        "_planned_item": planned_item,
        "away_hitters": len(payload.get("hitters", {}).get("away", [])),
        "home_hitters": len(payload.get("hitters", {}).get("home", [])),
        "away_pitchers": len(payload.get("pitchers", {}).get("away", [])),
        "home_pitchers": len(payload.get("pitchers", {}).get("home", [])),
    }


def process_historical_manifest(  # noqa: C901, PLR0912 - repair ledger branch adds necessary complexity
    manifest_path: Path,
    *,
    dry_run: bool = True,
    strict: bool = True,
    seasons: set[int] | None = None,
    game_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Validate and optionally import historical boxscores from an archive manifest."""
    load_result = load_boxscore_manifest(manifest_path)
    entries = load_result.entries
    session = SessionLocal() if not dry_run else None
    resolver = PlayerIdResolver(session) if session else None
    crawler = LegacyGameDetailCrawler(resolver=resolver)

    ctx = ImportContext(
        manifest_dir=manifest_path.parent,
        crawler=crawler,
        session=session,
        dry_run=dry_run,
        strict=strict,
    )

    results: list[dict[str, Any]] = []
    counts = {"valid": 0, "empty": 0, "errors": 0, "saved": 0}
    planned_items: list[PlannedBoxscoreItem] = []

    try:
        for entry in entries:
            game_id = entry["game_id"]
            season = entry["season"]

            if seasons and season not in seasons:
                continue
            if game_ids and game_id not in game_ids:
                continue

            try:
                res = _process_single_entry(entry, ctx)
                planned_item = res.pop("_planned_item", None)
                if planned_item is not None:
                    planned_items.append(planned_item)
                results.append(res)
                st = res.get("status")
                if st in ("valid", "saved"):
                    counts["valid"] += 1
                    if st == "saved":
                        counts["saved"] += 1
                elif st == "empty":
                    counts["empty"] += 1
                else:
                    counts["errors"] += 1
            except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
                results.append({"game_id": game_id, "season": season, "status": "error", "reason": f"exception: {exc}"})
                counts["errors"] += 1
    finally:
        if session:
            session.close()

    repair_outcome_dict: dict[str, Any] | None = None
    if not dry_run and planned_items and (not strict or counts["errors"] == 0):
        ledger = RepairLedger()
        outcome = execute_historical_boxscore_repair(
            ledger=ledger,
            manifest_name=manifest_path.name,
            items=planned_items,
            probe_fn=partial(default_probe_games, SessionLocal),
            save_fn=partial(save_game_detail),
            backup_dir=ledger.root / "backups",
            apply_requested=True,
            seasons=sorted(seasons) if seasons else None,
            guard_env=GUARD_ENV_HISTORICAL_IMPORT,
        )
        repair_outcome_dict = outcome if isinstance(outcome, dict) else getattr(outcome, "to_dict", dict)()
        applied = getattr(outcome, "applied", 0)
        if applied:
            counts["saved"] = int(applied)

    summary = {
        "manifest": str(manifest_path),
        "dry_run": dry_run,
        "raw_entries": load_result.raw_entry_count,
        "total_entries": len(entries),
        "skipped_non_ok": load_result.skipped_non_ok,
        "rejected_entries": load_result.rejected_entry_count,
        "load_errors": load_result.error_count,
        "load_warnings": load_result.warning_count,
        "processed_entries": len(results),
        "valid": counts["valid"],
        "empty": counts["empty"],
        "errors": counts["errors"],
        "saved": counts["saved"],
    }

    return {
        "summary": summary,
        "repair_outcome": repair_outcome_dict,
        "load_diagnostics": [diagnostic.to_dict() for diagnostic in load_result.diagnostics],
        "games": results,
    }


def main(argv: Sequence[str] | None = None) -> int:
    """Run historical boxscore manifest import CLI."""
    parser = argparse.ArgumentParser(description="Historical Boxscore Manifest Import CLI")
    parser.add_argument("--manifest", type=Path, required=True, help="Manifest file path (.csv or .json)")
    parser.add_argument("--dry-run", action="store_true", help="Validate without writing to database")
    parser.add_argument("--save", action="store_true", help="Write validated game boxscores to database")
    parser.add_argument(
        "--strict",
        action="store_true",
        default=True,
        help="Enforce complete hitter and pitcher rosters",
    )
    parser.add_argument("--season", action="append", type=int, dest="seasons", help="Filter by season year (e.g. 2001)")
    parser.add_argument("--game-ids", help="Comma-separated game IDs filter")
    parser.add_argument("--report-out", type=Path, help="Write JSON summary report to file")
    parser.add_argument("--reconcile", action="store_true", help="Reconcile an interrupted historical boxscore repair")

    args = parser.parse_args(argv)

    if not args.dry_run and not args.save:
        parser.error("Must specify either --dry-run or --save")

    dry_run = args.dry_run or not args.save
    seasons_set = set(args.seasons) if args.seasons else None
    game_ids_set = {gid.strip() for gid in args.game_ids.split(",")} if args.game_ids else None

    report = process_historical_manifest(
        args.manifest,
        dry_run=dry_run,
        strict=args.strict,
        seasons=seasons_set,
        game_ids=game_ids_set,
    )

    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    if args.report_out:
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text(rendered + "\n", encoding="utf-8")
        logger.info("Boxscore import report written to %s", args.report_out)
    else:
        print(rendered)  # noqa: T201

    if report["summary"]["errors"] > 0 and args.strict:
        return 1
    if report["summary"]["load_errors"] > 0 and args.strict:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
