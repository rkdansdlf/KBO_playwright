"""RepairLedger adapter for ``historical_boxscore_import`` (§15-5).

Matches the exact ``save_game_detail`` payload schema in
``src/repositories/game_save.py`` (``teams.{away,home}.score``,
``hitters.{away,home}``, ``pitchers.{away,home}``) and ORM models in
``src/models/game.py`` (``Game``, ``GameBattingStat``, ``GamePitchingStat``).

Wraps validated historical boxscore payloads in the crash-safe
``src/services/repair_ledger.py`` contract:
- Default dry-run + explicit double guard (``--save`` + ``KBO_ALLOW_HISTORICAL_BOXSCORE_IMPORT=1``)
- Deterministic ``RepairManifest`` built from validated ``(game_id, payload)`` pairs
- Pre-image JSON backup of affected games before any write
- Independent second-connection ``verify`` callback
- ``reconcile`` support for interrupted ``APPLYING`` / ``COMMITTED_UNVERIFIED`` runs
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from src.services.repair_ledger import RepairManifest

GUARD_ENV_HISTORICAL_IMPORT = "KBO_ALLOW_HISTORICAL_BOXSCORE_IMPORT"
DEFAULT_TARGET_NAME = "game_detail"


@dataclass(frozen=True)
class PlannedBoxscoreItem:
    """One validated historical boxscore ready for RepairLedger execution."""

    game_id: str
    payload: Mapping[str, Any]
    source_sha256: str = ""


def _side_count(group: object, side: str) -> int:
    if not isinstance(group, Mapping):
        return 0
    rows = group.get(side)
    return len(rows) if isinstance(rows, list) else 0


def _team_score(teams: object, side: str) -> object | None:
    if not isinstance(teams, Mapping):
        return None
    side_obj = teams.get(side)
    if not isinstance(side_obj, Mapping):
        return None
    return side_obj.get("score")


def summarize_payload_state(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Extract a stable, comparable state fingerprint from a ``save_game_detail`` payload.

    Reads the canonical keys consumed by ``src/repositories/game_save.py``:
    ``teams.{away,home}.score``, ``hitters.{away,home}``, and ``pitchers.{away,home}``.
    """
    teams = payload.get("teams")
    hitters = payload.get("hitters")
    pitchers = payload.get("pitchers")
    return {
        "exists": True,
        "batting_rows": _side_count(hitters, "away") + _side_count(hitters, "home"),
        "pitching_rows": _side_count(pitchers, "away") + _side_count(pitchers, "home"),
        "home_score": _team_score(teams, "home"),
        "away_score": _team_score(teams, "away"),
    }


def make_repair_id(
    manifest_name: str,
    items: Sequence[PlannedBoxscoreItem],
) -> str:
    """Build a deterministic repair_id so re-running the same batch is idempotent."""
    canonical = [
        {
            "game_id": item.game_id,
            "source_sha256": item.source_sha256,
            "after": summarize_payload_state(item.payload),
        }
        for item in sorted(items, key=lambda x: x.game_id)
    ]
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[
        :12
    ]
    stem = Path(manifest_name).stem or "manifest"
    return f"historical_boxscore_import:{stem}:{digest}"


def build_repair_manifest(  # noqa: PLR0913 - six keyword-only params
    *,
    manifest_name: str,
    items: Sequence[PlannedBoxscoreItem],
    before_state: Mapping[str, object],
    seasons: Sequence[int] | None = None,
    followups: Sequence[str] = (),
    repair_id: str | None = None,
) -> RepairManifest:
    """Construct a ``RepairManifest`` for a validated historical boxscore batch."""
    from src.services.repair_ledger import RepairChange, RepairManifest

    sorted_items = sorted(items, key=lambda x: x.game_id)
    changes = tuple(
        RepairChange(
            key=item.game_id,
            before=before_state.get(item.game_id),
            after=summarize_payload_state(item.payload),
        )
        for item in sorted_items
    )
    season_part = ",".join(str(s) for s in sorted(set(seasons))) if seasons else "all"
    scope = f"manifest={manifest_name};seasons={season_part};games={len(sorted_items)}"
    return RepairManifest(
        repair_id=repair_id or make_repair_id(manifest_name, sorted_items),
        target=DEFAULT_TARGET_NAME,
        scope=scope,
        changes=changes,
        followups=tuple(followups),
    )


def default_probe_games(
    session_factory: Callable[[], Any],
    game_ids: Sequence[str],
) -> dict[str, dict[str, Any]]:
    """Read current DB fingerprint for each ``game_id`` via a fresh ORM session.

    Uses ``Game``, ``GameBattingStat``, and ``GamePitchingStat`` from ``src.models.game``
    so the probe works identically across PostgreSQL and SQLite test databases.
    """
    from src.models.game import Game, GameBattingStat, GamePitchingStat

    ids = list(dict.fromkeys(game_ids))
    if not ids:
        return {}

    session = session_factory()
    try:
        result: dict[str, dict[str, Any]] = {}
        for gid in ids:
            row = session.query(Game.home_score, Game.away_score).filter(Game.game_id == gid).one_or_none()
            if row is None:
                result[gid] = {
                    "exists": False,
                    "batting_rows": 0,
                    "pitching_rows": 0,
                    "home_score": None,
                    "away_score": None,
                }
                continue
            bat_cnt = session.query(GameBattingStat).filter(GameBattingStat.game_id == gid).count()
            pit_cnt = session.query(GamePitchingStat).filter(GamePitchingStat.game_id == gid).count()
            result[gid] = {
                "exists": True,
                "batting_rows": int(bat_cnt),
                "pitching_rows": int(pit_cnt),
                "home_score": row.home_score,
                "away_score": row.away_score,
            }
        return result
    finally:
        session.close()


def write_preimage_backup(
    backup_dir: Path,
    repair_id: str,
    before_state: Mapping[str, object],
) -> Path:
    """Persist pre-image snapshot JSON for RepairLedger SHA-256 verification."""
    backup_dir.mkdir(parents=True, exist_ok=True)
    safe_id = repair_id.replace(":", "_").replace("/", "_")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_path = backup_dir / f"{safe_id}_{stamp}_preimage.json"
    payload = {
        "repair_id": repair_id,
        "captured_at_utc": datetime.now(UTC).isoformat(),
        "games": dict(before_state),
    }
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return out_path


def execute_historical_boxscore_repair(  # noqa: PLR0913 - many optional params, all keyword-only
    *,
    ledger: Any,  # noqa: ANN401 - ledger is duck-typed; tests pass a FakeLedger stand-in
    manifest_name: str,
    items: Sequence[PlannedBoxscoreItem],
    probe_fn: Callable[[Sequence[str]], Mapping[str, object]],
    save_fn: Callable[..., bool],
    backup_dir: Path,
    apply_requested: bool,
    seasons: Sequence[int] | None = None,
    followups: Sequence[str] = (),
    followup_fn: Callable[[str], str | None] | None = None,
    guard_env: str = GUARD_ENV_HISTORICAL_IMPORT,
    environ: Mapping[str, str] | None = None,
    repair_id: str | None = None,
) -> dict[str, Any]:
    """Run validated historical boxscore saves through ``RepairLedger.execute()``."""
    sorted_items = sorted(items, key=lambda x: x.game_id)
    game_ids = [item.game_id for item in sorted_items]
    before_snapshot = dict(probe_fn(game_ids))

    manifest = build_repair_manifest(
        manifest_name=manifest_name,
        items=sorted_items,
        before_state=before_snapshot,
        seasons=seasons,
        followups=followups,
        repair_id=repair_id,
    )
    expected_after = {change.key: change.after for change in manifest.changes}

    def _probe() -> Mapping[str, object]:
        return probe_fn(game_ids)

    def _backup() -> Path:
        current = probe_fn(game_ids)
        return write_preimage_backup(backup_dir, manifest.repair_id, current)

    def _apply() -> int:
        saved = 0
        for item in sorted_items:
            ok = save_fn(item.payload)
            if not ok:
                msg = f"save_game_detail returned False for game_id={item.game_id}"
                raise RuntimeError(msg)
            saved += 1
        return saved

    def _verify() -> bool:
        observed = probe_fn(game_ids)
        return all(observed.get(gid) == target for gid, target in expected_after.items())

    return ledger.execute(
        manifest,
        probe=_probe,
        backup=_backup,
        apply=_apply,
        verify=_verify,
        followup=followup_fn,
        apply_requested=apply_requested,
        guard_env=guard_env,
        environ=environ,
    )


def reconcile_historical_boxscore_repair(  # noqa: PLR0913 - six keyword-only args
    *,
    ledger: Any,  # noqa: ANN401 - ledger is duck-typed; tests pass a FakeLedger stand-in
    repair_id: str,
    game_ids: Sequence[str],
    expected_after: Mapping[str, object],
    probe_fn: Callable[[Sequence[str]], Mapping[str, object]],
    followup_fn: Callable[[str], str | None] | None = None,
) -> dict[str, Any]:
    """Reconcile an interrupted historical boxscore repair via ``RepairLedger.reconcile()``."""
    ids = list(dict.fromkeys(game_ids))

    def _probe() -> Mapping[str, object]:
        return probe_fn(ids)

    def _verify() -> bool:
        observed = probe_fn(ids)
        return all(observed.get(gid) == target for gid, target in expected_after.items())

    return ledger.reconcile(
        repair_id,
        probe=_probe,
        verify=_verify,
        followup=followup_fn,
    )
