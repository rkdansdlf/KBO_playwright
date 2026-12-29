"""Unit tests for src/services/historical_boxscore_repair.py."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

try:
    from src.services import historical_boxscore_repair as hbr
except ModuleNotFoundError:
    import historical_boxscore_repair as hbr  # type: ignore[no-redef]


@dataclass(frozen=True)
class FakeRepairChange:
    key: str
    before: object
    after: object


@dataclass(frozen=True)
class FakeRepairManifest:
    repair_id: str
    target: str
    scope: str
    changes: tuple[FakeRepairChange, ...]
    followups: tuple[str, ...] = ()


class FakeLedger:
    """Minimal stand-in mirroring RepairLedger.execute / reconcile contracts."""

    def __init__(self) -> None:
        self.last_manifest: Any = None
        self.last_guard_env: str | None = None
        self.backup_path: Path | None = None
        self.applied_count: int | None = None
        self.verified: bool | None = None
        self.reconciled_id: str | None = None

    def execute(
        self,
        manifest: Any,
        *,
        probe: Callable[[], Mapping[str, object]],
        backup: Callable[[], Path],
        apply: Callable[[], int],
        verify: Callable[[], bool] | None = None,
        followup: Callable[[str], str | None] | None = None,
        apply_requested: bool = False,
        guard_env: str | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        self.last_manifest = manifest
        self.last_guard_env = guard_env
        probe()
        if not apply_requested:
            return {"state": "PLANNED", "applied": 0}
        if guard_env and (environ or {}).get(guard_env) != "1":
            return {"state": "PLANNED", "blocked_by_guard": guard_env}
        self.backup_path = backup()
        self.applied_count = apply()
        self.verified = verify() if verify else None
        return {
            "state": "COMPLETED" if self.verified else "COMMITTED_UNVERIFIED",
            "applied": self.applied_count,
            "verified": self.verified,
        }

    def reconcile(
        self,
        repair_id: str,
        *,
        probe: Callable[[], Mapping[str, object]],
        verify: Callable[[], bool] | None = None,
        followup: Callable[[str], str | None] | None = None,
    ) -> dict[str, Any]:
        self.reconciled_id = repair_id
        probe()
        ok = verify() if verify else False
        return {"state": "COMPLETED" if ok else "UNKNOWN", "verified": ok}


def _patch_repair_ledger_types(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    mod = types.ModuleType("src.services.repair_ledger")
    mod.RepairChange = FakeRepairChange  # type: ignore[attr-defined]
    mod.RepairManifest = FakeRepairManifest  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "src.services.repair_ledger", mod)


class TestHistoricalBoxscoreRepair:
    def _sample_items(self) -> list[hbr.PlannedBoxscoreItem]:
        return [
            hbr.PlannedBoxscoreItem(
                game_id="20010405OBLG0",
                source_sha256="aaa111",
                payload={
                    "game_id": "20010405OBLG0",
                    "teams": {
                        "away": {"code": "OB", "score": 3},
                        "home": {"code": "LG", "score": 5},
                    },
                    "hitters": {
                        "away": [{"player_name": "A"}],
                        "home": [{"player_name": "B"}, {"player_name": "C"}],
                    },
                    "pitchers": {
                        "away": [{"player_name": "P1"}],
                        "home": [{"player_name": "P2"}],
                    },
                },
            ),
            hbr.PlannedBoxscoreItem(
                game_id="20010406OBLG0",
                source_sha256="bbb222",
                payload={
                    "game_id": "20010406OBLG0",
                    "teams": {
                        "away": {"code": "OB", "score": 4},
                        "home": {"code": "LG", "score": 2},
                    },
                    "hitters": {
                        "away": [{"player_name": "D"}],
                        "home": [{"player_name": "E"}],
                    },
                    "pitchers": {
                        "away": [{"player_name": "P3"}],
                        "home": [{"player_name": "P4"}, {"player_name": "P5"}],
                    },
                },
            ),
        ]

    def test_summarize_payload_state_reads_game_save_keys(self) -> None:
        state = hbr.summarize_payload_state(self._sample_items()[0].payload)
        assert state == {
            "exists": True,
            "batting_rows": 3,
            "pitching_rows": 2,
            "home_score": 5,
            "away_score": 3,
        }

    def test_make_repair_id_is_deterministic_regardless_of_input_order(self) -> None:
        items = self._sample_items()
        id1 = hbr.make_repair_id("2001_manifest.csv", items)
        id2 = hbr.make_repair_id("2001_manifest.csv", list(reversed(items)))
        assert id1 == id2
        assert id1.startswith("historical_boxscore_import:2001_manifest:")

    def test_dry_run_never_writes_backup_or_calls_save(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        _patch_repair_ledger_types(monkeypatch)
        ledger = FakeLedger()
        saved_ids: list[str] = []

        outcome = hbr.execute_historical_boxscore_repair(
            ledger=ledger,
            manifest_name="2001_manifest.csv",
            items=self._sample_items(),
            probe_fn=lambda ids: {gid: {"exists": False} for gid in ids},
            save_fn=lambda p: saved_ids.append(str(p["game_id"])) or True,  # type: ignore[func-returns-value]
            backup_dir=tmp_path / "backups",
            apply_requested=False,
        )

        assert outcome["state"] == "PLANNED"
        assert saved_ids == []
        assert ledger.backup_path is None
        assert ledger.last_guard_env == hbr.GUARD_ENV_HISTORICAL_IMPORT

    def test_apply_requires_guard_env_and_verifies_after_save(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _patch_repair_ledger_types(monkeypatch)
        ledger = FakeLedger()
        db_state: dict[str, dict[str, Any]] = {
            "20010405OBLG0": {
                "exists": False,
                "batting_rows": 0,
                "pitching_rows": 0,
                "home_score": None,
                "away_score": None,
            },
            "20010406OBLG0": {
                "exists": False,
                "batting_rows": 0,
                "pitching_rows": 0,
                "home_score": None,
                "away_score": None,
            },
        }

        def fake_probe(ids: Sequence[str]) -> Mapping[str, object]:
            return {gid: dict(db_state[gid]) for gid in ids}

        def fake_save(payload: Mapping[str, Any]) -> bool:
            db_state[str(payload["game_id"])] = hbr.summarize_payload_state(payload)
            return True

        blocked = hbr.execute_historical_boxscore_repair(
            ledger=ledger,
            manifest_name="2001_manifest.csv",
            items=self._sample_items(),
            probe_fn=fake_probe,
            save_fn=fake_save,
            backup_dir=tmp_path / "backups",
            apply_requested=True,
            environ={},
        )
        assert blocked["blocked_by_guard"] == hbr.GUARD_ENV_HISTORICAL_IMPORT

        outcome = hbr.execute_historical_boxscore_repair(
            ledger=ledger,
            manifest_name="2001_manifest.csv",
            items=self._sample_items(),
            probe_fn=fake_probe,
            save_fn=fake_save,
            backup_dir=tmp_path / "backups",
            apply_requested=True,
            seasons=[2001],
            followups=["recalc_season_stats"],
            environ={hbr.GUARD_ENV_HISTORICAL_IMPORT: "1"},
        )

        assert outcome["state"] == "COMPLETED"
        assert outcome["applied"] == 2
        assert outcome["verified"] is True
        assert ledger.backup_path is not None and ledger.backup_path.exists()
        backup_doc = json.loads(ledger.backup_path.read_text(encoding="utf-8"))
        assert backup_doc["games"]["20010405OBLG0"]["exists"] is False

    def test_apply_raises_when_save_game_detail_returns_false(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _patch_repair_ledger_types(monkeypatch)
        ledger = FakeLedger()

        with pytest.raises(RuntimeError, match="save_game_detail returned False"):
            hbr.execute_historical_boxscore_repair(
                ledger=ledger,
                manifest_name="2001_manifest.csv",
                items=self._sample_items(),
                probe_fn=lambda ids: {gid: {"exists": False} for gid in ids},
                save_fn=lambda _p: False,
                backup_dir=tmp_path / "backups",
                apply_requested=True,
                environ={hbr.GUARD_ENV_HISTORICAL_IMPORT: "1"},
            )

    def test_reconcile_verifies_target_state(self) -> None:
        ledger = FakeLedger()
        expected = {
            "20010405OBLG0": {
                "exists": True,
                "batting_rows": 3,
                "pitching_rows": 2,
                "home_score": 5,
                "away_score": 3,
            }
        }
        outcome = hbr.reconcile_historical_boxscore_repair(
            ledger=ledger,
            repair_id="historical_boxscore_import:2001_manifest:abc123",
            game_ids=["20010405OBLG0"],
            expected_after=expected,
            probe_fn=lambda _ids: expected,
        )
        assert outcome["state"] == "COMPLETED"
        assert ledger.reconciled_id == "historical_boxscore_import:2001_manifest:abc123"
