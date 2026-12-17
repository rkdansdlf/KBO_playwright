"""Fault-injection contracts for the repair ledger.

Each test recreates one way a repair can go wrong in production, and pins the
ledger's promise: never re-apply blindly, never lose the evidence, and always
leave a state the next run can reconcile from the database.
"""

from __future__ import annotations

import dataclasses
import hashlib
from typing import TYPE_CHECKING

import pytest

from src.services import repair_ledger
from src.services.repair_ledger import (
    RepairChange,
    RepairLedger,
    RepairLedgerError,
    RepairManifest,
    RepairManifestConflictError,
    RepairOutcome,
    RepairRecord,
    RepairState,
    can_transition,
    classify_probe,
    CommitUncertainError,
    ProbeState,
    ROW_MISSING,
)
from src.utils.durable_json import FileLock, atomic_write_json

if TYPE_CHECKING:
    from pathlib import Path

BEFORE = {"row1:wins": 5, "row1:losses": 3}
AFTER = {"row1:wins": 10, "row1:losses": 2}
MANIFEST = RepairManifest(
    repair_id="test:repair",
    target="player_season_pitching",
    scope="id=1",
    changes=(RepairChange("row1:wins", 5, 10), RepairChange("row1:losses", 3, 2)),
)
GUARD = "KBO_ALLOW_TEST_REPAIR"


class FakeDatabase:
    """A dict standing in for the rows a repair touches."""

    def __init__(self, values: dict[str, object] | None = None) -> None:
        self.values = dict(values or BEFORE)
        self.apply_calls = 0
        self.backup_calls = 0
        self.followup_calls: list[str] = []
        self.fail_backup = False
        self.apply_error: BaseException | None = None
        self.uncertain = False
        self.verify_result: bool | None = None
        self.fail_followup: set[str] = set()

    def probe(self) -> dict[str, object]:
        return dict(self.values)

    def backup(self, path: Path) -> Path:
        self.backup_calls += 1
        if self.fail_backup:
            raise OSError("disk full")
        path.write_text("key,before\nrow1:wins,5\n", encoding="utf-8")
        return path

    def apply(self) -> int:
        self.apply_calls += 1
        if self.apply_error is not None:
            raise self.apply_error
        self.values.update(AFTER)
        if self.uncertain:
            raise CommitUncertainError("connection lost during commit")
        return 1

    def verify(self) -> bool:
        if self.verify_result is not None:
            return self.verify_result
        return all(self.values.get(key) == value for key, value in AFTER.items())

    def followup(self, name: str) -> None:
        self.followup_calls.append(name)
        if name in self.fail_followup:
            msg = f"{name} unavailable"
            raise RuntimeError(msg)


@pytest.fixture
def ledger(tmp_path: Path) -> RepairLedger:
    return RepairLedger(tmp_path / "ledger", lock_timeout=1.0)


@pytest.fixture
def backup_path(tmp_path: Path) -> Path:
    return tmp_path / "backup.csv"


def _execute(ledger: RepairLedger, db: FakeDatabase, backup_path: Path, **overrides: object) -> RepairOutcome:
    kwargs: dict[str, object] = {
        "probe": db.probe,
        "backup": lambda: db.backup(backup_path),
        "apply": db.apply,
        "verify": db.verify,
        "followup": db.followup,
        "apply_requested": True,
        "guard_env": GUARD,
        "environ": {GUARD: "1"},
    }
    kwargs.update(overrides)
    return ledger.execute(MANIFEST, **kwargs)  # type: ignore[arg-type]


def _seed_record(ledger: RepairLedger, manifest: RepairManifest, state: RepairState, backup_path: Path) -> RepairRecord:
    """Write a record as an interrupted run would have left it."""
    backup_path.write_text("key,before\nrow1:wins,5\n", encoding="utf-8")
    record = RepairRecord(
        repair_id=manifest.repair_id,
        manifest_sha256=manifest.sha256(),
        state=state,
        target=manifest.target,
        scope=manifest.scope,
        generation=1,
        created_at="2026-12-18T00:00:00+00:00",
        updated_at="2026-12-18T00:00:00+00:00",
        backup={"path": str(backup_path), "sha256": hashlib.sha256(backup_path.read_bytes()).hexdigest()},
        followups=dict.fromkeys(manifest.followups, "pending"),
        manifest=manifest.to_dict(),
        history=[{"state": str(state), "from": None, "at": "2026-12-18T00:00:00+00:00", "detail": "seeded"}],
    )
    path = ledger.path_for(manifest.repair_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, record.to_dict())
    return record


class TestHappyPathAndIdempotency:
    def test_apply_verifies_and_completes(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "APPLIED_VERIFIED"
        assert outcome.state is RepairState.COMPLETED
        assert db.values == AFTER
        record = ledger.load(MANIFEST.repair_id)
        assert record is not None
        assert record.backup is not None
        assert record.backup["sha256"] == hashlib.sha256(backup_path.read_bytes()).hexdigest()

    def test_rerun_never_reapplies(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        _execute(ledger, db, backup_path)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "ALREADY_APPLIED"
        assert db.apply_calls == 1
        assert db.values == AFTER

    def test_dry_run_writes_nothing(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        outcome = _execute(ledger, db, backup_path, apply_requested=False)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 0
        assert db.backup_calls == 0
        assert not ledger.path_for(MANIFEST.repair_id).exists()


class TestGuards:
    def test_missing_guard_refuses_before_any_write(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        outcome = _execute(ledger, db, backup_path, environ={})
        assert outcome.status == "REFUSED_GUARD"
        assert outcome.exit_code == repair_ledger.EXIT_GUARD
        assert db.apply_calls == 0
        assert db.backup_calls == 0
        assert not ledger.path_for(MANIFEST.repair_id).exists()

    def test_concurrent_executor_is_refused(self, ledger: RepairLedger, backup_path: Path) -> None:
        import threading

        db = FakeDatabase()
        lock_path = ledger.path_for(MANIFEST.repair_id).with_suffix(".json.lock")
        ready = threading.Event()
        release = threading.Event()

        def holder() -> None:
            with FileLock(lock_path, timeout=1):
                ready.set()
                release.wait(5)

        thread = threading.Thread(target=holder)
        thread.start()
        assert ready.wait(5)
        try:
            outcome = _execute(ledger, db, backup_path)
        finally:
            release.set()
            thread.join()
        assert outcome.status == "REFUSED_CONCURRENT"
        assert db.apply_calls == 0

    def test_manifest_conflict_is_rejected(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.COMPLETED, backup_path)
        other = dataclasses.replace(MANIFEST, changes=(RepairChange("row1:wins", 5, 99),))
        with pytest.raises(RepairManifestConflictError):
            ledger.execute(
                other,
                probe=lambda: dict(AFTER),
                backup=lambda: backup_path,
                apply=lambda: 0,
                apply_requested=True,
                guard_env=GUARD,
                environ={GUARD: "1"},
            )


class TestFailClosedPaths:
    def test_backup_failure_stops_before_apply(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        db.fail_backup = True
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "FAILED_BACKUP"
        assert outcome.state is RepairState.FAILED
        assert db.apply_calls == 0
        assert db.values == BEFORE

    def test_backup_checksum_mismatch_stops_before_apply(
        self, ledger: RepairLedger, backup_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db = FakeDatabase()
        real = repair_ledger._file_sha256
        calls = {"n": 0}

        def flaky(path: Path) -> str:
            calls["n"] += 1
            return real(path) if calls["n"] == 1 else "0" * 64

        monkeypatch.setattr(repair_ledger, "_file_sha256", flaky)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "FAILED_BACKUP"
        assert db.apply_calls == 0

    def test_mixed_preimage_is_unknown_and_not_applied(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase({"row1:wins": 10, "row1:losses": 3})
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert outcome.state is RepairState.UNKNOWN
        assert db.apply_calls == 0

    def test_apply_exception_is_not_retried(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        db.apply_error = RuntimeError("constraint violation")
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "FAILED_PREIMAGE"
        assert outcome.state is RepairState.FAILED
        assert db.apply_calls == 1
        second = _execute(ledger, db, backup_path)
        assert second.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 1

    def test_independent_verification_failure_is_unknown(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        db.verify_result = False
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "FAILED_VERIFY"
        assert outcome.state is RepairState.UNKNOWN
        rerun = _execute(ledger, db, backup_path)
        assert rerun.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 1


class TestCrashRecovery:
    def test_interrupted_before_commit_retries_once(self, ledger: RepairLedger, backup_path: Path) -> None:
        """Process died after APPLYING was written but before the commit."""
        _seed_record(ledger, MANIFEST, RepairState.APPLYING, backup_path)
        db = FakeDatabase()
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "APPLIED_VERIFIED"
        assert db.apply_calls == 1

    def test_interrupted_after_commit_verifies_without_reapplying(
        self, ledger: RepairLedger, backup_path: Path
    ) -> None:
        """Process died between the commit and the ledger write."""
        _seed_record(ledger, MANIFEST, RepairState.APPLYING, backup_path)
        db = FakeDatabase(AFTER)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "APPLIED_VERIFIED"
        assert db.apply_calls == 0

    def test_uncertain_commit_outcome_is_settled_by_the_database(self, ledger: RepairLedger, backup_path: Path) -> None:
        db = FakeDatabase()
        db.uncertain = True
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "APPLIED_VERIFIED"
        assert db.apply_calls == 1

    def test_uncertain_commit_with_missing_after_state_refuses(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.COMMITTED_UNVERIFIED, backup_path)
        db = FakeDatabase(BEFORE)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert outcome.state is RepairState.UNKNOWN
        assert db.apply_calls == 0

    def test_ledger_write_failure_after_commit_reconciles_next_run(
        self, ledger: RepairLedger, backup_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db = FakeDatabase()
        original = RepairLedger._save
        calls = {"n": 0}

        def flaky(self: RepairLedger, record: RepairRecord, *, expected_generation: int | None = None) -> None:
            calls["n"] += 1
            if calls["n"] == 4:  # the COMMITTED_UNVERIFIED write, after the DB commit
                raise RepairLedgerError("simulated ledger write failure")
            original(self, record, expected_generation=expected_generation)

        monkeypatch.setattr(RepairLedger, "_save", flaky)
        with pytest.raises(RepairLedgerError):
            _execute(ledger, db, backup_path)
        assert db.apply_calls == 1
        monkeypatch.setattr(RepairLedger, "_save", original)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "APPLIED_VERIFIED"
        assert db.apply_calls == 1


class TestPastRestore:
    def test_completed_repair_missing_from_db_is_not_reapplied(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.COMPLETED, backup_path)
        db = FakeDatabase(BEFORE)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 0
        record = ledger.load(MANIFEST.repair_id)
        assert record is not None
        assert record.state is RepairState.COMPLETED
        assert record.audit[-1]["event"] == "past_restore_suspected"

    def test_verified_repair_missing_from_db_is_not_reapplied(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.VERIFIED, backup_path)
        db = FakeDatabase(BEFORE)
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 0


class TestFollowups:
    def test_followup_failure_is_recorded_and_retryable(self, ledger: RepairLedger, backup_path: Path) -> None:
        manifest = dataclasses.replace(MANIFEST, followups=("team_aggregate", "rag_refresh"))
        db = FakeDatabase()
        db.fail_followup = {"rag_refresh"}

        def run() -> RepairOutcome:
            return ledger.execute(
                manifest,
                probe=db.probe,
                backup=lambda: db.backup(backup_path),
                apply=db.apply,
                verify=db.verify,
                followup=db.followup,
                apply_requested=True,
                guard_env=GUARD,
                environ={GUARD: "1"},
            )

        first = run()
        assert first.status == "FOLLOWUP_FAILED"
        assert first.state is RepairState.FOLLOWUP_FAILED
        db.fail_followup = set()
        second = run()
        assert second.status == "APPLIED_VERIFIED"
        assert db.apply_calls == 1


class TestLedgerDocument:
    def test_corrupted_record_is_refused_and_preserved(self, ledger: RepairLedger, backup_path: Path) -> None:
        path = ledger.path_for(MANIFEST.repair_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"schema_version": 1}', encoding="utf-8")
        original = path.read_bytes()
        db = FakeDatabase()
        outcome = _execute(ledger, db, backup_path)
        assert outcome.status == "REFUSED_UNKNOWN"
        assert db.apply_calls == 0
        assert path.read_bytes() == original

    def test_illegal_transition_is_rejected(self) -> None:
        assert not can_transition(RepairState.COMPLETED, RepairState.APPLYING)
        assert can_transition(RepairState.APPLYING, RepairState.COMMITTED_UNVERIFIED)

    def test_record_checksum_detects_tampering(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.COMPLETED, backup_path)
        path = ledger.path_for(MANIFEST.repair_id)
        record = ledger.load(MANIFEST.repair_id)
        assert record is not None
        payload = record.to_dict()
        payload["applied_rows"] = 999
        path.write_text(__import__("json").dumps(payload), encoding="utf-8")
        with pytest.raises(Exception, match="checksum"):
            ledger.load(MANIFEST.repair_id)


class TestProbeClassification:
    def test_before(self) -> None:
        assert classify_probe(MANIFEST, BEFORE) is ProbeState.BEFORE

    def test_after(self) -> None:
        assert classify_probe(MANIFEST, AFTER) is ProbeState.AFTER

    def test_mixed(self) -> None:
        assert classify_probe(MANIFEST, {"row1:wins": 10, "row1:losses": 3}) is ProbeState.MIXED

    def test_missing_row_is_not_null(self) -> None:
        assert classify_probe(MANIFEST, {"row1:wins": ROW_MISSING, "row1:losses": ROW_MISSING}) is ProbeState.MIXED


class TestReconcileWithoutManifest:
    """A crash between commit and ledger write leaves no reproducible diff."""

    def test_missing_record_is_refused(self, ledger: RepairLedger) -> None:
        outcome = ledger.reconcile("test:repair", probe=lambda: dict(AFTER))
        assert outcome.status == "REFUSED_UNKNOWN"

    def test_committed_rows_are_verified_and_completed(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.APPLYING, backup_path)
        outcome = ledger.reconcile("test:repair", probe=lambda: dict(AFTER), verify=lambda: True)
        assert outcome.status == "APPLIED_VERIFIED"
        assert outcome.state is RepairState.COMPLETED

    def test_uncommitted_rows_are_not_retried_here(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.APPLYING, backup_path)
        outcome = ledger.reconcile("test:repair", probe=lambda: dict(BEFORE))
        assert outcome.status == "REFUSED_UNKNOWN"
        assert "re-run the repair" in outcome.message

    def test_past_restore_is_refused(self, ledger: RepairLedger, backup_path: Path) -> None:
        _seed_record(ledger, MANIFEST, RepairState.COMPLETED, backup_path)
        outcome = ledger.reconcile("test:repair", probe=lambda: dict(BEFORE))
        assert outcome.status == "REFUSED_UNKNOWN"
