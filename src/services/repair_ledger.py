"""Repair ledger: a crash-safe envelope around a data repair.

Every repair in this repository used to re-implement its own safety: a backup
CSV here, a ``KBO_ALLOW_*`` guard there, a rowcount assertion somewhere else.
The 2026-12-13 restore showed the weak point of that pattern -- a repair that
committed successfully could still be *gone* later, and nothing recorded what
had been applied. This module supplies the shared contract:

* dry run by default (the caller plans before calling :meth:`execute`);
* explicit write approval (``apply_requested`` plus the caller's guard env);
* a fixed scope and a manifest digest, so a different plan cannot reuse a
  previous approval;
* pre-image backup with a SHA-256 that is re-verified before writing;
* expected/actual row count and before-value comparison;
* one transaction owned by the caller's ``apply`` callback;
* independent verification through a second connection;
* idempotency: re-running a completed manifest never re-applies it;
* follow-up status (team aggregation, RAG refresh) recorded separately.

The hard part is that the database commit and the ledger write are **not**
atomic. The state machine is designed so that a crash anywhere leaves a state
the next run can reconcile from the database itself:

``PLANNED -> BACKED_UP -> APPLYING -> COMMITTED_UNVERIFIED -> VERIFIED -> COMPLETED``
with ``FAILED``, ``UNKNOWN`` and ``FOLLOWUP_FAILED`` as the honest side exits.

Reconciliation never re-applies blindly. Before writing, the ledger probes the
affected keys and classifies them as *before*, *after* or *mixed*. Mixed or
unreadable state stays ``UNKNOWN`` and requires an operator.
"""

from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

from src.utils.durable_json import (
    DurableJsonError,
    FileLock,
    LedgerLockTimeoutError,
    atomic_write_json,
    canonical_json,
    payload_checksum,
    read_json_strict,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
DEFAULT_LEDGER_ROOT = Path(__file__).resolve().parents[2] / "data" / "repair_ledger"
LEDGER_ROOT_ENV = "KBO_REPAIR_LEDGER_ROOT"
MAX_HISTORY_ENTRIES = 200

FLOAT_TOLERANCE = 1e-6

EXIT_OK = 0
EXIT_REFUSED = 1
EXIT_USAGE = 2
EXIT_GUARD = 3
EXIT_UNCERTAIN = 4
EXIT_FAILED = 5


class RepairLedgerError(RuntimeError):
    """The repair ledger cannot be used safely."""


class RepairGuardError(RepairLedgerError):
    """The write guard was not satisfied."""


class RepairManifestConflictError(RepairLedgerError):
    """The same repair id was reused with a different manifest."""


class CommitUncertainError(RuntimeError):
    """The commit outcome is unknown (connection lost while committing).

    An ``apply`` callback raises this instead of a plain error when it cannot
    tell whether the transaction reached the server. The ledger records
    ``COMMITTED_UNVERIFIED`` and the next run decides from the database.
    """


class RepairState(StrEnum):
    """Lifecycle of one repair manifest execution."""

    PLANNED = "PLANNED"
    BACKED_UP = "BACKED_UP"
    APPLYING = "APPLYING"
    COMMITTED_UNVERIFIED = "COMMITTED_UNVERIFIED"
    VERIFIED = "VERIFIED"
    COMPLETED = "COMPLETED"
    UNKNOWN = "UNKNOWN"
    FAILED = "FAILED"
    FOLLOWUP_FAILED = "FOLLOWUP_FAILED"


ALLOWED_TRANSITIONS: dict[RepairState, frozenset[RepairState]] = {
    RepairState.PLANNED: frozenset({RepairState.BACKED_UP, RepairState.FAILED}),
    RepairState.BACKED_UP: frozenset({RepairState.APPLYING, RepairState.FAILED, RepairState.UNKNOWN}),
    RepairState.APPLYING: frozenset({RepairState.COMMITTED_UNVERIFIED, RepairState.FAILED, RepairState.UNKNOWN}),
    RepairState.COMMITTED_UNVERIFIED: frozenset({RepairState.VERIFIED, RepairState.FAILED, RepairState.UNKNOWN}),
    RepairState.VERIFIED: frozenset({RepairState.COMPLETED, RepairState.FOLLOWUP_FAILED}),
    RepairState.FOLLOWUP_FAILED: frozenset({RepairState.COMPLETED}),
    RepairState.COMPLETED: frozenset(),
    RepairState.UNKNOWN: frozenset(),
    RepairState.FAILED: frozenset(),
}

#: States whose next run is decided by probing the database.
RECONCILABLE_STATES = frozenset({RepairState.APPLYING, RepairState.COMMITTED_UNVERIFIED, RepairState.VERIFIED})


def can_transition(current: RepairState, target: RepairState) -> bool:
    """Return whether the state machine allows ``current -> target``."""
    return target in ALLOWED_TRANSITIONS[current]


def utc_now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def _as_int(value: object) -> int:
    """Return a stored JSON value as an int, or 0 when it is not numeric."""
    if isinstance(value, (int, str)):
        return int(value)
    return 0


class _Missing:
    """Sentinel: the probed row/key does not exist (distinct from SQL NULL)."""

    def __repr__(self) -> str:
        """Return the sentinel name."""
        return "ROW_MISSING"


#: Returned by a probe when the row it planned against no longer exists.
ROW_MISSING = _Missing()


@dataclass(frozen=True)
class RepairChange:
    """One key's planned transition, used to recognise the database state."""

    key: str
    before: object
    after: object


@dataclass(frozen=True)
class RepairManifest:
    """Immutable description of a repair. Its digest is the approval unit."""

    repair_id: str
    target: str
    scope: str
    changes: tuple[RepairChange, ...]
    followups: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serialisable form."""
        return {
            "repair_id": self.repair_id,
            "target": self.target,
            "scope": self.scope,
            "changes": [{"key": c.key, "before": c.before, "after": c.after} for c in self.changes],
            "followups": list(self.followups),
        }

    def sha256(self) -> str:
        """Return the canonical manifest digest."""
        return hashlib.sha256(canonical_json(self.to_dict()).encode("utf-8")).hexdigest()

    @classmethod
    def from_dict(cls, payload: dict[str, object]) -> RepairManifest:
        """Rebuild a manifest stored in a ledger record."""
        raw_changes = payload.get("changes")
        changes = tuple(
            RepairChange(str(item["key"]), item.get("before"), item.get("after"))
            for item in (raw_changes if isinstance(raw_changes, list) else [])
            if isinstance(item, dict)
        )
        raw_followups = payload.get("followups")
        return cls(
            repair_id=str(payload["repair_id"]),
            target=str(payload["target"]),
            scope=str(payload["scope"]),
            changes=changes,
            followups=tuple(str(name) for name in (raw_followups if isinstance(raw_followups, list) else [])),
        )


@dataclass
class RepairRecord:
    """The on-disk ledger entry for one repair id."""

    repair_id: str
    manifest_sha256: str
    state: RepairState
    target: str
    scope: str
    generation: int
    created_at: str
    updated_at: str
    backup: dict[str, object] | None = None
    applied_rows: int | None = None
    manifest: dict[str, object] | None = None
    followups: dict[str, str] = field(default_factory=dict)
    history: list[dict[str, object]] = field(default_factory=list)
    audit: list[dict[str, object]] = field(default_factory=list)
    schema_version: int = SCHEMA_VERSION
    checksum: str = ""

    def to_dict(self) -> dict[str, object]:
        """Return the record with a recomputed checksum."""
        payload: dict[str, object] = {
            "schema_version": self.schema_version,
            "repair_id": self.repair_id,
            "manifest_sha256": self.manifest_sha256,
            "state": str(self.state),
            "target": self.target,
            "scope": self.scope,
            "generation": self.generation,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "backup": self.backup,
            "applied_rows": self.applied_rows,
            "manifest": self.manifest,
            "followups": self.followups,
            "history": self.history,
            "audit": self.audit,
        }
        payload["checksum"] = payload_checksum(payload)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, object]) -> RepairRecord:
        """Validate and rebuild a record.

        Raises:
            DurableJsonError: The document is corrupted or of another schema.

        """
        if payload.get("schema_version") != SCHEMA_VERSION:
            msg = f"unsupported repair ledger schema_version={payload.get('schema_version')!r}"
            raise DurableJsonError(msg)
        if payload.get("checksum") != payload_checksum(payload):
            msg = "repair ledger checksum does not match its contents"
            raise DurableJsonError(msg)
        backup = payload.get("backup")
        applied_rows = payload.get("applied_rows")
        manifest = payload.get("manifest")
        followups = payload.get("followups")
        history = payload.get("history")
        audit = payload.get("audit")
        return cls(
            repair_id=str(payload["repair_id"]),
            manifest_sha256=str(payload["manifest_sha256"]),
            state=RepairState(str(payload["state"])),
            target=str(payload["target"]),
            scope=str(payload["scope"]),
            generation=_as_int(payload.get("generation")),
            created_at=str(payload["created_at"]),
            updated_at=str(payload["updated_at"]),
            backup=backup if isinstance(backup, dict) else None,
            applied_rows=applied_rows if isinstance(applied_rows, int) else None,
            manifest=manifest if isinstance(manifest, dict) else None,
            followups=followups if isinstance(followups, dict) else {},
            history=history if isinstance(history, list) else [],
            audit=audit if isinstance(audit, list) else [],
            schema_version=SCHEMA_VERSION,
            checksum=str(payload.get("checksum") or ""),
        )


def _same(left: object, right: object) -> bool:
    """Compare a stored value with a planned one, tolerating float noise."""
    if left is ROW_MISSING or right is ROW_MISSING:
        return left is right
    if left is None or right is None:
        return left is right
    if isinstance(left, bool) or isinstance(right, bool):
        return left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return abs(float(left) - float(right)) <= FLOAT_TOLERANCE
    return str(left) == str(right)


class ProbeState(StrEnum):
    """What the database currently shows for a manifest."""

    BEFORE = "BEFORE"
    AFTER = "AFTER"
    MIXED = "MIXED"


def classify_probe(manifest: RepairManifest, current: Mapping[str, object]) -> ProbeState:
    """Classify the probed values as all-before, all-after, or mixed."""
    matches_after = all(_same(current.get(change.key, ROW_MISSING), change.after) for change in manifest.changes)
    if matches_after:
        return ProbeState.AFTER
    matches_before = all(_same(current.get(change.key, ROW_MISSING), change.before) for change in manifest.changes)
    if matches_before:
        return ProbeState.BEFORE
    return ProbeState.MIXED


@dataclass(frozen=True)
class RepairOutcome:
    """Result of :meth:`RepairLedger.execute`."""

    status: str
    message: str
    state: RepairState | None = None
    record: RepairRecord | None = None

    @property
    def exit_code(self) -> int:
        """Return the process exit code for this status."""
        return {
            "APPLIED_VERIFIED": EXIT_OK,
            "ALREADY_APPLIED": EXIT_OK,
            "REFUSED_UNKNOWN": EXIT_REFUSED,
            "REFUSED_MANIFEST": EXIT_USAGE,
            "REFUSED_GUARD": EXIT_GUARD,
            "REFUSED_CONCURRENT": EXIT_GUARD,
            "COMMITTED_UNVERIFIED": EXIT_UNCERTAIN,
            "FAILED_BACKUP": EXIT_FAILED,
            "FAILED_PREIMAGE": EXIT_FAILED,
            "FAILED_VERIFY": EXIT_FAILED,
            "FOLLOWUP_FAILED": EXIT_FAILED,
        }.get(self.status, EXIT_FAILED)

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serialisable summary."""
        return {
            "status": self.status,
            "message": self.message,
            "state": str(self.state) if self.state else None,
            "exit_code": self.exit_code,
            "repair_id": self.record.repair_id if self.record else None,
            "manifest_sha256": self.record.manifest_sha256 if self.record else None,
            "applied_rows": self.record.applied_rows if self.record else None,
            "backup": self.record.backup if self.record else None,
            "followups": self.record.followups if self.record else None,
        }


@dataclass(frozen=True)
class _Callbacks:
    """The database-facing callbacks of one repair execution."""

    probe: Callable[[], Mapping[str, object]]
    apply: Callable[[], int]
    verify: Callable[[], bool] | None
    followup: Callable[[str], str | None] | None


class RepairLedger:
    """Durable, locked, per-repair ledger rooted outside the database."""

    def __init__(self, root: Path | str | None = None, *, lock_timeout: float = 10.0) -> None:
        """Initialize the ledger.

        Args:
            root: Directory holding one JSON document per repair id. Defaults
                to ``KBO_REPAIR_LEDGER_ROOT`` or ``data/repair_ledger``.
            lock_timeout: Seconds to wait for the writer lock.

        """
        resolved = root or os.getenv(LEDGER_ROOT_ENV) or DEFAULT_LEDGER_ROOT
        self.root = Path(resolved)
        self.lock_timeout = lock_timeout

    def path_for(self, repair_id: str) -> Path:
        """Return the document path for ``repair_id``."""
        safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in repair_id)
        return self.root / f"{safe}.json"

    def load(self, repair_id: str) -> RepairRecord | None:
        """Load a record, or ``None`` when this repair was never started."""
        path = self.path_for(repair_id)
        if not path.exists():
            return None
        return RepairRecord.from_dict(read_json_strict(path))

    def _save(self, record: RepairRecord, *, expected_generation: int | None) -> None:
        """Persist a record under the writer lock with a generation check."""
        path = self.path_for(record.repair_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        with FileLock(path.with_suffix(path.suffix + ".lock"), timeout=self.lock_timeout):
            current = self.load(record.repair_id)
            current_generation = current.generation if current else 0
            if expected_generation is not None and current_generation != expected_generation:
                msg = f"repair ledger {path} moved from generation {expected_generation} to {current_generation}"
                raise RepairLedgerError(msg)
            record.generation = current_generation + 1
            record.updated_at = utc_now()
            atomic_write_json(path, record.to_dict())

    def _transition(self, record: RepairRecord, target: RepairState, detail: str) -> None:
        """Move the record to ``target``, validating the transition first."""
        if not can_transition(record.state, target):
            msg = f"illegal repair transition {record.state} -> {target}"
            raise RepairLedgerError(msg)
        previous = record.state
        record.state = target
        transition_entry: dict[str, object] = {
            "state": str(target),
            "from": str(previous),
            "at": utc_now(),
            "detail": detail,
        }
        record.history = [*record.history, transition_entry][-MAX_HISTORY_ENTRIES:]
        self._save(record, expected_generation=record.generation)

    def _audit(self, record: RepairRecord, event: str, detail: str) -> None:
        """Append a non-state-changing audit entry."""
        audit_entry: dict[str, object] = {"event": event, "at": utc_now(), "detail": detail}
        record.audit = [*record.audit, audit_entry][-MAX_HISTORY_ENTRIES:]
        self._save(record, expected_generation=record.generation)

    def _run_apply(
        self,
        record: RepairRecord,
        manifest: RepairManifest,
        callbacks: _Callbacks,
        *,
        retry_from_interrupted: bool = False,
    ) -> RepairOutcome:
        """Re-check the pre-image, then run the caller's transaction once."""
        classification = classify_probe(manifest, callbacks.probe())
        if classification is ProbeState.MIXED:
            self._transition(record, RepairState.UNKNOWN, "probe is neither the planned before nor after state")
            return RepairOutcome(
                "REFUSED_UNKNOWN", "database is in a mixed state; operator review required", record.state, record
            )
        if classification is ProbeState.AFTER:
            self._transition(record, RepairState.COMMITTED_UNVERIFIED, "pre-image probe already shows the after values")
            return RepairOutcome(
                "COMMITTED_UNVERIFIED",
                "rows are already in the after state; verify before retrying",
                record.state,
                record,
            )
        backup = record.backup or {}
        backup_path = Path(str(backup.get("path")))
        if not backup_path.exists() or _file_sha256(backup_path) != backup.get("sha256"):
            self._transition(record, RepairState.FAILED, "backup checksum no longer matches")
            return RepairOutcome("FAILED_BACKUP", "backup file is missing or corrupted", record.state, record)
        if retry_from_interrupted:
            self._audit(
                record,
                "retry_after_interruption",
                "ledger was APPLYING and the database still shows the before state",
            )
        else:
            self._transition(record, RepairState.APPLYING, f"{len(manifest.changes)} key(s) pending")
        try:
            rows = callbacks.apply()
        except CommitUncertainError as exc:
            self._transition(record, RepairState.COMMITTED_UNVERIFIED, f"commit outcome unknown: {exc}")
            return RepairOutcome("COMMITTED_UNVERIFIED", str(exc), record.state, record)
        except Exception as exc:  # noqa: BLE001 - recorded as FAILED, never retried automatically
            logger.warning(
                "Repair apply failed for %s (%s): %s: %s",
                manifest.repair_id,
                manifest.target,
                type(exc).__name__,
                exc,
            )
            self._transition(record, RepairState.FAILED, f"apply failed: {type(exc).__name__}: {exc}")
            return RepairOutcome("FAILED_PREIMAGE", f"apply failed and was not retried: {exc}", record.state, record)
        record.applied_rows = rows
        self._transition(record, RepairState.COMMITTED_UNVERIFIED, f"apply returned rows={rows}")
        return RepairOutcome(
            "COMMITTED_UNVERIFIED", "transaction applied; independent verification pending", record.state, record
        )

    def _verify_and_finish(
        self,
        record: RepairRecord,
        manifest: RepairManifest,
        callbacks: _Callbacks,
    ) -> RepairOutcome:
        """Verify independently, then run follow-ups and close the record.

        From ``FOLLOWUP_FAILED`` the verification is not repeated -- it already
        succeeded -- only the pending follow-ups are retried.
        """
        if record.state not in (RepairState.VERIFIED, RepairState.FOLLOWUP_FAILED):
            verified = (
                callbacks.verify()
                if callbacks.verify is not None
                else classify_probe(manifest, callbacks.probe()) is ProbeState.AFTER
            )
            if not verified:
                self._transition(record, RepairState.UNKNOWN, "independent verification failed")
                return RepairOutcome(
                    "FAILED_VERIFY", "the after state was not observed on a second connection", record.state, record
                )
            self._transition(record, RepairState.VERIFIED, "after state observed independently")
        failed: list[str] = []
        for name in manifest.followups:
            if callbacks.followup is None:
                record.followups[name] = "failed: no handler"
                failed.append(name)
                continue
            try:
                result = callbacks.followup(name)
            except Exception as exc:  # noqa: BLE001 - a follow-up failure is recorded, not raised
                logger.warning("follow-up %s failed: %s", name, exc)
                record.followups[name] = f"failed: {type(exc).__name__}"
                failed.append(name)
            else:
                record.followups[name] = result or "done"
        if failed:
            if record.state is RepairState.VERIFIED:
                self._transition(record, RepairState.FOLLOWUP_FAILED, f"follow-ups failed: {', '.join(failed)}")
            else:
                self._audit(record, "followup_retry_failed", f"follow-ups still failing: {', '.join(failed)}")
            return RepairOutcome(
                "FOLLOWUP_FAILED", f"data is verified but follow-ups failed: {', '.join(failed)}", record.state, record
            )
        pending = [name for name in manifest.followups if record.followups.get(name) == "pending"]
        self._transition(record, RepairState.COMPLETED, "verified; follow-ups recorded")
        message = "repair applied and verified"
        if pending:
            message += f"; follow-ups pending: {', '.join(pending)}"
        return RepairOutcome("APPLIED_VERIFIED", message, record.state, record)

    def _reconcile_completed(
        self, record: RepairRecord, manifest: RepairManifest, callbacks: _Callbacks
    ) -> RepairOutcome:
        """Verify a completed repair is still visible, or suspect a restore."""
        if classify_probe(manifest, callbacks.probe()) is ProbeState.AFTER:
            return RepairOutcome("ALREADY_APPLIED", "manifest already completed; nothing to do", record.state, record)
        self._audit(record, "past_restore_suspected", "completed repair no longer present in the database")
        return RepairOutcome(
            "REFUSED_UNKNOWN",
            "the ledger says COMPLETED but the database no longer shows the repair -- "
            "possible restore to an older snapshot; operator review required",
            record.state,
            record,
        )

    def _reconcile_verified(
        self, record: RepairRecord, manifest: RepairManifest, callbacks: _Callbacks
    ) -> RepairOutcome:
        """Finish a verified repair's follow-ups, or treat it as missing after a restore."""
        if classify_probe(manifest, callbacks.probe()) is ProbeState.AFTER:
            return self._verify_and_finish(record, manifest, callbacks)
        self._audit(record, "past_restore_suspected", "verified repair no longer present in the database")
        return RepairOutcome(
            "REFUSED_UNKNOWN", "verified repair is missing from the database; possible restore", record.state, record
        )

    def _reconcile_interrupted(
        self, record: RepairRecord, manifest: RepairManifest, callbacks: _Callbacks
    ) -> RepairOutcome:
        """Decide an ``APPLYING`` record from the database, never by reapplying blindly."""
        state = classify_probe(manifest, callbacks.probe())
        if state is ProbeState.AFTER:
            self._transition(
                record,
                RepairState.COMMITTED_UNVERIFIED,
                "database already shows the after state for an interrupted run",
            )
            return self._verify_and_finish(record, manifest, callbacks)
        if state is ProbeState.BEFORE:
            outcome = self._run_apply(record, manifest, callbacks, retry_from_interrupted=True)
            if outcome.status == "COMMITTED_UNVERIFIED" and record.state is RepairState.COMMITTED_UNVERIFIED:
                return self._verify_and_finish(record, manifest, callbacks)
            return outcome
        self._transition(record, RepairState.UNKNOWN, "interrupted repair shows mixed before/after values")
        return RepairOutcome(
            "REFUSED_UNKNOWN", "mixed before/after values after an interrupted run", record.state, record
        )

    def _reconcile_committed(
        self, record: RepairRecord, manifest: RepairManifest, callbacks: _Callbacks
    ) -> RepairOutcome:
        """Verify an attempted commit, or refuse; never reapply."""
        if classify_probe(manifest, callbacks.probe()) is ProbeState.AFTER:
            return self._verify_and_finish(record, manifest, callbacks)
        self._transition(
            record,
            RepairState.UNKNOWN,
            "a commit was attempted but the after state is not visible; not reapplied automatically",
        )
        return RepairOutcome(
            "REFUSED_UNKNOWN",
            "commit was attempted yet the database does not show the after state; operator review required",
            record.state,
            record,
        )

    def _reconcile(
        self,
        record: RepairRecord,
        manifest: RepairManifest,
        callbacks: _Callbacks,
    ) -> RepairOutcome | None:
        """Decide what an existing record means; ``None`` means "continue".

        The rule throughout is that only the database can settle what the
        ledger could not: a crash between the commit and the ledger write
        leaves ``APPLYING``, and the probe decides whether that was before or
        after. Ambiguity is never resolved by reapplying.
        """
        if record.manifest_sha256 != manifest.sha256():
            msg = f"repair {record.repair_id} was started with a different manifest"
            raise RepairManifestConflictError(msg)
        handlers = {
            RepairState.COMPLETED: self._reconcile_completed,
            RepairState.VERIFIED: self._reconcile_verified,
            RepairState.FOLLOWUP_FAILED: self._reconcile_verified,
            RepairState.APPLYING: self._reconcile_interrupted,
            RepairState.COMMITTED_UNVERIFIED: self._reconcile_committed,
        }
        handler = handlers.get(record.state)
        if handler is not None:
            return handler(record, manifest, callbacks)
        if record.state in (RepairState.FAILED, RepairState.UNKNOWN):
            return RepairOutcome(
                "REFUSED_UNKNOWN",
                f"repair is in terminal state {record.state}; operator must resolve or start a new repair id",
                record.state,
                record,
            )
        return None

    def reconcile(
        self,
        repair_id: str,
        *,
        probe: Callable[[], Mapping[str, object]],
        verify: Callable[[], bool] | None = None,
        followup: Callable[[str], str | None] | None = None,
    ) -> RepairOutcome:
        """Settle an existing record from the database, without a fresh manifest.

        Used when a rerun can no longer reproduce the original change set --
        typically because the commit landed but the ledger write did not.
        It never applies anything: an ``APPLYING`` record whose rows are still
        before the repair is refused, not retried, because this path has no
        approved mutation to run.
        """
        record = self.load(repair_id)
        if record is None:
            return RepairOutcome("REFUSED_UNKNOWN", "no ledger record for this repair", None, None)
        if not record.manifest:
            return RepairOutcome("REFUSED_UNKNOWN", "the record carries no manifest to reconcile", record.state, record)
        manifest = RepairManifest.from_dict(record.manifest)
        callbacks = _Callbacks(probe=probe, apply=lambda: 0, verify=verify, followup=followup)
        path = self.path_for(repair_id)
        with FileLock(path.with_suffix(path.suffix + ".lock"), timeout=self.lock_timeout):
            record = self.load(repair_id)
            if record is None:
                return RepairOutcome("REFUSED_UNKNOWN", "the ledger record disappeared", None, None)
            if record.state is RepairState.APPLYING and classify_probe(manifest, probe()) is ProbeState.BEFORE:
                return RepairOutcome(
                    "REFUSED_UNKNOWN",
                    "interrupted before the commit; re-run the repair with --apply",
                    record.state,
                    record,
                )
            outcome = self._reconcile(record, manifest, callbacks)
            if outcome is None:
                return RepairOutcome(
                    "REFUSED_UNKNOWN", f"record is {record.state}; nothing to reconcile", record.state, record
                )
            return outcome

    def execute(  # noqa: PLR0913 - callbacks are the contract surface
        self,
        manifest: RepairManifest,
        *,
        probe: Callable[[], Mapping[str, object]],
        backup: Callable[[], Path],
        apply: Callable[[], int],
        verify: Callable[[], bool] | None = None,
        followup: Callable[[str], str | None] | None = None,
        apply_requested: bool = False,
        guard_env: str | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> RepairOutcome:
        """Execute (or reconcile) one repair manifest.

        Args:
            manifest: Immutable plan. Its digest is the approval unit.
            probe: Reads the current values of every change key. Must return
                :data:`ROW_MISSING` for a vanished row.
            backup: Writes the pre-image and returns its path. The ledger
                hashes the file itself.
            apply: Performs the mutation in one transaction and returns the
                number of rows touched. Raises :class:`CommitUncertainError`
                when the commit outcome is unknown.
            verify: Independent read of the after state on a second
                connection. Defaults to probing again.
            followup: Runs one named follow-up (team aggregation, RAG).
                Returning ``"pending"`` records it as not yet done without
                failing the repair; raising marks the repair FOLLOWUP_FAILED.
            apply_requested: Explicit write request (the ``--apply`` flag).
            guard_env: Environment variable that must equal ``1``.
            environ: Environment to read the guard from (tests).

        Returns:
            The outcome, including the exit code mapping.

        """
        env = environ if environ is not None else os.environ
        if not apply_requested:
            return RepairOutcome("REFUSED_UNKNOWN", "no explicit apply request (dry run only)", None, None)
        if guard_env and env.get(guard_env) != "1":
            return RepairOutcome("REFUSED_GUARD", f"--apply requires {guard_env}=1", None, None)
        callbacks = _Callbacks(probe=probe, apply=apply, verify=verify, followup=followup)
        path = self.path_for(manifest.repair_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with FileLock(path.with_suffix(path.suffix + ".lock"), timeout=self.lock_timeout):
                return self._execute_locked(manifest, callbacks, backup=backup)
        except LedgerLockTimeoutError:
            return RepairOutcome("REFUSED_CONCURRENT", f"another executor holds the lock for {path}", None, None)
        except DurableJsonError as exc:
            return RepairOutcome("REFUSED_UNKNOWN", f"ledger unreadable: {exc}", None, None)

    def _execute_locked(
        self,
        manifest: RepairManifest,
        callbacks: _Callbacks,
        *,
        backup: Callable[[], Path],
    ) -> RepairOutcome:
        """Body of :meth:`execute`; the caller already holds the lock."""
        record = self.load(manifest.repair_id)
        if record is not None:
            outcome = self._reconcile(record, manifest, callbacks)
            if outcome is not None:
                return outcome
            # A PLANNED/BACKED_UP record continues below; the backup is reused.
        else:
            record = RepairRecord(
                repair_id=manifest.repair_id,
                manifest_sha256=manifest.sha256(),
                state=RepairState.PLANNED,
                target=manifest.target,
                scope=manifest.scope,
                generation=0,
                created_at=utc_now(),
                updated_at=utc_now(),
                followups=dict.fromkeys(manifest.followups, "pending"),
                history=[{"state": str(RepairState.PLANNED), "from": None, "at": utc_now(), "detail": "created"}],
            )
            self._save(record, expected_generation=0)
        if record.state is RepairState.PLANNED:
            try:
                backup_path = backup()
            except Exception as exc:  # noqa: BLE001 - recorded as FAILED, never written
                logger.warning(
                    "Repair backup failed for %s (%s): %s: %s",
                    manifest.repair_id,
                    manifest.target,
                    type(exc).__name__,
                    exc,
                )
                self._transition(record, RepairState.FAILED, f"backup failed: {type(exc).__name__}: {exc}")
                return RepairOutcome("FAILED_BACKUP", f"backup failed: {exc}", record.state, record)
            record.backup = {"path": str(backup_path), "sha256": _file_sha256(backup_path)}
            self._transition(
                record, RepairState.BACKED_UP, f"backup {backup_path.name} sha256={record.backup['sha256']}"
            )
        if record.state is RepairState.BACKED_UP:
            outcome = self._run_apply(record, manifest, callbacks)
            if outcome.status != "COMMITTED_UNVERIFIED" or record.state is not RepairState.COMMITTED_UNVERIFIED:
                return outcome
        if record.state is RepairState.COMMITTED_UNVERIFIED:
            return self._verify_and_finish(record, manifest, callbacks)
        return RepairOutcome("REFUSED_UNKNOWN", f"no action defined for state {record.state}", record.state, record)


def _file_sha256(path: Path) -> str:
    """Return the SHA-256 of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()
