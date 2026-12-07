"""Missed-execution reconciliation: identify skipped date-scoped work, safely.

Phase 3 of the scheduler reliability hardening. This module is deliberately
*separated* from the execution paths it judges:

* The planner is a pure function over (policies, evidence, attempts, now).
  It never calls a job.
* The executor re-checks evidence and invokes an existing job function under
  that job's own tier lock. It never holds a tier lock while calling the job,
  because every scheduled job acquires its tier lock internally -- holding
  the same lock here would deadlock against the job's own 60s timeout
  (``ForceProcessLock`` is not re-entrant for the holding thread).
* The default mode is DISABLED. OBSERVE only records decisions. LIMITED
  actively recovers RETRY_ELIGIBLE identities, bounded per tick.

Completion evidence is conservative by construction. A previous execution
day's success never completes today's identity (the Phase 1 ``run_date``
rule, applied at the planner layer), an entry without a ``run_date`` is
UNKNOWN rather than completed, and "unregistered job" in the legacy
``_can_run_job`` sense is *not* treated as evidence of anything here -- the
planner's evidence provider must positively report what it saw.
"""

from __future__ import annotations

import json
import logging
import os
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from src.scheduler.config import KST
from src.utils.metrics import (
    KBO_RECONCILIATION_MISSING_MANDATORY,
    KBO_RECONCILIATION_OLDEST_MISSING_AGE_SECONDS,
    KBO_RECONCILIATION_RUNS_TOTAL,
    KBO_RECONCILIATION_UNKNOWN_MANDATORY,
    KBO_RECOVERY_ATTEMPTS_TOTAL,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping

logger = logging.getLogger("src.scheduler.reconciliation")

#: Reconciliation modes. The env default is DISABLED: this subsystem must be
#: opted into explicitly, and OBSERVE (judge-only) is the first step an
#: operator should enable.
RECONCILIATION_MODE_ENV = "RECONCILIATION_MODE"
RECONCILIATION_MAX_PER_TICK_ENV = "RECONCILIATION_MAX_PER_TICK"
RECONCILIATION_STATE_FILE_ENV = "RECONCILIATION_STATE_FILE"

#: Attempt ledger location. Same precedent as the job-registry snapshot
#: (``data/last_runs/job_registry.json``): host-local JSON, no DDL. The file
#: is a *budget* record, not a completion record -- completion evidence still
#: comes from the job registry / ledger-completed keys below.
_DEFAULT_STATE_FILE = Path("data/last_runs") / "reconciliation_attempts.json"


def reconciliation_mode() -> str:
    """Return the configured reconciliation mode (default ``disabled``)."""
    return os.getenv(RECONCILIATION_MODE_ENV, "disabled").strip().lower()


def _state_file() -> Path:
    """Return the attempt-ledger path, honoring the test override."""
    env_path = os.getenv(RECONCILIATION_STATE_FILE_ENV)
    return Path(env_path) if env_path else _DEFAULT_STATE_FILE


class RecoveryClassification(Enum):
    """How a registered job should be treated when its slot was missed."""

    RECONCILE = "RECONCILE"
    NEXT_INTERVAL = "NEXT_INTERVAL"
    EXISTING_RECOVERY = "EXISTING_RECOVERY"
    MANUAL_ONLY = "MANUAL_ONLY"
    NEVER_REPLAY = "NEVER_REPLAY"


class DecisionStatus(Enum):
    """Planner verdict for one execution identity."""

    NOT_DUE = "NOT_DUE"
    COMPLETED = "COMPLETED"
    RUNNING = "RUNNING"
    MISSING = "MISSING"
    BLOCKED = "BLOCKED"
    RETRY_ELIGIBLE = "RETRY_ELIGIBLE"
    RETRY_EXHAUSTED = "RETRY_EXHAUSTED"
    UNKNOWN = "UNKNOWN"
    MANUAL_REQUIRED = "MANUAL_REQUIRED"


class EvidenceStatus(Enum):
    """What an evidence provider positively observed for one identity."""

    COMPLETED = "COMPLETED"
    RUNNING = "RUNNING"
    MISSING = "MISSING"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class ExecutionIdentity:
    """One concrete due execution: ``job_id + business_date + logical_slot``.

    ``logical_slot`` is the scheduled occurrence instant (KST), so the same
    job on consecutive days is a different identity. ``business_date`` is the
    data date the slot processes, which is *not* always the slot's calendar
    date (the 00:00 finalize processes the previous KST day).
    """

    job_id: str
    business_date: date
    logical_slot: datetime

    @property
    def key(self) -> str:
        """Stable ledger key for this identity."""
        return f"{self.job_id}|{self.business_date.isoformat()}|{self.logical_slot.date().isoformat()}"


@dataclass(frozen=True)
class JobPolicy:
    """Recovery policy for one registered scheduler job."""

    job_id: str
    classification: RecoveryClassification
    slot_time: time
    tier: str
    business_offset_days: int = 0
    depends_on: tuple[str, ...] = ()
    window: timedelta = timedelta(hours=24)
    max_attempts: int = 2
    #: Job-registry key whose snapshot entry is completion evidence, or None
    #: when the job does not register there (evidence stays UNKNOWN).
    evidence_key: str | None = None

    def slot_datetime(self, slot_date: date) -> datetime:
        """Return the KST instant of this policy's slot on ``slot_date``."""
        return datetime.combine(slot_date, self.slot_time, tzinfo=KST)

    def business_date_for(self, slot_date: date) -> date:
        """Return the data date processed by the ``slot_date`` occurrence."""
        return slot_date + timedelta(days=self.business_offset_days)


#: Date-scoped mandatory jobs of the night chain + morning crawlers. This is
#: the *initial* RECONCILE set: jobs with a real same-day recovery need and a
#: replay-safe (idempotent, UPSERT/full-recompute) body. Everything else is
#: classified in the Phase 3 report matrix and handled by its existing
#: next-interval behaviour.
MANDATORY_POLICIES: tuple[JobPolicy, ...] = (
    JobPolicy(
        job_id="crawl_daily_games",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(0, 0),
        tier="daily_update",
        business_offset_days=-1,
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key="crawl_daily_games",
    ),
    JobPolicy(
        job_id="compute_standings",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(0, 30),
        tier="maintenance",
        business_offset_days=-1,
        depends_on=("crawl_daily_games",),
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key=None,
    ),
    JobPolicy(
        job_id="data_integrity_check",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(1, 45),
        tier="maintenance",
        business_offset_days=-1,
        depends_on=("crawl_daily_games",),
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key=None,
    ),
    JobPolicy(
        job_id="sync_rag_incremental",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(2, 0),
        tier="maintenance",
        business_offset_days=-1,
        depends_on=("crawl_daily_games",),
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key=None,
    ),
    JobPolicy(
        job_id="crawl_p0_non_game",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(6, 20),
        tier="maintenance",
        business_offset_days=0,
        depends_on=("crawl_daily_games",),
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key="crawl_p0_non_game_job",
    ),
    JobPolicy(
        job_id="crawl_p1p2_data",
        classification=RecoveryClassification.RECONCILE,
        slot_time=time(6, 45),
        tier="daily_update",
        business_offset_days=0,
        depends_on=("crawl_daily_games",),
        window=timedelta(hours=24),
        max_attempts=2,
        evidence_key="crawl_p1p2_data_job",
    ),
)

_POLICIES_BY_ID = {policy.job_id: policy for policy in MANDATORY_POLICIES}


def candidate_identities(now: datetime, policies: Iterable[JobPolicy] = MANDATORY_POLICIES) -> list[ExecutionIdentity]:
    """Return identities whose slot is due and still inside the recovery window.

    A slot becomes a candidate only once its scheduled instant has passed.
    Identities stay candidates for one additional window-length after expiry
    so ``classify`` can surface them as MANUAL_REQUIRED in routine planning
    (a scheduler outage longer than the window must not make missed work
    silently vanish from the report); beyond that grace they drop out.
    """
    identities: list[ExecutionIdentity] = []
    for policy in policies:
        for delta_days in (1, 0):
            slot_date = now.date() - timedelta(days=delta_days)
            slot_dt = policy.slot_datetime(slot_date)
            if slot_dt <= now < slot_dt + policy.window * 2:
                identities.append(
                    ExecutionIdentity(
                        job_id=policy.job_id,
                        business_date=policy.business_date_for(slot_date),
                        logical_slot=slot_dt,
                    )
                )
    return identities


@dataclass(frozen=True)
class Evidence:
    """One provider's positive observation about an identity."""

    status: EvidenceStatus
    detail: str = ""


class EvidenceProvider(Protocol):
    """Source of completion evidence for execution identities."""

    def evidence_for(self, identity: ExecutionIdentity, policy: JobPolicy) -> Evidence:
        """Return what was positively observed for ``identity``."""


class RegistryEvidenceProvider:
    """Evidence from the job-registry snapshot summary plus the attempt ledger.

    ``summary`` is the ``get_job_status_summary()`` shape: per registry key,
    ``status`` / ``run_date`` / ``dependencies``. Semantics:

    * no summary at all (provider built without one) -> UNKNOWN
    * policy without an evidence key -> UNKNOWN (the job never registers)
    * entry missing -> MISSING (the provider positively read a snapshot in
      which today's slot left no entry)
    * entry without ``run_date`` (legacy snapshot) -> UNKNOWN, never completed
    * entry ``run_date`` is the slot's calendar date and status is
      SUCCESS/WARNING -> COMPLETED; RUNNING -> RUNNING; FAILURE/SKIPPED ->
      MISSING (ran, but did not complete -- eligible for bounded recovery)
    * entry ``run_date`` is any other date -> MISSING for this identity
      (previous-day success is not today's completion: Phase 1 rule)
    * identity completed via the reconciliation ledger -> COMPLETED
    """

    def __init__(
        self, summary: Mapping[str, Mapping[str, object]] | None, ledger_completed: Iterable[str] = ()
    ) -> None:
        """Store the snapshot summary and ledger-completed identity keys."""
        self._summary = summary
        self._ledger_completed = frozenset(ledger_completed)

    def refresh(self) -> None:
        """Re-read the live registry summary.

        ``get_job_status_summary()`` builds a fresh dict per call, so a
        provider holding one snapshot would miss the completion entry a
        recovery runner just recorded through its own registration path.
        """
        self._summary = _registry_summary()

    def evidence_for(self, identity: ExecutionIdentity, policy: JobPolicy) -> Evidence:  # noqa: PLR0911 - one return per evidence branch is the readable shape here
        """Return the registry evidence for ``identity`` under ``policy``."""
        if identity.key in self._ledger_completed:
            return Evidence(EvidenceStatus.COMPLETED, "completed via reconciliation ledger")
        if self._summary is None:
            return Evidence(EvidenceStatus.UNKNOWN, "no registry snapshot available")
        if policy.evidence_key is None:
            return Evidence(EvidenceStatus.UNKNOWN, "job does not register completion evidence")
        entry = self._summary.get(policy.evidence_key)
        if entry is None:
            return Evidence(EvidenceStatus.MISSING, "no registry entry for evidence key")
        run_date = entry.get("run_date")
        if not run_date:
            return Evidence(EvidenceStatus.UNKNOWN, "legacy registry entry without run_date")
        if str(run_date) != identity.logical_slot.date().isoformat():
            return Evidence(EvidenceStatus.MISSING, f"evidence recorded on {run_date}, not this slot")
        status = str(entry.get("status", "")).lower()
        if status in ("success", "warning"):
            return Evidence(EvidenceStatus.COMPLETED, f"registry status={status}")
        if status == "running":
            return Evidence(EvidenceStatus.RUNNING, "registry status=running")
        return Evidence(EvidenceStatus.MISSING, f"registry status={status or 'unknown'}")


@dataclass(frozen=True)
class Decision:
    """Planner verdict for one identity, with the reason attached."""

    identity: ExecutionIdentity
    status: DecisionStatus
    reason: str = ""


def classify(  # noqa: PLR0911 - one return per verdict branch is the readable shape here
    identity: ExecutionIdentity,
    evidence: Evidence,
    *,
    now: datetime,
    attempts: int = 0,
    dependency_statuses: Mapping[str, DecisionStatus] | None = None,
) -> Decision:
    """Classify one identity. Pure: no I/O, no clock reads beyond ``now``.

    Order matters and is the safety contract: NOT_DUE first (the future
    cannot be recovered), then positive evidence states (a late completion
    is a completion, even past the window), then window expiry for missing
    work, then the retry budget for genuinely missing work whose
    dependencies are satisfied.
    """
    policy = _POLICIES_BY_ID[identity.job_id]
    if now < identity.logical_slot:
        return Decision(identity, DecisionStatus.NOT_DUE, "slot has not occurred yet")
    if evidence.status is EvidenceStatus.COMPLETED:
        return Decision(identity, DecisionStatus.COMPLETED, evidence.detail)
    if evidence.status is EvidenceStatus.RUNNING:
        return Decision(identity, DecisionStatus.RUNNING, evidence.detail)
    if evidence.status is EvidenceStatus.UNKNOWN:
        return Decision(identity, DecisionStatus.UNKNOWN, evidence.detail)
    # Evidence is MISSING from here.
    if now >= identity.logical_slot + policy.window:
        return Decision(identity, DecisionStatus.MANUAL_REQUIRED, "recovery window expired")
    if attempts >= policy.max_attempts:
        return Decision(
            identity,
            DecisionStatus.RETRY_EXHAUSTED,
            f"attempt budget spent ({attempts}/{policy.max_attempts})",
        )
    for dep_id, dep_status in (dependency_statuses or {}).items():
        if dep_status is not DecisionStatus.COMPLETED:
            return Decision(identity, DecisionStatus.BLOCKED, f"dependency {dep_id} is {dep_status.value}")
    return Decision(identity, DecisionStatus.RETRY_ELIGIBLE, evidence.detail or "no completion evidence")


def plan(
    *,
    now: datetime,
    evidence_provider: EvidenceProvider,
    attempts: Mapping[str, int] | None = None,
    policies: Iterable[JobPolicy] = MANDATORY_POLICIES,
) -> list[Decision]:
    """Plan all currently-due mandatory identities, dependencies first.

    Dependencies are evaluated on the identity from the *same slot date*:
    a 06:45 job depends on that morning's 00:00 finalize identity, not on
    whatever completed yesterday.
    """
    attempts = attempts or {}
    identities = candidate_identities(now, policies)
    by_slot_date: dict[tuple[str, date], ExecutionIdentity] = {
        (identity.job_id, identity.logical_slot.date()): identity for identity in identities
    }
    decisions: dict[str, Decision] = {}

    def decide(identity: ExecutionIdentity) -> Decision:
        if identity.key in decisions:
            return decisions[identity.key]
        policy = _POLICIES_BY_ID[identity.job_id]
        dep_statuses: dict[str, DecisionStatus] = {}
        for dep_id in policy.depends_on:
            dep_identity = by_slot_date.get((dep_id, identity.logical_slot.date()))
            if dep_identity is None:
                dep_statuses[dep_id] = DecisionStatus.MISSING
                continue
            dep_policy = _POLICIES_BY_ID[dep_id]
            dep_evidence = evidence_provider.evidence_for(dep_identity, dep_policy)
            if dep_evidence.status is EvidenceStatus.COMPLETED:
                dep_statuses[dep_id] = DecisionStatus.COMPLETED
            elif dep_evidence.status is EvidenceStatus.RUNNING:
                dep_statuses[dep_id] = DecisionStatus.RUNNING
            elif dep_evidence.status is EvidenceStatus.UNKNOWN:
                dep_statuses[dep_id] = DecisionStatus.UNKNOWN
            else:
                dep_statuses[dep_id] = DecisionStatus.MISSING
        evidence = evidence_provider.evidence_for(identity, policy)
        decision = classify(
            identity,
            evidence,
            now=now,
            attempts=attempts.get(identity.key, 0),
            dependency_statuses=dep_statuses,
        )
        decisions[identity.key] = decision
        return decision

    return [decide(identity) for identity in identities]


@dataclass
class AttemptLedger:
    """Host-local JSON budget ledger (no DDL; same precedent as job_registry).

    Records attempts per identity key. It is a spend counter, not completion
    evidence: a recorded attempt never upgrades an identity to COMPLETED.
    """

    path: Path = field(default_factory=_state_file)
    data: dict[str, dict[str, object]] = field(default_factory=dict)
    #: True when an existing ledger file could not be read. A missing file is
    #: a normal first run; a corrupt/unreadable one must not silently reset
    #: the attempt budget to zero (that would grant unbounded retries).
    load_failed: bool = False

    def load(self) -> None:
        """Load the ledger file if present.

        Missing file reads as empty (first run). Any other read failure sets
        ``load_failed`` so the executor refuses to spend from an unknown
        budget instead of assuming zero attempts were spent.
        """
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            self.data = {}
            return
        except OSError, ValueError:
            logger.exception("Reconciliation attempt ledger unreadable: %s", self.path)
            self.data = {}
            self.load_failed = True
            return
        self.data = raw if isinstance(raw, dict) else {}
        if not isinstance(raw, dict):
            self.load_failed = True

    def save(self) -> None:
        """Persist the ledger, creating the parent directory."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, ensure_ascii=False, indent=1), encoding="utf-8")

    def attempts_for(self, key: str) -> int:
        """Return recorded attempts for ``key`` (0 when untracked)."""
        entry = self.data.get(key)
        if not isinstance(entry, dict):
            return 0
        value = entry.get("attempts", 0)
        return int(value) if isinstance(value, int) else 0

    def record_attempt(self, key: str, *, result: str, now: datetime) -> int:
        """Increment and persist the attempt count for ``key``; return it."""
        entry = self.data.get(key)
        if not isinstance(entry, dict):
            entry = {"attempts": 0}
            self.data[key] = entry
        entry["attempts"] = int(entry.get("attempts", 0)) + 1
        entry["last_result"] = result
        entry["last_attempt_at"] = now.isoformat()
        self.save()
        return int(entry["attempts"])

    def set_result(self, key: str, *, result: str) -> None:
        """Update the last outcome for ``key`` without spending another attempt."""
        entry = self.data.get(key)
        if isinstance(entry, dict):
            entry["last_result"] = result
            self.save()

    def attempts_map(self) -> dict[str, int]:
        """Return ``{key: attempts}`` for every tracked identity."""
        return {key: self.attempts_for(key) for key in self.data}

    def completed_keys(self) -> set[str]:
        """Return identity keys whose last recorded attempt succeeded."""
        return {
            key for key, entry in self.data.items() if isinstance(entry, dict) and entry.get("last_result") == "success"
        }


@dataclass(frozen=True)
class ExecutionOutcome:
    """Result of one executor pass over a decision."""

    identity: ExecutionIdentity
    ran: bool
    result: str
    detail: str = ""


def execute_decision(  # noqa: PLR0911, PLR0913 - keyword-only collaborators; one return per outcome branch
    decision: Decision,
    *,
    runners: Mapping[str, Callable[[], object]],
    evidence_provider: EvidenceProvider,
    ledger: AttemptLedger,
    now: datetime,
    lock_probe: Callable[[str], AbstractContextManager[object]] | None = None,
) -> ExecutionOutcome:
    """Execute one RETRY_ELIGIBLE decision through its existing job function.

    Safety shape:

    * Only ``RETRY_ELIGIBLE`` decisions run anything.
    * Evidence is re-checked immediately before running; an identity that
      completed (or started) in the meantime is not run again.
    * The tier lock is *probed*, not held, while the runner executes: every
      scheduled job acquires its own tier lock internally, so holding it
      here would deadlock against that internal 60s timeout. The probe only
      serializes recovery attempts against each other at this instant; the
      runner's internal lock is the real mutual exclusion, and every
      RECONCILE-classified job body is idempotent.
    * The attempt is recorded before the runner starts, so a crash mid-run
      still spends budget (at-least-once attempts, bounded).
    """
    identity = decision.identity
    policy = _POLICIES_BY_ID[identity.job_id]
    if decision.status is not DecisionStatus.RETRY_ELIGIBLE:
        return ExecutionOutcome(identity, ran=False, result="skipped", detail=decision.status.value)
    runner = runners.get(identity.job_id)
    if runner is None:
        return ExecutionOutcome(identity, ran=False, result="manual_required", detail="no runner registered")
    if ledger.load_failed:
        return ExecutionOutcome(
            identity, ran=False, result="manual_required", detail="attempt ledger unreadable; budget unknown"
        )

    # The probe serializes only the check-and-record segment. It is released
    # *before* the runner runs: the runner acquires the tier lock internally,
    # and ForceProcessLock is not re-entrant for the holding thread, so
    # holding the probe across runner() would make every recovery skip on a
    # self-inflicted lock timeout.
    probe: AbstractContextManager[object] = lock_probe(policy.tier) if lock_probe is not None else _null_probe()
    with probe:
        # Re-read before judging: the provider's snapshot may predate a
        # completion recorded moments ago by the normal scheduled run.
        if isinstance(evidence_provider, RegistryEvidenceProvider):
            evidence_provider.refresh()
        fresh = evidence_provider.evidence_for(identity, policy)
        if fresh.status is EvidenceStatus.COMPLETED:
            return ExecutionOutcome(identity, ran=False, result="already_completed", detail=fresh.detail)
        if fresh.status is EvidenceStatus.RUNNING:
            return ExecutionOutcome(identity, ran=False, result="already_running", detail=fresh.detail)
        if fresh.status is EvidenceStatus.UNKNOWN:
            return ExecutionOutcome(identity, ran=False, result="unknown_evidence", detail=fresh.detail)
        ledger.record_attempt(identity.key, result="started", now=now)

    return _run_and_record_outcome(identity, policy, runner, evidence_provider, ledger)


def _run_and_record_outcome(
    identity: ExecutionIdentity,
    policy: JobPolicy,
    runner: Callable[[], object],
    evidence_provider: EvidenceProvider,
    ledger: AttemptLedger,
) -> ExecutionOutcome:
    """Run the job once and settle its outcome into ledger + metrics.

    Any runner exception spends exactly the one attempt already recorded by
    the caller; success is proven only by a completed evidence re-read.
    """
    try:
        runner()
    except Exception as exc:
        logger.exception("Recovery runner for %s failed; attempt spent", identity.key)
        ledger.set_result(identity.key, result="failed")
        KBO_RECOVERY_ATTEMPTS_TOTAL.labels(job_id=identity.job_id, result="failed").inc()
        return ExecutionOutcome(identity, ran=True, result="failed", detail=str(exc))
    # The runner records its own registry outcome; a completed re-read is
    # the success signal. Anything else means the attempt did not land
    # (e.g. the runner itself skipped on lock contention). Refresh first:
    # the provider's snapshot predates the runner's registration.
    if isinstance(evidence_provider, RegistryEvidenceProvider):
        evidence_provider.refresh()
    after = evidence_provider.evidence_for(identity, policy)
    if after.status is EvidenceStatus.COMPLETED:
        ledger.set_result(identity.key, result="success")
        KBO_RECOVERY_ATTEMPTS_TOTAL.labels(job_id=identity.job_id, result="success").inc()
        return ExecutionOutcome(identity, ran=True, result="success", detail=after.detail)
    ledger.set_result(identity.key, result="not_completed")
    KBO_RECOVERY_ATTEMPTS_TOTAL.labels(job_id=identity.job_id, result="not_completed").inc()
    return ExecutionOutcome(identity, ran=True, result="not_completed", detail=after.detail)


def default_runners() -> dict[str, Callable[[], object]]:
    """Return runners for RECONCILE policies, importing jobs lazily.

    Lazy because ``jobs.daily`` imports this module's shadow hook; a
    module-level import here would be circular.
    """
    from src.scheduler.jobs.daily import crawl_daily_games, crawl_p0_non_game_job, crawl_p1p2_data_job
    from src.scheduler.jobs.maintenance import (
        compute_standings_job,
        data_integrity_check_job,
        sync_rag_incremental_job,
    )

    return {
        "crawl_daily_games": crawl_daily_games,
        "compute_standings": compute_standings_job,
        "data_integrity_check": data_integrity_check_job,
        "sync_rag_incremental": sync_rag_incremental_job,
        "crawl_p0_non_game": crawl_p0_non_game_job,
        "crawl_p1p2_data": crawl_p1p2_data_job,
    }


@contextmanager
def _null_probe() -> Iterator[None]:
    """No-op probe used when the caller supplies no lock probe."""
    yield


@contextmanager
def _default_lock_probe(tier: str) -> Iterator[None]:
    """Probe-acquire a tier lock non-blocking, solely to serialize attempts.

    Released before the runner executes (see ``execute_decision``); the
    runner's internal ``_scheduler_job_lock`` is the real exclusion. Yields
    unconditionally: contention at probe time is a soft signal, and the
    runner's own guarded lock acquisition decides the outcome.
    """
    from src.scheduler.locks import DAILY_LOCK, LIVE_LOCK, MAINTENANCE_LOCK

    lock = {"daily_update": DAILY_LOCK, "maintenance": MAINTENANCE_LOCK, "live_refresh": LIVE_LOCK}.get(
        tier, MAINTENANCE_LOCK
    )
    acquired = lock.acquire(blocking=False)
    try:
        yield
    finally:
        if acquired:
            lock.release()


def _registry_summary() -> Mapping[str, Mapping[str, object]] | None:
    """Return the live job-registry summary, or None when unavailable."""
    try:
        from src.scheduler.jobs.daily import get_job_status_summary

        return get_job_status_summary()
    except Exception:  # evidence unavailable must read UNKNOWN, never crash the host job
        logger.exception("Reconciliation evidence unavailable: job registry unreadable")
        return None


def run_shadow_observation(
    *, now: datetime | None = None, runners: Mapping[str, Callable[[], object]] | None = None
) -> list[Decision]:
    """Run one reconciliation pass in the configured mode. Returns decisions.

    DISABLED (default): no-op, returns [] -- the host job behaves exactly as
    before this subsystem existed. OBSERVE: plan + metrics + log only.
    LIMITED: additionally execute RETRY_ELIGIBLE decisions, bounded by
    ``RECONCILIATION_MAX_PER_TICK`` (default 1).
    """
    mode = reconciliation_mode()
    if mode == "disabled":
        return []
    current = now or datetime.now(KST)
    ledger = AttemptLedger()
    ledger.load()
    if ledger.load_failed:
        logger.warning(
            "Reconciliation attempt ledger unreadable (%s); attempts unknown, executor will refuse to run",
            ledger.path,
        )
    provider = RegistryEvidenceProvider(_registry_summary(), ledger.completed_keys())
    decisions = plan(now=current, evidence_provider=provider, attempts=ledger.attempts_map())

    missing = [d for d in decisions if d.status in (DecisionStatus.MISSING, DecisionStatus.RETRY_ELIGIBLE)]
    for policy in MANDATORY_POLICIES:
        count = sum(1 for d in missing if d.identity.job_id == policy.job_id)
        KBO_RECONCILIATION_MISSING_MANDATORY.labels(job_id=policy.job_id).set(float(count))
        unknown_count = sum(
            1 for d in decisions if d.identity.job_id == policy.job_id and d.status is DecisionStatus.UNKNOWN
        )
        KBO_RECONCILIATION_UNKNOWN_MANDATORY.labels(job_id=policy.job_id).set(float(unknown_count))
    if missing:
        oldest = min(d.identity.logical_slot for d in missing)
        KBO_RECONCILIATION_OLDEST_MISSING_AGE_SECONDS.set((current - oldest).total_seconds())
    else:
        KBO_RECONCILIATION_OLDEST_MISSING_AGE_SECONDS.set(0.0)

    for decision in decisions:
        logger.info(
            "reconciliation[%s] %s business=%s slot=%s -> %s (%s)",
            mode,
            decision.identity.job_id,
            decision.identity.business_date.isoformat(),
            decision.identity.logical_slot.isoformat(),
            decision.status.value,
            decision.reason,
        )

    if mode == "limited":
        limit = max(0, int(os.getenv(RECONCILIATION_MAX_PER_TICK_ENV, "1") or "1"))
        active_runners = runners or default_runners()
        executed = 0
        for decision in decisions:
            if executed >= limit:
                break
            if decision.status is not DecisionStatus.RETRY_ELIGIBLE:
                continue
            outcome = execute_decision(
                decision,
                runners=active_runners,
                evidence_provider=provider,
                ledger=ledger,
                now=current,
                lock_probe=_default_lock_probe,
            )
            executed += 1
            logger.info(
                "reconciliation recovery %s -> %s (%s)",
                decision.identity.key,
                outcome.result,
                outcome.detail,
            )
        KBO_RECONCILIATION_RUNS_TOTAL.labels(mode=mode, result="limited").inc()
    else:
        KBO_RECONCILIATION_RUNS_TOTAL.labels(mode=mode, result="observed").inc()
    return decisions
