"""Phase 3 reconciliation: planner purity, evidence rules, executor safety.

The planner is a pure function over injected evidence; these tests pin the
eight contract rules from the Phase 3 spec (not-due is never recovered,
yesterday's success never completes today, RUNNING is never duplicated,
unreadable evidence is UNKNOWN never MISSING/COMPLETED, blocked deps hold,
legacy no-run_date evidence never completes, budgets bind, expired windows
go manual) plus the executor's nested-lock and idempotence guards.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta

import pytest

from src.scheduler import reconciliation
from src.scheduler.config import KST
from src.scheduler.reconciliation import (
    AttemptLedger,
    Decision,
    DecisionStatus,
    Evidence,
    EvidenceStatus,
    RegistryEvidenceProvider,
    candidate_identities,
    classify,
    execute_decision,
    plan,
    run_shadow_observation,
)

NOW = datetime(2026, 12, 7, 7, 5, tzinfo=KST)
TODAY = date(2026, 12, 7)
YESTERDAY = date(2026, 12, 6)


def _identity(job_id: str, slot_date: date = TODAY):
    for identity in candidate_identities(NOW):
        if identity.job_id == job_id and identity.logical_slot.date() == slot_date:
            return identity
    msg = f"no candidate identity for {job_id} on {slot_date}"
    raise AssertionError(msg)


def _summary(**entries: tuple[str, str]) -> dict[str, dict[str, str]]:
    """Build a registry summary: {key: (status, run_date)}."""
    return {key: {"status": status, "run_date": run_date} for key, (status, run_date) in entries.items()}


def _plan_with(summary):
    provider = RegistryEvidenceProvider(summary)
    return {d.identity.job_id: d for d in plan(now=NOW, evidence_provider=provider)}


class TestPlannerEvidenceRules:
    def test_completed_today(self) -> None:
        decisions = _plan_with(_summary(crawl_daily_games=("success", TODAY.isoformat())))
        decision = decisions["crawl_daily_games"]
        assert decision.status is DecisionStatus.COMPLETED
        assert decision.identity.business_date == YESTERDAY

    def test_yesterdays_success_does_not_complete_today(self) -> None:
        decisions = _plan_with(_summary(crawl_daily_games=("success", YESTERDAY.isoformat())))
        assert decisions["crawl_daily_games"].status is DecisionStatus.RETRY_ELIGIBLE

    def test_warning_counts_as_completed(self) -> None:
        decisions = _plan_with(_summary(crawl_daily_games=("warning", TODAY.isoformat())))
        assert decisions["crawl_daily_games"].status is DecisionStatus.COMPLETED

    def test_running_is_not_duplicated(self) -> None:
        decisions = _plan_with(_summary(crawl_daily_games=("running", TODAY.isoformat())))
        assert decisions["crawl_daily_games"].status is DecisionStatus.RUNNING

    def test_failed_today_is_retry_eligible(self) -> None:
        decisions = _plan_with(_summary(crawl_daily_games=("failure", TODAY.isoformat())))
        assert decisions["crawl_daily_games"].status is DecisionStatus.RETRY_ELIGIBLE

    def test_legacy_entry_without_run_date_is_unknown_not_completed(self) -> None:
        summary = {"crawl_daily_games": {"status": "success"}}
        decisions = _plan_with(summary)
        assert decisions["crawl_daily_games"].status is DecisionStatus.UNKNOWN

    def test_unavailable_snapshot_is_unknown(self) -> None:
        provider = RegistryEvidenceProvider(None)
        decisions = {d.identity.job_id: d for d in plan(now=NOW, evidence_provider=provider)}
        assert decisions["crawl_daily_games"].status is DecisionStatus.UNKNOWN

    def test_job_without_evidence_key_is_unknown_not_missing(self) -> None:
        decisions = _plan_with({})
        assert decisions["compute_standings"].status is DecisionStatus.UNKNOWN
        assert decisions["crawl_daily_games"].status is DecisionStatus.RETRY_ELIGIBLE

    def test_dependency_missing_blocks_dependent(self) -> None:
        decisions = _plan_with({})
        assert decisions["crawl_daily_games"].status is DecisionStatus.RETRY_ELIGIBLE
        assert decisions["crawl_p1p2_data"].status is DecisionStatus.BLOCKED

    def test_attempt_budget_exhaustion(self) -> None:
        provider = RegistryEvidenceProvider({})
        identity = _identity("crawl_daily_games")
        decisions = plan(now=NOW, evidence_provider=provider, attempts={identity.key: 2})
        decision = next(d for d in decisions if d.identity.job_id == "crawl_daily_games")
        assert decision.status is DecisionStatus.RETRY_EXHAUSTED

    def test_not_due_before_slot(self) -> None:
        identity = _identity("crawl_p1p2_data")
        early = datetime(2026, 12, 7, 5, 0, tzinfo=KST)
        decision = classify(identity, Evidence(EvidenceStatus.MISSING), now=early)
        assert decision.status is DecisionStatus.NOT_DUE

    def test_expired_window_is_manual_required(self) -> None:
        from src.scheduler.reconciliation import MANDATORY_POLICIES

        policy = next(p for p in MANDATORY_POLICIES if p.job_id == "crawl_daily_games")
        slot = policy.slot_datetime(date(2026, 12, 5))
        from src.scheduler.reconciliation import ExecutionIdentity

        identity = ExecutionIdentity(
            job_id="crawl_daily_games",
            business_date=date(2026, 12, 4),
            logical_slot=slot,
        )
        decision = classify(identity, Evidence(EvidenceStatus.MISSING), now=NOW)
        assert decision.status is DecisionStatus.MANUAL_REQUIRED

    def test_ledger_completion_counts(self) -> None:
        identity = _identity("crawl_daily_games")
        provider = RegistryEvidenceProvider({}, ledger_completed={identity.key})
        decisions = {d.identity.job_id: d for d in plan(now=NOW, evidence_provider=provider)}
        assert decisions["crawl_daily_games"].status is DecisionStatus.COMPLETED


class _StubProvider:
    """Evidence provider returning queued statuses per call."""

    def __init__(self, statuses: list[EvidenceStatus]) -> None:
        self._queue = list(statuses)
        self.calls = 0

    def evidence_for(self, identity, policy) -> Evidence:
        self.calls += 1
        status = self._queue.pop(0) if self._queue else EvidenceStatus.MISSING
        return Evidence(status, "stub")


class TestExecutor:
    def _decision(self) -> Decision:
        return Decision(_identity("crawl_daily_games"), DecisionStatus.RETRY_ELIGIBLE, "test")

    def test_runner_runs_without_probe_lock_held(self, tmp_path) -> None:
        """The nested-lock trap: probe must be released before runner() runs,
        because the job acquires the same tier lock internally.
        """
        held: list[bool] = []
        held_now = {"value": False}

        @contextmanager
        def probe(_tier: str) -> Iterator[None]:
            held_now["value"] = True
            try:
                yield
            finally:
                held_now["value"] = False

        def runner() -> None:
            held.append(held_now["value"])

        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        provider = _StubProvider([EvidenceStatus.MISSING, EvidenceStatus.COMPLETED])
        outcome = execute_decision(
            self._decision(),
            runners={"crawl_daily_games": runner},
            evidence_provider=provider,
            ledger=ledger,
            now=NOW,
            lock_probe=probe,
        )

        assert outcome.result == "success"
        assert held == [False]
        assert ledger.attempts_for(self._decision().identity.key) == 1
        assert ledger.completed_keys() == {self._decision().identity.key}

    def test_already_completed_on_recheck_skips_runner(self, tmp_path) -> None:
        called: list[bool] = []
        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        provider = _StubProvider([EvidenceStatus.COMPLETED])
        outcome = execute_decision(
            self._decision(),
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=provider,
            ledger=ledger,
            now=NOW,
        )
        assert outcome.result == "already_completed"
        assert called == []
        assert ledger.attempts_for(self._decision().identity.key) == 0

    def test_runner_failure_spends_one_attempt(self, tmp_path) -> None:
        def boom() -> None:
            raise RuntimeError("downstream died")

        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        provider = _StubProvider([EvidenceStatus.MISSING])
        outcome = execute_decision(
            self._decision(),
            runners={"crawl_daily_games": boom},
            evidence_provider=provider,
            ledger=ledger,
            now=NOW,
        )
        assert outcome.result == "failed"
        assert ledger.attempts_for(self._decision().identity.key) == 1
        assert ledger.completed_keys() == set()

    def test_non_eligible_decisions_never_run(self, tmp_path) -> None:
        called: list[bool] = []
        decision = Decision(_identity("crawl_daily_games"), DecisionStatus.BLOCKED, "dep")
        outcome = execute_decision(
            decision,
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=NOW,
        )
        assert outcome.ran is False
        assert called == []


class TestShadowModes:
    def test_disabled_is_noop(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("RECONCILIATION_MODE", "disabled")
        assert run_shadow_observation(now=NOW) == []

    def test_observe_never_executes(self, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        monkeypatch.setenv("RECONCILIATION_MODE", "observe")
        monkeypatch.setenv("RECONCILIATION_STATE_FILE", str(tmp_path / "ledger.json"))
        monkeypatch.setattr(reconciliation, "_registry_summary", dict)
        called: list[bool] = []

        decisions = run_shadow_observation(
            now=NOW,
            runners={"crawl_daily_games": lambda: called.append(True)},
        )

        assert called == []
        by_job = {d.identity.job_id: d.status for d in decisions}
        assert by_job["crawl_daily_games"] is DecisionStatus.RETRY_ELIGIBLE

    def test_limited_executes_eligible_once(self, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        monkeypatch.setenv("RECONCILIATION_MODE", "limited")
        monkeypatch.setenv("RECONCILIATION_STATE_FILE", str(tmp_path / "ledger.json"))
        summary: dict[str, dict[str, str]] = {}
        monkeypatch.setattr(reconciliation, "_registry_summary", lambda: summary)
        calls: list[str] = []

        def runner() -> None:
            calls.append("daily")
            summary["crawl_daily_games"] = {"status": "success", "run_date": TODAY.isoformat()}

        decisions = run_shadow_observation(now=NOW, runners={"crawl_daily_games": runner})

        assert calls == ["daily"]
        assert any(d.identity.job_id == "crawl_daily_games" for d in decisions)
        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        ledger.load()
        assert ledger.attempts_for(_identity("crawl_daily_games").key) == 1
        assert ledger.completed_keys() == {_identity("crawl_daily_games").key}
