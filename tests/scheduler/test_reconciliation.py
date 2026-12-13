"""Phase 3 reconciliation: planner purity, evidence rules, executor safety.

The planner is a pure function over injected evidence; these tests pin the
eight contract rules from the Phase 3 spec (not-due is never recovered,
yesterday's success never completes today, RUNNING is never duplicated,
unreadable evidence is UNKNOWN never MISSING/COMPLETED, blocked deps hold,
legacy no-run_date evidence never completes, budgets bind, expired windows
go manual) plus the executor's nested-lock and idempotence guards.
"""

from __future__ import annotations

import json
import time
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
        decision = next(
            d for d in decisions if d.identity.job_id == "crawl_daily_games" and d.identity.logical_slot.date() == TODAY
        )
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

    def test_claim_held_across_runner_execution(self, tmp_path) -> None:
        """The recovery claim (dedicated lock, not a tier lock) is held across
        the runner so concurrent executors cannot both spend budget; the
        runner's own internal tier lock is a different lock and stays free.
        """
        held: list[bool] = []
        held_now = {"value": False}

        @contextmanager
        def probe(_tier: str) -> Iterator[bool]:
            held_now["value"] = True
            try:
                yield True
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
        assert held == [True]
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


class TestSch031Findings:
    """Independent-verification fixes: corrupt ledger, expired surfacing, refresh, isolation."""

    def test_corrupt_ledger_blocks_execution_and_preserves_file(self, tmp_path) -> None:
        path = tmp_path / "ledger.json"
        path.write_text("{not json", encoding="utf-8")
        ledger = AttemptLedger(path=path)
        ledger.load()
        assert ledger.load_failed is True

        called: list[bool] = []
        decision = Decision(_identity("crawl_daily_games"), DecisionStatus.RETRY_ELIGIBLE, "test")
        outcome = execute_decision(
            decision,
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=RegistryEvidenceProvider({}),
            ledger=ledger,
            now=NOW,
        )

        assert outcome.result == "manual_required"
        assert called == []
        assert path.read_text(encoding="utf-8") == "{not json"

    def test_missing_ledger_file_is_not_a_failure(self, tmp_path) -> None:
        ledger = AttemptLedger(path=tmp_path / "absent.json")
        ledger.load()
        assert ledger.load_failed is False
        assert ledger.attempts_for("anything") == 0

    def test_expired_identity_surfaces_as_manual_required(self) -> None:
        provider = RegistryEvidenceProvider({})
        later = datetime(2026, 12, 8, 7, 5, tzinfo=KST)
        decisions = plan(now=later, evidence_provider=provider)
        # The 2026-12-07 00:00 slot expired at 2026-12-08 00:00 but stays
        # visible inside the grace window instead of silently vanishing.
        expired = [d for d in decisions if d.status is DecisionStatus.MANUAL_REQUIRED]
        assert expired
        assert all(d.identity.logical_slot.date() == date(2026, 12, 7) for d in expired)

    def test_late_completion_beats_expiry(self) -> None:
        from src.scheduler.reconciliation import ExecutionIdentity, MANDATORY_POLICIES

        policy = next(p for p in MANDATORY_POLICIES if p.job_id == "crawl_daily_games")
        identity = ExecutionIdentity(
            job_id="crawl_daily_games",
            business_date=date(2026, 12, 6),
            logical_slot=policy.slot_datetime(date(2026, 12, 7)),
        )
        decision = classify(
            identity,
            Evidence(EvidenceStatus.COMPLETED, "late but done"),
            now=datetime(2026, 12, 8, 7, 5, tzinfo=KST),
        )
        assert decision.status is DecisionStatus.COMPLETED

    def test_recheck_refreshes_registry_snapshot(self, tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
        """A completion recorded after planning must be seen at re-check time."""
        fresh_summary = _summary(crawl_daily_games=("success", TODAY.isoformat()))
        monkeypatch.setattr(reconciliation, "_registry_summary", lambda: fresh_summary)
        provider = RegistryEvidenceProvider({})  # stale: planned as missing
        called: list[bool] = []
        decision = Decision(_identity("crawl_daily_games"), DecisionStatus.RETRY_ELIGIBLE, "test")
        outcome = execute_decision(
            decision,
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=provider,
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=NOW,
        )
        assert outcome.result == "already_completed"
        assert called == []

    def test_unexpected_runner_exception_spends_one_attempt(self, tmp_path) -> None:
        def boom() -> None:
            raise AttributeError("programmer error, not a scheduler exception")

        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        decision = Decision(_identity("crawl_daily_games"), DecisionStatus.RETRY_ELIGIBLE, "test")
        outcome = execute_decision(
            decision,
            runners={"crawl_daily_games": boom},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=ledger,
            now=NOW,
        )
        assert outcome.result == "failed"
        assert ledger.attempts_for(decision.identity.key) == 1

    def test_observe_performs_no_database_reachability_probe(self, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        """OBSERVE judges from in-memory registry + ledger file only."""
        from src.scheduler import locks

        def _boom(**_kw: object) -> bool:
            raise AssertionError("database_reachable must not be called in observe mode")

        monkeypatch.setattr(locks, "database_reachable", _boom)
        monkeypatch.setenv("RECONCILIATION_MODE", "observe")
        monkeypatch.setenv("RECONCILIATION_STATE_FILE", str(tmp_path / "ledger.json"))
        monkeypatch.setattr(reconciliation, "_registry_summary", dict)

        decisions = run_shadow_observation(now=NOW)
        assert decisions  # judged from memory, no DB touch


class TestProcessKillDuringRecovery:
    def test_attempt_is_spent_when_runner_is_killed(self, tmp_path) -> None:
        """os._exit inside the runner: the pre-recorded attempt survives."""
        import subprocess
        import sys
        from pathlib import Path

        ledger_path = tmp_path / "ledger.json"
        repo_root = Path(__file__).resolve().parents[2]
        code = (
            "import os\n"
            "from datetime import datetime\n"
            "from src.scheduler.config import KST\n"
            "from src.scheduler.reconciliation import (\n"
            "    AttemptLedger, Decision, DecisionStatus, Evidence, EvidenceStatus,\n"
            "    candidate_identities, execute_decision,\n"
            ")\n"
            "now = datetime(2026, 12, 7, 7, 5, tzinfo=KST)\n"
            "identity = next(i for i in candidate_identities(now) if i.job_id == 'crawl_daily_games' and i.logical_slot.date().isoformat() == '2026-12-07')\n"
            "class P:\n"
            "    def evidence_for(self, _i, _p):\n"
            "        return Evidence(EvidenceStatus.MISSING, 'stub')\n"
            "def boom():\n"
            "    os._exit(9)\n"
            f"ledger = AttemptLedger(path=__import__('pathlib').Path({str(ledger_path)!r}))\n"
            "execute_decision(Decision(identity, DecisionStatus.RETRY_ELIGIBLE, 'test'),\n"
            "    runners={'crawl_daily_games': boom}, evidence_provider=P(), ledger=ledger, now=now)\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 9

        ledger = AttemptLedger(path=ledger_path)
        ledger.load()
        assert ledger.load_failed is False
        assert ledger.attempts_for(f"crawl_daily_games|{YESTERDAY.isoformat()}|{TODAY.isoformat()}") == 1
        assert ledger.completed_keys() == set()


class TestMetricsExposition:
    def test_phase3_and_lock_wait_metrics_expose_with_low_cardinality(self) -> None:
        import subprocess
        import sys
        from pathlib import Path

        repo_root = Path(__file__).resolve().parents[2]
        code = (
            "from prometheus_client import REGISTRY\n"
            "from src.utils.metrics import KBO_SCHEDULER_LOCK_WAIT_SECONDS\n"
            "import src.scheduler.reconciliation  # noqa: F401\n"
            "KBO_SCHEDULER_LOCK_WAIT_SECONDS.labels(lock='maintenance').observe(0.25)\n"
            "fams = {m.name: m.type for m in REGISTRY.collect()}\n"
            "import json; print(json.dumps({k: fams[k] for k in sorted(fams) if 'reconcil' in k or 'lock_wait' in k or 'recovery' in k}))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        import json

        families = json.loads(proc.stdout.strip().splitlines()[-1])
        # prometheus_client strips the _total suffix from counter family names.
        assert families["kbo_reconciliation_runs"] == "counter"
        assert families["kbo_reconciliation_missing_mandatory"] == "gauge"
        assert families["kbo_reconciliation_unknown_mandatory"] == "gauge"
        assert families["kbo_reconciliation_oldest_missing_age_seconds"] == "gauge"
        assert families["kbo_recovery_attempts"] == "counter"
        assert families["kbo_scheduler_lock_wait_seconds"] == "histogram"


class TestProcessClaimRace:
    """The recovery claim is a file/advisory lock, not a thread lock.

    The in-process race test injects its own probe, so it proves the executor
    honours a busy claim but not that the *default* claim actually excludes a
    second OS process. Gate B needs the latter: two executors in different
    processes racing one identity must not both spend budget.
    """

    def _claim_program(
        self,
        ledger_path: str,
        *,
        block_seconds: float,
        print_result: bool,
    ) -> str:
        return (
            "import json, sys, time\n"
            "from pathlib import Path\n"
            "from src.scheduler.config import KST\n"
            "from src.scheduler.reconciliation import (\n"
            "    AttemptLedger, Decision, DecisionStatus, Evidence, EvidenceStatus,\n"
            "    candidate_identities, execute_decision,\n"
            ")\n"
            "from datetime import datetime\n"
            "now = datetime(2026, 12, 7, 7, 5, tzinfo=KST)\n"
            "identity = next(i for i in candidate_identities(now) "
            "if i.job_id == 'crawl_daily_games' and i.logical_slot.date().isoformat() == '2026-12-07')\n"
            "class P:\n"
            "    def evidence_for(self, _i, _p):\n"
            "        return Evidence(EvidenceStatus.MISSING, 'stub')\n"
            f"def runner():\n    time.sleep({block_seconds})\n"
            f"ledger = AttemptLedger(path=Path({ledger_path!r}))\n"
            "outcome = execute_decision(\n"
            "    Decision(identity, DecisionStatus.RETRY_ELIGIBLE, 'test'),\n"
            "    runners={'crawl_daily_games': runner}, evidence_provider=P(), ledger=ledger, now=now)\n"
            + ("print(json.dumps({'result': outcome.result, 'ran': outcome.ran}))\n" if print_result else "")
        )

    def test_second_process_is_refused_while_first_holds_the_claim(self, tmp_path) -> None:
        import subprocess
        import sys
        from pathlib import Path

        ledger_path = tmp_path / "ledger.json"
        repo_root = Path(__file__).resolve().parents[2]
        holder_code = self._claim_program(str(ledger_path), block_seconds=8.0, print_result=True)
        contender_code = self._claim_program(str(ledger_path), block_seconds=0.0, print_result=True)

        holder = subprocess.Popen(
            [sys.executable, "-c", holder_code],
            cwd=repo_root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            # Wait until the holder has actually entered its runner: the
            # attempt is recorded before the runner starts, so the ledger
            # appearing is the synchronization point.
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if ledger_path.exists():
                    break
                if holder.poll() is not None:
                    break
                time.sleep(0.1)
            assert ledger_path.exists(), "holder never recorded its attempt"

            contender = subprocess.run(
                [sys.executable, "-c", contender_code],
                cwd=repo_root,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            assert contender.returncode == 0, contender.stderr
            payload = json.loads(contender.stdout.strip().splitlines()[-1])
            assert payload == {"result": "claim_busy", "ran": False}

            # Kill the holder mid-run. Its pre-recorded attempt must survive,
            # and a fresh process must then be able to acquire the claim and
            # spend the *second* budget unit on top of the first rather than
            # overwriting the ledger back to 1.
            holder.kill()
            holder.wait(timeout=10)

            retry = subprocess.run(
                [sys.executable, "-c", contender_code],
                cwd=repo_root,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            assert retry.returncode == 0, retry.stderr
            retry_payload = json.loads(retry.stdout.strip().splitlines()[-1])
            assert retry_payload["ran"] is True
        finally:
            if holder.poll() is None:
                holder.kill()
                holder.wait(timeout=10)

        ledger = AttemptLedger(path=ledger_path)
        ledger.load()
        assert ledger.load_failed is False
        key = "crawl_daily_games|2026-12-06|2026-12-07"
        assert ledger.attempts_for(key) == 2


class TestHardeningR1toR7:
    """SCH-03.1 hardening: claim race, business-date, ledger durability, config."""

    def _eligible(self, job_id: str = "crawl_daily_games", slot_date: date = TODAY) -> Decision:
        return Decision(_identity(job_id, slot_date), DecisionStatus.RETRY_ELIGIBLE, "test")

    def test_failed_claim_spends_no_budget(self, tmp_path) -> None:
        @contextmanager
        def busy(_tier: str) -> Iterator[bool]:
            yield False

        called: list[bool] = []
        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        outcome = execute_decision(
            self._eligible(),
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=ledger,
            now=NOW,
            lock_probe=busy,
        )
        assert outcome.result == "claim_busy"
        assert called == []
        assert ledger.attempts_for(self._eligible().identity.key) == 0

    def test_concurrent_executor_cannot_double_spend_budget(self, tmp_path) -> None:
        import threading

        claim = threading.Lock()

        @contextmanager
        def probe(_tier: str) -> Iterator[bool]:
            acquired = claim.acquire(blocking=False)
            try:
                yield acquired
            finally:
                if acquired:
                    claim.release()

        started = threading.Event()
        release = threading.Event()

        def blocking_runner() -> None:
            started.set()
            release.wait(timeout=10)

        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        provider = _StubProvider([EvidenceStatus.MISSING, EvidenceStatus.COMPLETED])
        results: list[ExecutionOutcome] = []

        def first() -> None:
            results.append(
                execute_decision(
                    self._eligible(),
                    runners={"crawl_daily_games": blocking_runner},
                    evidence_provider=provider,
                    ledger=ledger,
                    now=NOW,
                    lock_probe=probe,
                )
            )

        thread = threading.Thread(target=first)
        thread.start()
        assert started.wait(timeout=10)

        second = execute_decision(
            self._eligible(),
            runners={"crawl_daily_games": lambda: None},
            evidence_provider=provider,
            ledger=ledger,
            now=NOW,
            lock_probe=probe,
        )
        assert second.result == "claim_busy"
        assert ledger.attempts_for(self._eligible().identity.key) == 1

        release.set()
        thread.join(timeout=10)
        assert results[0].result == "success"
        assert ledger.attempts_for(self._eligible().identity.key) == 1

    def test_previous_day_identity_refused_same_day_only(self, tmp_path) -> None:
        # Slot 2026-12-06 06:45 (p1p2), executed 2026-12-07 00:30: still inside
        # the 24h window, but the runner body would crawl *today's* content --
        # a different business date than the identity claims.
        called: list[bool] = []
        outcome = execute_decision(
            self._eligible("crawl_p1p2_data", slot_date=date(2026, 12, 6)),
            runners={"crawl_p1p2_data": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=datetime(2026, 12, 7, 0, 30, tzinfo=KST),
        )
        assert outcome.result == "manual_required"
        assert "business-date mismatch" in outcome.detail
        assert called == []

    def test_midnight_crossing_refused_same_day_only(self, tmp_path) -> None:
        called: list[bool] = []
        outcome = execute_decision(
            self._eligible(),
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=datetime(2026, 12, 8, 0, 30, tzinfo=KST),
        )
        assert outcome.result == "manual_required"
        assert called == []

    def test_expired_window_refused_at_execution(self, tmp_path) -> None:
        outcome = execute_decision(
            self._eligible(),
            runners={"crawl_daily_games": lambda: None},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=datetime(2026, 12, 8, 7, 5, tzinfo=KST),
        )
        assert outcome.result == "manual_required"
        assert "window expired" in outcome.detail

    def test_dependency_rechecked_at_execution(self, tmp_path) -> None:
        called: list[bool] = []
        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        # First provider call is the dependency re-check (crawl_daily_games).
        outcome = execute_decision(
            self._eligible("crawl_p1p2_data"),
            runners={"crawl_p1p2_data": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=ledger,
            now=NOW,
        )
        assert outcome.result == "blocked_dependency"
        assert called == []
        assert ledger.attempts_for(self._eligible("crawl_p1p2_data").identity.key) == 0

    def test_observe_mode_executor_refuses(self, tmp_path) -> None:
        called: list[bool] = []
        outcome = execute_decision(
            self._eligible(),
            runners={"crawl_daily_games": lambda: called.append(True)},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=NOW,
            mode="observe",
        )
        assert outcome.result == "manual_required"
        assert called == []

    def test_malformed_ledger_entry_fails_closed(self, tmp_path) -> None:
        path = tmp_path / "ledger.json"
        path.write_text('{"k": {"attempts": "two"}}', encoding="utf-8")
        ledger = AttemptLedger(path=path)
        ledger.load()
        assert ledger.load_failed is True

    def test_atomic_save_leaves_no_partial_tmp(self, tmp_path) -> None:
        ledger = AttemptLedger(path=tmp_path / "ledger.json")
        ledger.record_attempt("k", result="started", now=NOW)
        leftovers = [p.name for p in tmp_path.iterdir() if "tmp" in p.name]
        assert leftovers == []
        reloaded = AttemptLedger(path=tmp_path / "ledger.json")
        reloaded.load()
        assert reloaded.load_failed is False
        assert reloaded.attempts_for("k") == 1

    def test_prune_drops_only_expired_entries(self, tmp_path) -> None:
        # Seed through the file, not ``ledger.data``: record_attempt now reloads
        # before writing (cross-process budget), so in-memory-only fixtures
        # would be discarded by the reload they are meant to survive.
        import json

        path = tmp_path / "ledger.json"
        old = NOW - timedelta(days=40)
        path.write_text(
            json.dumps(
                {
                    "old": {"attempts": 1, "last_result": "failed", "last_attempt_at": old.isoformat()},
                    "recent": {"attempts": 1, "last_result": "failed", "last_attempt_at": NOW.isoformat()},
                    "undated": {"attempts": 1, "last_result": "failed", "last_attempt_at": "not-a-date"},
                }
            ),
            encoding="utf-8",
        )
        ledger = AttemptLedger(path=path)
        ledger.record_attempt("new", result="started", now=NOW)
        assert "old" not in ledger.data
        assert "recent" in ledger.data
        assert "undated" in ledger.data

    def test_invalid_mode_fails_closed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("RECONCILIATION_MODE", "observ")
        assert run_shadow_observation(now=NOW) == []

    def test_invalid_max_per_tick_fails_closed(self, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        monkeypatch.setenv("RECONCILIATION_MODE", "limited")
        monkeypatch.setenv("RECONCILIATION_MAX_PER_TICK", "abc")
        monkeypatch.setenv("RECONCILIATION_STATE_FILE", str(tmp_path / "ledger.json"))
        monkeypatch.setattr(reconciliation, "_registry_summary", dict)
        called: list[bool] = []
        run_shadow_observation(now=NOW, runners={"crawl_daily_games": lambda: called.append(True)})
        assert called == []

    def test_custom_policies_honored_by_planner(self) -> None:
        from datetime import time as dtime

        from src.scheduler.reconciliation import JobPolicy, RecoveryClassification

        custom = JobPolicy(
            job_id="custom_job",
            classification=RecoveryClassification.RECONCILE,
            slot_time=dtime(1, 0),
            tier="maintenance",
            evidence_key=None,
        )
        decisions = plan(now=NOW, evidence_provider=RegistryEvidenceProvider({}), policies=(custom,))
        assert decisions
        assert all(d.identity.job_id == "custom_job" for d in decisions)
        assert all(d.status is DecisionStatus.UNKNOWN for d in decisions)

    def test_non_reconcile_classification_never_executes(self, tmp_path) -> None:
        from datetime import time as dtime

        from src.scheduler.reconciliation import JobPolicy, RecoveryClassification

        policy = JobPolicy(
            job_id="custom_job",
            classification=RecoveryClassification.MANUAL_ONLY,
            slot_time=dtime(1, 0),
            tier="maintenance",
        )
        identity = next(i for i in candidate_identities(NOW, (policy,)) if i.job_id == "custom_job")
        outcome = execute_decision(
            Decision(identity, DecisionStatus.RETRY_ELIGIBLE, "test"),
            runners={"custom_job": lambda: None},
            evidence_provider=_StubProvider([EvidenceStatus.MISSING]),
            ledger=AttemptLedger(path=tmp_path / "ledger.json"),
            now=NOW,
            policy=policy,
        )
        assert outcome.result == "manual_required"
        assert "allowlist" in outcome.detail

    def test_decisions_gauge_distinguishes_statuses(self, monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
        from src.utils.metrics import KBO_RECONCILIATION_DECISIONS

        monkeypatch.setenv("RECONCILIATION_MODE", "observe")
        monkeypatch.setenv("RECONCILIATION_STATE_FILE", str(tmp_path / "ledger.json"))
        monkeypatch.setattr(reconciliation, "_registry_summary", dict)
        run_shadow_observation(now=NOW)
        eligible = KBO_RECONCILIATION_DECISIONS.labels(job_id="crawl_daily_games", status="RETRY_ELIGIBLE")
        unknown = KBO_RECONCILIATION_DECISIONS.labels(job_id="compute_standings", status="UNKNOWN")
        assert eligible._value.get() >= 1.0
        assert unknown._value.get() >= 1.0
