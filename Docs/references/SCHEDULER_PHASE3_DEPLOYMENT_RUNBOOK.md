# SCH-03.1 — Phase 3 Deployment Runbook (no deployment performed)

> **현황 (2026-12-17 갱신)**: Stage A/B는 실행되지 않았다. 이 Mac에는 호스트 원격 채널이
> 없어 배포는 운영자 콘솔에서 해야 한다(`Docs/runbooks/DEPLOYMENT_PROVENANCE.md`).
> LIMITED 활성화 전 조건(NO-GO 해제)도 그대로다.

Stages are sequential and separately approved. Nothing in this runbook was
executed against production during SCH-03.1. Environment keys below are the
exact names defined in `src/scheduler/reconciliation.py` — no invented keys.

## Stage A — Deploy Phase 1–3 code, reconciliation DISABLED (default)

Target commit: branch `release/phase1-5-production-readiness` at or after
`e8532aaf` plus the SCH-03.1 verification fixes.

1. **Pre-checks on the scheduler host (Windows, per `Docs/runbooks/WINDOWS_SCHEDULER.md`):**
   - `python3 scripts/diagnose_scheduler_locks.py` — expect exit 0 (single
     scheduler PID, no stale locks). Abort if exit 1.
   - Record currently registered jobs: scheduler log "Registered job:" lines
     at startup (54 expected) and `data/locks/scheduler.pid` owner.
   - Confirm `RECONCILIATION_MODE` is unset or `disabled` in the host env.
2. **Deploy:** pull the target commit on the host; restart the scheduler by
   the documented host procedure (graceful shutdown waits for in-flight
   jobs). No DDL, no schedule change, no new registration.
3. **Post-checks:**
   - Startup log shows the resolved database target and 54 registrations —
     diff against the pre-check list; any delta is an abort signal.
   - First 07:05 `lock_health_check` pass: no `reconciliation[` log lines
     (disabled), lock-health verdict unchanged.
   - `/metrics` exposes `kbo_scheduler_lock_wait_seconds` after the first
     tier-lock acquisition.
4. **Rollback:** unset/ignore env (already disabled) and revert to the
   previous commit; restart. The attempt-ledger file
   (`data/last_runs/reconciliation_attempts.json`) is inert while disabled
   and may be deleted.

## Stage B — OBSERVE activation

1. Set `RECONCILIATION_MODE=observe` in the host environment; restart.
2. Verify next 07:05 pass logs `reconciliation[observe] ...` decision lines
   for the six RECONCILE policies and that
   `kbo_reconciliation_runs_total{mode="observe",result="observed"}` increments.
3. Confirm zero job executions attributable to reconciliation (registry
   statuses unchanged by the pass) over the first day.
4. Run the 7-day protocol in `SCHEDULER_PHASE3_OBSERVE_PROTOCOL.md`.
   Abort conditions: any unexpected job execution, judgement mismatch with
   the registry snapshot on a *conclusive* case (COMPLETED/MISSING), or
   UNKNOWN share rising above the Phase 3 baseline expectation
   (3 of 6 policies are UNKNOWN by design until probes exist).
5. Rollback: set `RECONCILIATION_MODE=disabled`, restart (or wait for the
   next tick's env read on next restart — env is read per pass, so a
   scheduler restart is the reliable switch).

## Stage C — LIMITED_RECOVERY (not approved; prerequisites first)

Prerequisites, all mandatory: (1) PG integration evidence per
`SCHEDULER_PHASE3_PG_INTEGRATION_REPORT.md` (Gate B GO), (2) 7-day OBSERVE
protocol completed with judgements matching ground truth on conclusive
cases, (3) explicit operator approval naming the allowlist.

1. Set `RECONCILIATION_MODE=limited` and
   `RECONCILIATION_MAX_PER_TICK=1` (keep at 1 until evidence argues otherwise).
2. Initial allowlist = only the three evidence-backed policies
   (`crawl_daily_games`, `crawl_p0_non_game`, `crawl_p1p2_data`). The other
   three RECONCILE policies remain UNKNOWN-judged and can never execute via
   reconciliation until probes exist — by construction, not by env flag.
3. Watch `kbo_recovery_attempts_total{result}` and the attempt ledger daily
   for the first week (see protocol). Abort on: any `failed` result, any
   duplicate-data symptom in the target tables, or ledger `load_failed`
   warnings (executor already refuses in that state).
4. Rollback: `RECONCILIATION_MODE=observe` (judge-only) or `disabled`.

## Cross-cutting rules

- **Abort conditions (any stage):** registered-job count changes,
  `diagnose_scheduler_locks.py` exit 1, unexpected `reconciliation[` logs in
  DISABLED, DB connectivity loss to the wrong target at startup
  (resolved-target log line), or any production data write attributable to
  reconciliation outside Stage C allowlist executions.
- **RAG parallel work:** deploy from a commit that includes only scheduler
  files for Stages A–C decisions; the parallel RAG session's uncommitted
  files must be committed/landed separately first or explicitly carried —
  never swept in by `git add -A` (repo rule, and the SCH-03.1 commits were
  path-scoped for this reason).
- **Metrics cardinality:** all Phase 3 series are labelled by `job_id` /
  `mode` / `result` / tier name only (≤54 series per gauge). No
  business_date or run_id labels exist; do not add any.
