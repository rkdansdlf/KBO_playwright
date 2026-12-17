# SCH-03.1 — Scheduler Phase 3 Independent Verification

> **현황 (2026-12-17 갱신)**: 권고 1의 CI PG 실행은 이후 통과했다(run 48063013555,
> advisory lock 멀티프로세스/단절, 격리 PG16). 권고 2(OBSERVE 7일)와 3(LIMITED 결정)은
> 미완료이고, SCH-04 데이터 준비 프로브도 미착수다.

Date: 2026-12-07 · Baseline commit: `e8532aaf` on
`release/phase1-5-production-readiness`. This report re-verifies Phase 1–3
contracts against the current tree instead of repeating earlier reports.
Where numbers differ from earlier reports, this run's numbers are authoritative.

## Executive summary

Five defects in the Phase 3 reconciliation code were confirmed by inspection
and reproduction, and fixed minimally with regression tests. The planner's
core contract (identity separation, conservative UNKNOWN, bounded attempts,
nested-lock avoidance, DISABLED-by-default) held up under review. Two
structural limits remain and are gated, not hidden:

1. **PostgreSQL integration verification is BLOCKED** — no isolated PG exists
   in this environment (see the PG report). Automatic recovery therefore
   stays NO-GO.
2. **OBSERVE has never run in production**, so its judgement accuracy against
   real execution state is unproven. The 7-day protocol defines how to prove it.

## Commit & worktree verification

- At verification start: HEAD descended from `e8532aaf`; Phase 1/2 commits
  (`f7594452`, `6d804b28`) confirmed ancestors.
- Parallel-session changes (RAG: `vector_search_repository.py`,
  `rag_search_engine.py`, `hybrid_retriever.py`, `query_router.py`,
  `kbo_entity_resolver.py`, `rag_search_index_contract.py`,
  `crawl_evidence_repository.py` + their tests/docs) were present throughout
  and were **not** modified, staged, or reverted by this work.
- Baseline re-run: nightly-order + DB fail-fast = **45 passed** (identical
  count to the Phase 1 baseline run in this environment).

## Confirmed defects (all fixed minimally, regression-tested)

### V1 (P2, CONFIRMED) — Corrupt attempt ledger silently resets the retry budget

`AttemptLedger.load()` treated any unreadable file as empty, so a corrupt
`reconciliation_attempts.json` reset every identity's attempt count to 0 and
the next `record_attempt` overwrote the file — unbounded retries across
corruption. **Fix:** missing file = first run (empty); any other read failure
sets `load_failed`, the executor refuses with `manual_required`, and the file
is left untouched for operator inspection.

### V2 (P2, CONFIRMED) — Expired identities vanished from routine planning

`candidate_identities` excluded slots whose recovery window had passed, so a
scheduler outage longer than the window made missed work disappear from
OBSERVE reports instead of surfacing as MANUAL_REQUIRED. **Fix:** candidates
stay visible for one extra window-length (classify then yields
MANUAL_REQUIRED for missing evidence). Ordering fix included: a late
COMPLETED/RUNNING/UNKNOWN verdict now beats expiry — a job that finished at
slot+25h is completed, not manual-required.

### V3 (P3, CONFIRMED) — Executor caught only SCHEDULER_JOB_EXCEPTIONS

A runner raising anything else (e.g. `AttributeError` from a job bug) escaped
`execute_decision`, aborting the rest of a LIMITED pass (the host job's
try/except kept the scheduler alive, but later eligible decisions were lost
for that tick). **Fix:** runner invocation is fully failure-isolated; any
exception spends exactly the one pre-recorded attempt and is reported
`failed`.

### V4 (P3, CONFIRMED) — Executor re-check judged from the pass-start snapshot

`RegistryEvidenceProvider` held the summary captured at pass start; the
pre-run re-check could therefore miss a completion recorded moments earlier
by the normal scheduled run and start a duplicate recovery. **Fix:** the
provider refreshes its snapshot before the executor's re-check (and after
the runner, as before).

### V5 (P3, CONFIRMED) — UNKNOWN jobs read as healthy on the missing gauge

`kbo_reconciliation_missing_mandatory{job_id}` is 0 both for "completed" and
for "cannot tell" (standings/integrity/RAG-sync have no registry evidence).
**Fix:** additive `kbo_reconciliation_unknown_mandatory{job_id}` gauge set on
every observe/limited pass.

### Reviewed and accepted (not defects)

- **No explicit backoff:** attempts are spaced by the daily 07:05 tick
  (~24h), which is the backoff under the current trigger. If a future tick
  raises the pass frequency, per-identity backoff becomes necessary — noted
  for SCH-03.2.
- **Coalesce:** no job sets `coalesce` (APScheduler default False) and
  `lock_health_check` has `misfire_grace_time=600`. After an outage the OBSERVE
  pass may run 0 times (missed beyond grace; next day's pass still covers
  yesterday's identities within window+grace) or multiple times back-to-back.
  Decisions are idempotent; LIMITED attempts stay bounded by the ledger.
- **07:05 DB-down judgement:** evidence is the in-memory registry of the live
  process; if the process is alive, its entries are the scheduler's own
  record. If the registry is unavailable the provider returns UNKNOWN, never
  a false MISSING/COMPLETED.

## Minimal fixes

| File | Change |
|---|---|
| `src/scheduler/reconciliation.py` | `load_failed` ledger guard; expired-window grace in candidates + classify ordering; executor refresh-before-recheck; full runner failure isolation (extracted `_run_and_record_outcome` for C901) |
| `src/utils/metrics.py` | `kbo_reconciliation_unknown_mandatory` gauge |
| `tests/scheduler/test_reconciliation.py` | 9 new tests: corrupt/missing ledger, expired surfacing, late completion, refresh re-check, unexpected-exception isolation, OBSERVE-no-DB-probe, process-kill during recovery (subprocess `os._exit`), metrics exposition |

## PostgreSQL evidence

BLOCKED — see `SCHEDULER_PHASE3_PG_INTEGRATION_REPORT.md`. No local
Docker/PostgreSQL exists in this environment and production PG was not used
as a test target.

## Failure injection results

Covered by tests (29 reconciliation tests): yesterday-success/today-missing,
budget exhaustion, dependency blocked, legacy snapshot, corrupt ledger,
expired window, late completion, kill-mid-run (attempt spent, nothing marked
completed), unexpected runner exception, already-completed re-check,
OBSERVE-does-not-execute, LIMITED-executes-once. Not covered (needs PG or
production shadow): real lock contention between recovery and normal runs,
advisory-lock session loss, pool-return semantics.

## Shadow mode safety

DISABLED: `run_shadow_observation` returns before loading the ledger or
touching evidence — no DB queries, no executor, no incidents (test-pinned).
OBSERVE: judges from the in-memory registry summary + ledger file only; a
test patches `database_reachable` to raise and the pass still completes, and
no runner is invoked. The only writes are Prometheus series updates and log
lines.

## Regression results (this run)

- `tests/scheduler/test_reconciliation.py`: **29 passed**
- `tests/scheduler/` + `tests/repositories/`: **1465 passed, 2 failed**
  — both failures are in `tests/repositories/test_vector_search_index_preservation.py`
  against SQL emitted by the parallel session's uncommitted
  `vector_search_repository.py` changes. Classified as parallel-session
  failures, not SCH-03.1 regressions; not modified here.
- Ruff check/format on all touched files: clean.

## Operational measurement gaps

- Production metrics endpoint exposition: NOT_VERIFIABLE from this
  environment (scheduler runs on the Windows host; its `/metrics` was not
  queried in this phase). Local fresh-process exposition verified instead.
- OBSERVE judgement accuracy in production: no data yet (protocol below).
- Lock-wait distribution in production: histogram now exists (Phase 2) but
  no production samples were collected in this phase.

## Deployment plan

See `SCHEDULER_PHASE3_DEPLOYMENT_RUNBOOK.md` (Stages A/B/C).

## Release gate matrix

| Gate | Verdict | Basis |
|---|---|---|
| A. Code readiness | **GO** | V1–V5 fixed + pinned; 1465 tests green (2 unrelated parallel failures separated) |
| B. PostgreSQL integration readiness | **NO-GO** | BLOCKED: no isolated PG in this environment; CI dispatch not approved/executed |
| C. DISABLED deployment readiness | **GO** | Default mode is inert; deploy = merge + normal scheduler restart on host |
| D. OBSERVE activation readiness | **CONDITIONAL GO** | Conditions: deploy V1–V5 fixes, confirm host `/metrics` exposition, run the 7-day protocol before trusting judgements |
| E. LIMITED_RECOVERY activation | **NO-GO** | Requires B + D evidence; neither exists yet |

## Remaining risks

- UNKNOWN coverage: 3 of 6 RECONCILE jobs have no completion evidence source
  yet (standings/integrity/RAG-sync), so OBSERVE cannot judge them until
  data-readiness probes exist (Phase 4 candidate).
- Daily-tick piggyback bounds detection latency to ~24h; acceptable for
  date-scoped batch work, wrong for anything intra-day (none classified
  RECONCILE today).
- Attempt ledger is host-local JSON: scheduler host migration loses budget
  history (fail-safe direction: budgets reset). Acceptable at current scale.

## SCH-03.2 recommendation

1. Approve and run the CI `integration-test-postgres` dispatch (or provision
   a local disposable PG) and execute the live advisory-lock suite; record
   run IDs as the PG evidence.
2. Enable OBSERVE on the host and run the 7-day protocol; compare judgements
   against `job_registry.json` + `crawl_execution_runs`.
3. Only then consider LIMITED for the three evidence-backed policies
   (`crawl_daily_games`, `crawl_p0_non_game`, `crawl_p1p2_data`).

## SCH-04 recommendation

Data-readiness probes for the three UNKNOWN-evidence RECONCILE jobs
(standings date coverage, integrity evaluation record, RAG chunk currency),
which also decides whether watermark/generation tracking is warranted.
