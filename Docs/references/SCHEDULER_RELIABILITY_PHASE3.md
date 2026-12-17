# Scheduler Phase 3 — Missed Execution Recovery & Reconciliation

> **현황 (2026-12-17 갱신)**: 릴리스 게이트 표는 그대로 유효하다. 자동 복구는 여전히
> `NO-GO`이고 기본값은 `disabled`다(`src/scheduler/reconciliation.py`). 격리 PG의
> advisory-lock 프리미티브는 CI `integration-test-postgres`(run 48063013555)에서
> 통과했지만, reconciliation-on-PG 동시성과 운영 OBSERVE 7일 shadow 실측은 없다.
> Stage A/B 배포는 운영자 콘솔 전용이다.

Date: 2026-12-07 · Builds on Phase 1+2 (`SCHEDULER_RELIABILITY_PHASE1.md`,
commits `f7594452`, `6d804b28`). No schedule time was changed, no new job was
registered, no migration was added, production data was not written. The
reconciliation subsystem ships **disabled by default**; OBSERVE is opt-in via
environment, LIMITED is code-complete but gated off (see Release gates).

## Baseline re-verification (this session, not the Phase 1/2 numbers)

- Nightly order + DB fail-fast: **45 passed** (same count as Phase 1 baseline run).
- `tests/scheduler/` after Phase 3 changes: **435 passed** (includes 20 new
  reconciliation tests and the Phase 2 lock/rag additions).
- Phase 1/2 contracts re-checked by tests, not by report repetition:
  54-job registration, `run_date` stamp + snapshot round-trip, stale-evidence
  rejection, WARNING passes, unregistered passes, midnight LIVE preservation,
  rag/monthly tier locks, startup backfill gate removal, lock-wait histogram.

## A. Execution identity contract

Three distinct dates, previously conflated:

| Concept | Meaning | Example |
|---|---|---|
| `logical_slot` | Scheduled occurrence instant (KST) | 2026-12-07 00:00 |
| `business_date` | Data date the slot processes | 2026-12-06 (00:00 finalize) |
| `run_date` | Calendar date the *evidence* was recorded | Phase 1 stamp |

Identity = `job_id + business_date + logical_slot`. Completion evidence must
match the identity: previous-day success never completes today's identity,
and a registry entry without `run_date` (legacy snapshot) is UNKNOWN, never
completed.

**Honest evidence limitation:** the job registry only covers jobs in
`jobs/daily.py` that call `_register_job`. Night-chain maintenance jobs
(standings, integrity, RAG sync) leave no registry evidence, so their
planner verdict is UNKNOWN — not MISSING — until a data-readiness probe or
ledger completion exists. UNKNOWN never triggers recovery. This is the
planner being conservative where the old `_can_run_job` was optimistic.

## B. 54-job recovery policy matrix

Classification counts: RECONCILE 6 · NEXT_INTERVAL 38 · EXISTING_RECOVERY 2 ·
MANUAL_ONLY 2 · NEVER_REPLAY 6 = 54.

- **RECONCILE** (date-scoped, idempotent body, same-day recovery value):
  `crawl_daily_games` (business = slot−1d, DAILY tier),
  `compute_standings` (slot−1d, deps daily), `data_integrity_check` (slot−1d,
  deps daily), `sync_rag_incremental` (slot−1d, deps daily),
  `crawl_p0_non_game` (slot date, deps daily), `crawl_p1p2_data` (slot date,
  deps daily). Recovery window 24h, max 2 attempts for all six.
- **EXISTING_RECOVERY**: `crawl_dead_letter_retry` (*/10 replay worker),
  `crawl_dead_letter_recovery` (*/30 stuck-retrying + orphan sweep). Crawl
  DLQ recovery is not scheduler-slot recovery; the planner does not touch it.
- **MANUAL_ONLY**: `send_milestone_summary`, `send_pregame_alerts`
  (notification dispatch; replay risks duplicate sends).
- **NEVER_REPLAY** (retention/deletion class; a rerun is a no-op at best and
  the next scheduled run supersedes): `backup_db_weekly`,
  `cleanup_stale_data_weekly`, `notification_retention_weekly`,
  `rag_query_log_retention_weekly`, `relay_state_cleanup_weekly`,
  `trim_scheduler_logs_weekly`.
- **NEXT_INTERVAL** (remaining 38): live polling (`crawl_live_refresh_day/
  night`, `crawl_pregame_refresh`), monitors (`heartbeat_ping`,
  `db_reachability_check`, `lock_skip_monitor`, `lock_health_check`),
  sentinels/gates, derived safety nets (`aggregate_team_defense`,
  `compute_rankings`, `heal_pbp`, `auto_heal_games`,
  `sparse_terms_catchup`, `rag_vector_backfill`), and the other crawlers.
  Their next tick re-derives the same state, so a missed slot self-heals.

## C. Reconciliation planner (`src/scheduler/reconciliation.py`)

Pure planning over injected evidence: `NOT_DUE` (slot in future) →
window expiry `MANUAL_REQUIRED` → evidence `COMPLETED`/`RUNNING`/`UNKNOWN` →
`BLOCKED` when a same-slot-date dependency is not completed →
`RETRY_EXHAUSTED` at budget → else `RETRY_ELIGIBLE`. Dependencies resolve on
the identity from the same slot date (06:45 depends on *that morning's*
00:00 finalize). Unregistered-job pass-through from `_can_run_job` is never
read as completion evidence here.

## D. Safe recovery executor

`execute_decision` runs only RETRY_ELIGIBLE decisions, re-checks evidence
immediately before running, records the attempt *before* invoking the job
(at-least-once budget accounting survives a crash mid-run), and verifies
completion by re-reading evidence afterwards.

**Nested-lock rule (verified by test):** the tier-lock probe is released
*before* the runner executes. Every scheduled job acquires its tier lock
internally and `ForceProcessLock` is not re-entrant for the holding thread,
so holding a lock across `runner()` would make every recovery self-skip
after a 60s timeout. Mutual exclusion therefore comes from the job's own
internal lock; the probe only serializes the check-and-record segment.
Attempt state lives in `data/last_runs/reconciliation_attempts.json`
(host-local JSON, the `job_registry.json` precedent — no DDL). It is a spend
counter, never completion evidence by itself; a successful recovery updates
the normal job registry through the job's own registration path.

## E. Shadow mode

`RECONCILIATION_MODE` ∈ `disabled` (default) / `observe` / `limited`.
The observation rides the existing 07:05 `lock_health_check_job` tick — no
new schedule registration, no time change. The hook is wrapped so a planner
failure can never break the host job, and it runs before that job's own
dependency gate (a skipped P1/P2 must not blind the check that exists for
that case). OBSERVE emits decisions to logs + Prometheus only; it opens no
incidents and runs no jobs (test-pinned). LIMITED executes at most
`RECONCILIATION_MAX_PER_TICK` (default 1) eligible recoveries per tick.

Separate-tick proposal (only if piggyback coverage proves insufficient):
a dedicated `*/30` reconciliation tick would add ~1 registry read + ≤1
recovery execution window per half hour, contending on MAINTENANCE_LOCK
with DLQ jobs; not proposed now — the 07:05 daily tick covers every
RECONCILE-classified slot with ≥35 minutes of margin (last slot 06:45).

## F. Data-readiness verification

Phase 1's `run_date` fix bounds *evidence* staleness but does not prove
data readiness. Verified by code path: ingestion step 8 and the external
derived jobs both recompute the same season aggregates (duplication kept as
a safety net, per Phase 1); `auto_heal_games` mutations are followed by
heal_pbp → integrity → RAG in slot order, so stale derived data is bounded
by the night chain itself. Same-day source changes after RAG sync are
covered by the next night's incremental run, not by any watermark — a
generation/watermark design is a Phase 4 candidate, deliberately not built
here. WARNING-state datasets: aggregates remain readable; the quality
incident, not the planner, owns that signal.

## G. Observability

New low-cardinality metrics (`src/utils/metrics.py`):
`kbo_reconciliation_runs_total{mode,result}`,
`kbo_reconciliation_missing_mandatory{job_id}`,
`kbo_reconciliation_oldest_missing_age_seconds`,
`kbo_recovery_attempts_total{job_id,result}`. No business_date/run_id
labels. Unreadable evidence yields UNKNOWN decisions and zero missing
gauges — never a healthy signal. Job failure, DLQ queue state, and missed
slots remain three separate incident families; no new incident keys were
added in this phase (OBSERVE is log/metric only).

## H. PostgreSQL integration verification — BLOCKED

Not executed. This environment has no Docker and no isolated PostgreSQL;
`KBO_E2E_DATABASE_URL` is unset, so the live advisory-lock tests
(`tests/db/test_postgres_fault_injection.py`, integration-marked) are
deselected locally. Running lock-contention or kill tests against
production PG was deliberately not done (read-only constraint). The
existing CI `integration-test-postgres` job is the intended venue and its
result must be recorded before LIMITED mode is enabled anywhere.

## Regression evidence

`tests/scheduler/test_reconciliation.py` (20 tests): planner evidence
rules (today/yesterday/legacy/WARNING/RUNNING/UNKNOWN/blocked/exhausted/
not-due/expired/ledger), executor (probe released before runner,
already-completed skip, failure spends exactly one attempt, non-eligible
never runs), modes (disabled no-op, observe never executes, limited
executes eligible once within budget). Full `tests/scheduler/`: 435 passed.
Ruff check/format clean on touched files.

## Deployment & rollback runbook

- Default deploy is inert: merge the code; `RECONCILIATION_MODE` unset =
  disabled = zero behaviour change (one guarded hook call per day).
- OBSERVE rollout: set `RECONCILIATION_MODE=observe` on the scheduler host,
  restart, then compare `kbo_reconciliation_missing_mandatory` against the
  job registry snapshot for a few days before considering LIMITED.
- Rollback: unset the env var (immediate, no restart needed beyond the
  scheduler's next tick reading it) or revert the commits. The attempt
  ledger file is inert when disabled and can simply be deleted.

## Release gates

| Gate | Verdict | Basis |
|---|---|---|
| Code readiness | **GO** | Planner/executor/metrics implemented, 435 scheduler tests green, contracts pinned |
| Observe mode readiness | **CONDITIONAL GO** | Default-disabled, piggyback tick, no-incident observation; condition: UNKNOWN coverage for non-registry jobs is understood by operators before enabling |
| Automatic recovery readiness | **NO-GO** | H (isolated PG verification) BLOCKED; shadow-vs-reality agreement not yet observed in production |
| Production deployment (activation) | **NO-GO** | LIMITED stays off until the two conditions above clear; code-only merge of the disabled subsystem is the deployable step |

## Phase 4 recommendation

1. Data-readiness probes per RECONCILE job (standings/integrity/RAG
   evidence from data state, not just registry) to shrink UNKNOWN coverage.
2. Enable OBSERVE in production, tune the mandatory set from observed
   UNKNOWN/MISSING patterns, then revisit LIMITED with H evidence from CI.
3. Agenda item only if probes show same-day source drift matters:
   generation/watermark tracking for derived datasets.
