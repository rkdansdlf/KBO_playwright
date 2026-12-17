# Scheduler Reliability Hardening — Phase 1 Report

> **현황 (2026-12-17 갱신)**: 당시 미실행이던 live PostgreSQL advisory-lock 테스트는
> 이후 CI 격리 PG16(`integration-test-postgres`, run 48063013555)에서 통과했다.
> 나머지 Phase 1·2 수정은 코드에 반영돼 있다.

Date: 2026-12-07 · Scope: audit + minimal fixes only. No production code path was
deployed, no schedule was changed, no production data was written. Operational
database access was read-only (`SET TRANSACTION READ ONLY`, SELECT only).

## Executive summary

Two defects were **reproduced** in isolated tests and fixed with minimal,
contract-preserving changes:

1. **Dependency evidence had no date** — a long-lived scheduler process kept
   yesterday's `SUCCESS` in the in-memory job registry, so today's downstream
   jobs could run even when today's upstream job never started.
2. **Midnight boundary** — a game still `LIVE` across midnight lost that status
   to `UNRESOLVED_MISSING` on re-derivation, and a recent `LIVE` game could be
   called terminal (`COMPLETED`) on partial live-save evidence.

Everything else investigated (lock tiers, night-chain order, DLQ/incident loop,
DAG duplication) matched the documented contracts. Three hypotheses are recorded
for Phase 2 without code changes, because a fix there needs an operator decision
or measurement that does not exist yet.

**Recommendation: CONDITIONAL GO** — deploy the two fixes with the next normal
scheduler restart; no migration, no schedule change, no rollback complexity
(code-only revert of two files).

## Confirmed defects

### F1 (P1, REPRODUCED) — `_can_run_job` accepts previous-day evidence

- **Evidence:** `src/scheduler/jobs/daily.py` — `JobResult` had no date field;
  `_can_run_job` checked only the stored status.
- **Reproduction (isolated, pre-fix):** register `crawl_daily_games`, mark it
  `SUCCESS` (as yesterday's entry persisting in a long-lived process), then
  register a dependent job. `_can_run_job` returned `(True, "")` even though
  today's run never happened. This is reachable in production whenever today's
  upstream job is skipped *before* `_register_job` runs — exactly what the DB
  fail-fast guard does (`_with_db_fail_fast_guard` is outermost).
- **Operational impact:** gated morning jobs (`crawl_p0_non_game`,
  `crawl_p1p2_data`, `crawl_phase1_extra`, press releases, futures schedule,
  daily gap report) could proceed on stale dependency evidence. Bounded blast
  radius: these jobs are crawlers, not the night-chain derived jobs (which are
  time-ordered, see below).
- **Existing protection:** disk snapshot reload is date-checked, but only on
  restart; the in-memory registry had no equivalent check.
- **Fix:** `JobResult.run_date` (KST execution-day stamp, persisted in the
  registry snapshot and restored on load). `_can_run_job` rejects dependency
  evidence whose `run_date` is not today. Unregistered-job behaviour
  (`True`, pinned by existing contract tests) and `WARNING`-passes semantics
  are unchanged.

### F2 (P2, REPRODUCED) — Midnight rollover corrupts an in-progress game's status

- **Evidence:** `src/repositories/game_helpers.py` `_derive_game_status` /
  `_derive_in_progress_status`, exercised by `refresh_game_status_for_date`
  for yesterday's date from the 00:00 daily finalize.
- **Reproduction (pure-function, pre-fix):**

  | Input (yesterday, `current=LIVE`, detail present) | Derived (pre-fix) |
  |---|---|
  | no scores yet | `UNRESOLVED_MISSING` (LIVE lost) |
  | scores + batting, no finished relay | `COMPLETED` (premature terminal) |
  | scores + finished relay | `COMPLETED` (correct) |
  | today + detail (control) | `LIVE` (correct) |

- **Operational impact:** a game crossing midnight (rain-delayed / marathon)
  would be mis-derived by the 00:00 finalize — either losing live tracking or
  being closed early, after which detail collection treats it as finished.
  Rare in KBO scheduling, but a wrong terminal state is sticky (the
  2026-10-26 `20261026HTSS0` incident is the same shape).
- **Fix:** (a) LIVE preservation now covers the scheduled date **and the
  following day**, bounded — from the second day after, a detail-bearing LIVE
  row falls through to `UNRESOLVED_MISSING` for auto-heal instead of pinning
  `LIVE` forever; (b) a recent (today/yesterday) `LIVE` game is not derived
  terminal without the relay closing marker. Older games are unaffected:
  their stored status is not `LIVE`, so scores+detail remains their
  completed-boxscore evidence.

## Hypotheses recorded, not fixed (Phase 2 decision items)

### H1 (P2, HYPOTHESIS) — `rag_vector_backfill_job` writes without a tier lock

`src/scheduler/jobs/daily.py:1075` runs a bounded vector backfill subprocess
at 02:30 with no `_scheduler_job_lock`, inside the `MAINTENANCE_LOCK` night
chain window (02:00 `sync_rag_incremental`, 02:40 `sparse_terms_catchup`
both write the same store under the lock). The identity sets differ (missing
vectors vs new chunks), so no corruption was reproduced; it is an unguarded
concurrent writer by construction. Fix options (take `MAINTENANCE_LOCK`, or
document the disjoint-set guarantee in code) need an operator decision
because locking could make the backfill skip on contention. `crawl_monthly_unified_audit_job`
(`src/cli/calc/monthly_unified_audit.py:79`) is likewise lockless, at 04:45 on
the 1st, after the chain window.

### H2 (P2, HYPOTHESIS) — No same-day recovery for a date-essential job skipped at its slot

If `crawl_daily_games` (00:00) is skipped by the DB fail-fast guard or a lock
timeout, there is no same-day reconciliation: the next run is tomorrow 00:00
(targeting the *next* business date), and `backfill_missed_daily_crawls`
only runs at scheduler startup. Lock-skip is at least visible (metric +
`lock_skip_monitor_job` incident); DB-gate skip is quiet by design (the
ledger is in the DB that is down). No occurrence was measured in the
7/30-day probe (see below), so no threshold or retry was added. Phase 2
design candidate: a bounded same-day reconciliation check for date-essential
jobs only, after idempotency is confirmed per job.

### H3 (P3, HYPOTHESIS) — `trim_scheduler_logs_job` is lockless and guardless

`src/scheduler/jobs/maintenance.py:853` trims the scheduler log weekly with
no tier lock (intentional file-only exclusion, like `backup_db_job`'s older
rationale). It runs Sundays 04:00, after the night chain. No harm reproduced;
recorded for completeness.

## Changes implemented

| File | Change |
|---|---|
| `src/scheduler/jobs/daily.py` | `JobResult.run_date` + persistence in snapshot/summary + stale-evidence rejection in `_can_run_job` |
| `src/repositories/game_helpers.py` | Bounded LIVE preservation across midnight; recent-LIVE terminal requires finished relay |
| `tests/scheduler/test_job_dependencies.py` | Regression: previous-day evidence rejected; summary carries `run_date` |
| `tests/repositories/test_game_helpers_ext.py` | Regression: midnight LIVE cases (5) |

## Unchanged contracts (verified, not assumed)

- 54 registered jobs, all triggers/timezones/`misfire_grace_time` identical to
  the pre-audit registry (`tests/scheduler/test_nightly_schedule_order.py` green).
- 3-tier locks, 60s lock timeout → skip (not queue), DB fail-fast outermost.
- `JobStatus` remains exactly 5 states (pinned by contract tests); proposed
  extra states (`BLOCKED_DEPENDENCY`, `SKIPPED_LOCK`, …) were **not** added —
  the existing model plus gate-skip metrics already distinguish operationally
  what matters, and renaming would break persisted snapshots.
- Quality-gate isolation: DAG quality failure stays `WARNING` + `quality:daily`
  incident, never `FAILURE` blocking dependents (July outage lesson preserved).
- DLQ/incident loops untouched (`*/10` retry, `*/30` recovery + orphan sweep,
  `dlq:*` state incidents).

### Dependency contract matrix (actual, from code)

- **Gated by `_can_run_job`** (all in `jobs/daily.py`): `crawl_p0_non_game`,
  `crawl_p1p2_data`, `crawl_phase1_extra`, press releases, futures schedule,
  milestones, `daily_gap_report` (deps: daily + p0), `lock_health_check`
  (dep: p1p2), startup backfill phases. Now also date-checked (F1).
- **Not gated — time-ordered only:** the whole maintenance night chain
  (standings → defense → rankings → heal → integrity → RAG…) in
  `jobs/maintenance.py`. Separation is by cron slot + tier lock, not by status
  evidence. This is the documented design; F1's fix does not change it.
- **DAG duplication:** `run_daily_update` step 8 recomputes
  standings/matchups/stat_rankings inside ingestion; the DAG's
  processing/analytics stages skip when `derived_refresh_completed` says so,
  but the external 00:30/01:00 jobs recompute anyway. Confirmed by code path;
  kept deliberately — the external jobs are the safety net when the DAG path
  is disabled or partially failed. P3 waste, not a correctness defect.

## Test evidence

| Run | Result |
|---|---|
| Baseline (this session, re-run) | `test_nightly_schedule_order` + `test_db_fail_fast_jobs`: **45 passed** (an earlier session recorded 46; the current tree's count is 45 — the difference is test inventory, not a failure) |
| Targeted (deps + game status + nightly + fail-fast + DAG daily) | 177 passed |
| `tests/scheduler/` full | 412 passed |
| `tests/repositories/` full | 1017 passed |
| `tests/orchestration/` | 30 passed |
| Lock unit suites + relay state fix | 75 passed |
| `ruff check` + `ruff format --check` (changed files) | clean |

Not verified live: PostgreSQL advisory-lock lifecycle against a real server.
No isolated PostgreSQL is available in this environment (no Docker), and the
production database was under a read-only constraint for this phase, so the
existing live test (`tests/db/test_postgres_fault_injection.py:344`, gated by
`KBO_E2E_DATABASE_URL`) was **not** run against production. It remains covered
by fake-connection unit tests here and by the CI `integration-test-postgres`
job. This is recorded as a measurement gap, not as a pass.

## Operational evidence (read-only probe, 2026-12-07 ~19:10 KST)

Connected to `bega_prod` (PostgreSQL, Tailscale host) in a read-only
transaction; SELECTs only. `crawl_execution_runs.started_at` is naive UTC.

- **Runs:** last 7d — success 23, failed 32, partial 5, running 1 (a live
  7-minute-old `game_detail` run at probe time, not stale). Last 30d —
  success 43, failed 107, partial 8. December is off-season; the dominant
  failure is `game_detail` `FETCH_HTTP_ERROR` (22 of 24 in 7d), consistent
  with no games being played, not with scheduler malfunction.
- **Durations (finished runs, last 7d, n=61):** p50 53.8s, p95 195.8s,
  p99 197.9s, max 198.1s. With n=61 the p99 is indicative only.
- **DLQ now:** pending/retrying **0**; exhausted **43** (oldest 2026-11-06,
  operator decision pending — expected `dlq:exhausted` visibility);
  ignored 840 / resolved 36 are historical bookkeeping.
- **`origin` is populated** (scheduler 103, daily_update 48 of 160 in 30d),
  so scheduler-vs-manual attribution works; the rest is pre-instrumentation.

### Measurement gaps (MEASUREMENT_UNAVAILABLE, not zero)

| Metric | Status |
|---|---|
| Lock wait duration | No field persisted anywhere. Prometheus `kbo_scheduler_lock_skip_total` is in-process cumulative only. |
| Lock skip count/rate per job | Not in DB; only via live `/metrics` scrape or `lock_skip_monitor_job` incidents. Not queried this phase (no metrics endpoint reached). |
| Scheduling delay / misfire count | Derivable only approximately (slot vs `started_at`); not computed — would be a derived estimate, labelled as such if done in Phase 2. |
| Dependency-blocked count | Registry is in-memory + host-local JSON snapshot; not in DB. F1 makes future snapshots carry `run_date`, but historical counts do not exist. |
| Recovery latency per job | `crawl_execution_runs` covers crawler runs, not APScheduler job executions; job-level recovery time is not persisted. |

## Scheduler execution inventory (54 registered jobs)

Registration captured by running the real `_start_scheduler` against a fake
scheduler. `coalesce` is not set at any call site (APScheduler default
applies); `max_instances=1` everywhere. Timezone `Asia/Seoul` for all.
Tier = lock taken in the job body (static detection; `none` = genuinely
lockless by design — monitors/sentinels/file-only jobs).

| job_id | function | trigger | tier | misfire_grace(s) |
|---|---|---|---|---|
| `aggregate_team_defense` | `aggregate_team_defense_job` | cron[hour='0', minute='45'] | MAINTENANCE_LOCK | 7200 |
| `auto_heal_games` | `auto_heal_games_job` | cron[hour='1', minute='15'] | MAINTENANCE_LOCK | 7200 |
| `backup_db_weekly` | `backup_db_job` | cron[day_of_week='sun', hour='3', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `cleanup_stale_data_weekly` | `cleanup_stale_data_job` | cron[day_of_week='sun', hour='3', minute='30'] | MAINTENANCE_LOCK | 7200 |
| `compute_park_factor` | `compute_park_factor_job` | cron[day_of_week='sun', hour='5', minute='30'] | MAINTENANCE_LOCK | 7200 |
| `compute_rankings` | `compute_rankings_job` | cron[hour='1', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `compute_standings` | `compute_standings_job` | cron[hour='0', minute='30'] | MAINTENANCE_LOCK | 7200 |
| `crawl_congestion` | `crawl_congestion_job` | cron[hour='10-23', minute='*/5'] | LIVE_LOCK | 300 |
| `crawl_daily_games` | `crawl_daily_games` | cron[hour='0', minute='0'] | DAILY_LOCK | 7200 |
| `crawl_dead_letter_recovery` | `crawl_dead_letter_recovery_job` | cron[minute='*/30'] | MAINTENANCE_LOCK | 900 |
| `crawl_dead_letter_retry` | `crawl_dead_letter_retry_job` | cron[minute='*/10'] | MAINTENANCE_LOCK | 300 |
| `crawl_fan_culture` | `crawl_fan_culture_job` | cron[day_of_week='sat', hour='4', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `crawl_futures_schedule` | `crawl_futures_schedule_job` | cron[hour='6', minute='30'] | DAILY_LOCK | 3600 |
| `crawl_kbo_press_releases` | `crawl_kbo_press_releases_job` | cron[hour='6', minute='10'] | DAILY_LOCK | 3600 |
| `crawl_live_refresh_day` | `crawl_live_refresh` | cron[hour='12-22', second='*/10'] | LIVE_LOCK | 600 |
| `crawl_live_refresh_night` | `crawl_live_refresh` | cron[hour='23', minute='0-30', second='*/10'] | LIVE_LOCK | 600 |
| `crawl_monthly_unified_audit` | `crawl_monthly_unified_audit_job` | cron[day='1', hour='4', minute='45'] | MAINTENANCE_LOCK (Phase 2) | 3600 |
| `crawl_naver_notices_afternoon` | `crawl_operation_notices_naver_job` | cron[hour='13', minute='0'] | DAILY_LOCK | 3600 |
| `crawl_naver_notices_morning` | `crawl_operation_notices_naver_job` | cron[hour='9', minute='30'] | DAILY_LOCK | 3600 |
| `crawl_operation_notices_daygame` | `crawl_operation_notices_job` | cron[hour='11', minute='30'] | DAILY_LOCK | 3600 |
| `crawl_operation_notices_morning` | `crawl_operation_notices_job` | cron[hour='9', minute='0'] | DAILY_LOCK | 3600 |
| `crawl_p0_non_game` | `crawl_p0_non_game_job` | cron[hour='6', minute='20'] | MAINTENANCE_LOCK | 3600 |
| `crawl_p1p2_data` | `crawl_p1p2_data_job` | cron[hour='6', minute='45'] | DAILY_LOCK | 7200 |
| `crawl_phase1_extra` | `crawl_phase1_extra_job` | cron[hour='6', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `crawl_pregame_refresh` | `crawl_pregame_refresh` | cron[hour='10-23', minute='*/15'] | LIVE_LOCK | 900 |
| `crawl_retired_players` | `crawl_retired_players_job` | cron[day='1', hour='4', minute='15'] | MAINTENANCE_LOCK | 3600 |
| `crawl_team_info_history` | `_crawl_team_info_history` | cron[day_of_week='sun', hour='6', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `crawl_transit_time` | `crawl_transit_time_job` | cron[hour='10-23', minute='*/15'] | LIVE_LOCK | 600 |
| `daily_gap_report` | `daily_gap_report_job` | cron[hour='7', minute='0'] | MAINTENANCE_LOCK | 3600 |
| `data_integrity_check` | `data_integrity_check_job` | cron[hour='1', minute='45'] | MAINTENANCE_LOCK | 7200 |
| `db_reachability_check` | `db_reachability_check_job` | cron[minute='*/15'] | none/file-only | 300 |
| `heal_pbp` | `heal_unverified_pbp_job` | cron[hour='1', minute='30'] | MAINTENANCE_LOCK | 7200 |
| `heartbeat_ping` | `heartbeat_ping_job` | cron[minute='*/10'] | none/file-only | 300 |
| `lock_health_check` | `lock_health_check_job` | cron[hour='7', minute='5'] | none/file-only | 600 |
| `lock_skip_monitor` | `lock_skip_monitor_job` | cron[minute='*/15'] | none/file-only | 300 |
| `notification_retention_weekly` | `notification_retention_job` | cron[day_of_week='sun', hour='3', minute='45'] | MAINTENANCE_LOCK | 3600 |
| `rag_audit_sentinel` | `rag_audit_sentinel_job` | cron[hour='6', minute='5'] | none/file-only | 7200 |
| `rag_coverage_sentinel` | `rag_coverage_sentinel_job` | cron[hour='6', minute='20'] | none/file-only | 3600 |
| `rag_identity_drift` | `rag_identity_drift_job` | cron[hour='6', minute='25'] | MAINTENANCE_LOCK | 7200 |
| `rag_query_log_retention_weekly` | `rag_query_log_retention_job` | cron[day_of_week='sun', hour='3', minute='50'] | MAINTENANCE_LOCK | 3600 |
| `rag_vector_backfill` | `rag_vector_backfill_job` | cron[hour='2', minute='30'] | MAINTENANCE_LOCK (Phase 2) | 3600 |
| `recalc_milestones_and_rag` | `recalc_milestones_and_rag_job` | cron[hour='7', minute='15'] | MAINTENANCE_LOCK | 7200 |
| `relay_state_cleanup_weekly` | `relay_state_cleanup_job` | cron[day_of_week='sun', hour='3', minute='15'] | MAINTENANCE_LOCK | 7200 |
| `schema_drift_check` | `schema_drift_check_job` | cron[hour='6', minute='35'] | MAINTENANCE_LOCK | 3600 |
| `selector_drift_sentinel` | `selector_drift_sentinel_job` | cron[hour='5', minute='40'] | none/file-only | 3600 |
| `send_milestone_summary` | `send_milestone_summary_job` | cron[hour='8', minute='30'] | MAINTENANCE_LOCK | 1800 |
| `send_pregame_alerts` | `send_pregame_alerts_job` | cron[hour='16', minute='0'] | MAINTENANCE_LOCK | 1800 |
| `snapshot_drift_check` | `snapshot_drift_check_job` | cron[hour='6', minute='45'] | MAINTENANCE_LOCK | 3600 |
| `source_coverage` | `source_coverage_job` | cron[hour='2', minute='10'] | MAINTENANCE_LOCK | 3600 |
| `sparse_terms_catchup` | `sparse_terms_catchup_job` | cron[hour='2', minute='40'] | MAINTENANCE_LOCK | 7200 |
| `sync_rag_incremental` | `sync_rag_incremental_job` | cron[hour='2', minute='0'] | MAINTENANCE_LOCK | 7200 |
| `trim_scheduler_logs_weekly` | `trim_scheduler_logs_job` | cron[day_of_week='sun', hour='4', minute='0'] | none/file-only | 7200 |
| `verify_stadiums_places` | `verify_stadiums_places_job` | cron[day_of_week='sun', hour='5', minute='45'] | MAINTENANCE_LOCK | 7200 |
| `weekly_sla_report` | `weekly_sla_report_job` | cron[day_of_week='mon', hour='6', minute='0'] | MAINTENANCE_LOCK | 7200 |

Statically defined but not registered in the production path:
`SchedulerOrchestrator.register_job` (`src/scheduler/orchestrator.py`, library
+ tests only, not used by `_start_scheduler`), and `crawl_milestones_job`
(registered only when `MILESTONE_CRAWL_ENABLED` is on — off by default).

## Deployment & rollback

- **Deploy:** code-only change; takes effect on next scheduler restart
  (Windows host, per `Docs/runbooks/WINDOWS_SCHEDULER.md`). No migration, no
  schedule change, no environment change. Not performed in this phase.
- **Rollback:** revert `src/scheduler/jobs/daily.py` and
  `src/repositories/game_helpers.py`; persisted snapshots written by the new
  code include an extra `run_date` key, which the old loader ignores
  (unknown keys in `raw_entry` are not read), and `JobResult` construction is
  keyword-based at all call sites. Safe to roll forward/back.
- **Risk if deployed as-is:** F2 changes status derivation for
  today/yesterday `LIVE` games only; historical derivations are byte-identical
  (covered by the 1017 repository tests). F1 can only make gated jobs *more*
  conservative (skip when evidence is stale-dated), never less.

## Remaining risks & Phase 2 recommendation

1. **H2 first:** design same-day reconciliation for date-essential jobs
   (daily games finalize, standings, integrity, RAG publish) with per-job
   idempotency proof — the only structural gap found.
2. **H1:** decide lockless-writer policy for `rag_vector_backfill_job`
   (lock it, or document disjointness in code + a test).
3. **Instrumentation:** persist per-job lock wait/skip/blocked outcomes under
   low-cardinality labels (job_id, lock tier, outcome) so the next audit can
   measure instead of infer. No `run_id`/`business_date` labels.
4. **Live PG advisory test** in CI already exists; ensure it runs against an
   ephemeral server in the `integration-test-postgres` job and record its
   result in the Phase 2 report.
5. Keep the current architecture. No finding warrants replacing APScheduler
   or the 3-tier lock design; both defects were local evidence-handling bugs.

**GO / CONDITIONAL GO / NO-GO: CONDITIONAL GO** — conditions: (1) deploy only
via a planned scheduler restart, (2) Phase 2 items H1/H2 get an explicit
operator decision before any schedule or lock change.

---

## Phase 2 addendum (2026-12-07, same day)

Operator approved proceeding. No schedule times changed; no migration.

### H1 resolved — lockless writers now take MAINTENANCE_LOCK

- `rag_vector_backfill_job` (`src/scheduler/jobs/daily.py`): added the standard
  `@_with_db_fail_fast_guard` + `@_with_lock_skip_guard` pair and wraps the
  `--apply` backfill in `_scheduler_job_lock(MAINTENANCE_LOCK)`. Lock timeout
  records `SKIPPED` in the job registry, then propagates to the guard (quiet
  skip, next-night retry via the gap scan — identities are rediscovered, so a
  skipped night loses nothing). The env-hold fast path stays lock-free.
- `crawl_monthly_unified_audit_job` (`src/cli/calc/monthly_unified_audit.py`):
  same treatment via a wrapper (guards applied inside the function — a
  module-level `src.scheduler.locks` import is a circular import through the
  scheduler package `__init__`, verified by reproduction).

### H2 partially resolved — startup recovery no longer gated on today's daily run

`backfill_missed_daily_crawls` no longer declares a dependency on
`crawl_daily_games`. The gate refused recovery in exactly the missed-day
scenario (scheduler down at midnight → restart next morning → no same-day
evidence → backfill blocked). Phases find gaps from the database, so a missing
daily run degrades to fewer fillable dates. **Still open:** a same-day
reconciliation *trigger* for a job skipped at its slot while the scheduler
stays up (H2's other half) — that needs a schedule decision, deliberately not
taken here.

### Instrumentation — lock wait histogram

`kbo_scheduler_lock_wait_seconds{lock}` (tier lock name only: `live_refresh` /
`daily_update` / `maintenance` / `sqlite_writer` selectivity preserved by
observing only in `_scheduler_job_lock`). Observed on successful acquisition
only; timeouts remain counted by `kbo_scheduler_lock_skip_total`. This closes
the "lock wait duration: MEASUREMENT_UNAVAILABLE" gap for future audits —
historical waits remain unmeasurable.

### Phase 2 test evidence

- Targeted (rag hold/lock new tests, monthly audit, backfill phases, lock
  cause, DB fail-fast, historical write gates, retry contract): **118 passed**
- `tests/scheduler/` + monthly audit + backfill phases: **445 passed**
- `ruff check` / `ruff format --check` on all touched files: clean
- Live PostgreSQL advisory-lock test: still not run (no isolated PG in this
  environment; production remained read-only) — unchanged from Phase 1.
