# SCH-03.1 — OBSERVE 7-Day Acceptance Protocol

Purpose: produce the evidence required before LIMITED_RECOVERY can be
considered (Gate D → E). OBSERVE itself must be proven side-effect free
first; judgement accuracy second. **A week with no missing executions found
is not proof of recovery safety** — it is proof the judge agrees with a
healthy system, nothing more.

## Daily capture (each 07:05 pass, 7 consecutive days)

From the scheduler host, per day:

| Item | Source |
|---|---|
| Planner decisions per policy (COMPLETED / RUNNING / MISSING / UNKNOWN / BLOCKED / MANUAL_REQUIRED) | `reconciliation[observe]` log lines |
| Ground-truth registry snapshot | `data/last_runs/job_registry.json` read *after* the pass |
| Crawler-run corroboration | `crawl_execution_runs` (read-only SQL, `origin` + started/finished) |
| Metrics snapshot | `kbo_reconciliation_missing_mandatory{job_id}`, `kbo_reconciliation_unknown_mandatory{job_id}`, `kbo_reconciliation_oldest_missing_age_seconds`, `kbo_scheduler_lock_wait_seconds` p95 for `maintenance`/`daily_update` |
| Pass duration + ledger file size | log timestamps; `data/last_runs/reconciliation_attempts.json` (should stay absent/empty in OBSERVE) |

## Scoring rules (fixed in advance)

- **False positive:** planner says MISSING/RETRY_ELIGIBLE while ground truth
  shows the slot completed (registry SUCCESS/WARNING with matching
  `run_date`). Any false positive on an evidence-backed policy fails Stage B.
- **False negative:** planner says COMPLETED/UNKNOWN while ground truth shows
  the slot never ran. UNKNOWN on the three probe-less policies
  (standings/integrity/RAG-sync) is *expected* and scored separately — it is
  a coverage gap, not a false negative, until probes exist.
- **Blocked correctness:** mornings where `crawl_daily_games` failed/skipped
  must show dependents BLOCKED, not eligible.
- **Expiry surfacing:** after a >24h scheduler outage (if one occurs), the
  expired identity must appear as MANUAL_REQUIRED within the grace window.

## Known limitations to state in the readout

- **Off-season bias:** December has no games. `crawl_daily_games` succeeding
  trivially (no schedule) proves little about in-season judgement; the
  protocol must be re-run (or at least re-checked) after season start before
  LIMITED is widened. The 7-day window measures *plumbing* correctness now.
- **Detection latency:** one pass per day at 07:05. A 00:00 slot missed at
  03:00 is only judged at 07:05 — by design acceptance, recorded here so
  nobody mistakes the protocol for real-time alerting.
- **Single-host evidence:** registry snapshot and logs live on the scheduler
  host; if the host is unreachable the protocol itself goes UNKNOWN — record
  those days as missing data, not as passes.

## Exit criteria for Gate D → (considering) Gate E

1. Zero false positives and zero false negatives on evidence-backed policies
   across 7 days (or every discrepancy explained by an accepted cause such
   as a mid-pass restart, documented per incident).
2. UNKNOWN share matches the designed expectation (3 probe-less policies).
3. No OBSERVE-attributable job executions, DB writes, or incident creations.
4. PG integration evidence exists (Gate B) — protocol completion alone never
   upgrades Gate E.

## Abort conditions

Any unexpected execution, any conclusive-case mismatch unexplained by
records, ledger corruption, or metrics cardinality surprise stops the
protocol; revert to DISABLED and file the discrepancy as a defect against
the planner/evidence contract before resuming.
