# SCH-03.1 — OBSERVE 7-Day Acceptance Protocol

> **현황 (2026-12-17 갱신)**: 7일 프로토콜은 아직 완료되지 않았다. OBSERVE 모드는 운영에
> 활성화되지 않았고(코드 기본값 `disabled`), Day 1 readout 외에 Days 2–7 증거는 없다.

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

## Day 1 capture — 2026-12-14 07:05 KST (first pass)

Host: Docker `kbo_scheduler`, deployed revision `dab9bce9`,
`RECONCILIATION_MODE=observe`, `source=env` provenance confirmed
2026-12-13. This is Day 1 of 7; the clock started at this tick.

Decisions (12):

| Status | Count | Jobs |
|---|---|---|
| `COMPLETED` | 3 | `crawl_daily_games` (slot 2026-12-14), `crawl_p0_non_game` (2026-12-14), `crawl_p1p2_data` (2026-12-14) |
| `MANUAL_REQUIRED` | 3 | `crawl_daily_games` (2026-12-13 slot), `crawl_p0_non_game` (2026-12-13 slot), `crawl_p1p2_data` (2026-12-13 slot) — all `recovery window expired` |
| `UNKNOWN` | 6 | `compute_standings`, `data_integrity_check`, `sync_rag_incremental` (2026-12-13 and 2026-12-14 slots) — `job does not register completion evidence` |

Scoring against the fixed rules:

- **False positive: 0.** No `MISSING`/`RETRY_ELIGIBLE` was emitted for any
  evidence-backed policy. The three `COMPLETED` verdicts are backed by
  registry `success`/`warning` on the matching slot date.
- **False negative: 0 on evidence-backed policies.** The only `UNKNOWN`
  verdicts are the three designed probe-less policies, scored separately
  as a coverage gap (expected share: 6 of 12 lines = the two visible
  slots × 3 policies). No evidence-backed job was judged `COMPLETED`
  without a registry entry.
- **Blocked correctness: not exercised.** `crawl_daily_games` completed
  (off-season, `warning`), so no dependent was expected to block.
- **Expiry surfacing: observed as designed.** Yesterday's three
  evidence-backed slots surfaced as `MANUAL_REQUIRED`
  (`recovery window expired`) instead of vanishing or being judged
  eligible — the >24h-outage surfacing path, seen here for the
  pre-deployment slots.

Caveats for the readout:

- The three `MANUAL_REQUIRED` rows are yesterday's slots predating this
  deployment, not failures of today's run. They must not be counted as
  Day-1 discrepancies.
- Off-season bias applies in full: `crawl_daily_games` completing with
  `warning` in December proves plumbing, not in-season judgement.
- Ground-truth registry snapshot and metrics snapshot were not captured
  alongside this log excerpt; Days 2–7 must record
  `job_registry.json` (read after the pass), the reconciliation metrics,
  and the ledger file state with each capture. A day without them is
  missing data, not a pass.
