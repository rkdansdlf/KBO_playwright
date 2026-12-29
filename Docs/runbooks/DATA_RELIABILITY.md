# KBO Data Reliability Runbook — Crawl Ledger, DLQ, Snapshot Replay

Last updated: 2026-12-30

This runbook covers the data-reliability subsystem: the **crawl execution
ledger**, the **failure taxonomy**, the **dead letter queue (DLQ)** with
automatic retry/recovery, and **offline snapshot replay / validation /
persistence**.

> **Mutation rule** — every write path is double-gated by an explicit
> `--apply` / `--persist` flag **and** a `KBO_ALLOW_*` environment variable.
> Read-only commands never need a guard. When unsure, run **without** the flag:
> the command validates and previews, then exits without writing anything.

---

## 1. Command surface

### 1.1 Read-only (always safe)

```bash
python3 -m src.cli.kbo dlq status   [--json]   # state summary
python3 -m src.cli.kbo dlq stats    [--json]   # per-status counters + oldest due age
python3 -m src.cli.kbo dlq list     [--status {pending,retrying,resolved,exhausted,ignored}]
                                    [--crawler NAME] [--error-code CODE] [--limit N] [--json]
python3 -m src.cli.kbo dlq show     <dlq_id> [--json]   # letter + replay lineage

python3 -m src.cli.kbo snapshot validate [--snapshot-id N | --limit N] [--fail-on-drift] [--json]
python3 -m src.cli.kbo snapshot replay   [--snapshot-id N | --limit N] [--strict] [--json]
python3 -m src.cli.kbo crawl replay      --run-id <RUN-ID> [--json]
```

### 1.2 Guarded mutations

| Command | Flag | Environment | Denied ⇒ |
| --- | --- | --- | --- |
| `kbo dlq retry\|requeue\|ignore <dlq_id>` | `--apply` | `KBO_ALLOW_DLQ_MUTATION=1` | exit 3, no change |
| `kbo crawl replay --run-id <ID>` | `--apply` | `KBO_ALLOW_CRAWL_REPLAY=1` | exit 3, no change |
| `kbo snapshot replay` (ledger run) | `--apply` | `KBO_ALLOW_SNAPSHOT_REPLAY=1` | exit 3, no change |
| `kbo snapshot replay` (domain tables) | `--persist` | `KBO_ALLOW_SNAPSHOT_PERSIST=1` | exit 3, no change |

`--persist --apply` together requires **both** guards; they are validated
*before* any mutation, so a partial write cannot happen on a guard failure.

### 1.3 Exit codes

| Command | Codes |
| --- | --- |
| `kbo dlq retry\|requeue\|ignore` | `0` ok/preview · `1` not found · `2` invalid state / not due · `3` guard denied |
| `kbo crawl replay` | `0` ok · `1` not found · `2` invalid state · `3` guard denied |
| `kbo snapshot replay` | `0` ok · `1` not found · `2` replay error · `3` guard denied · `4` `--strict` failure/skip |
| `kbo snapshot validate` | `0` ok · `1` not found · `2` replay error · `3` drift (only with `--fail-on-drift`) |

---

## 2. Crawl execution ledger

Every tracked crawl records one `crawl_execution_runs` row via
`track_crawl_run` (`src/services/crawl_run_service.py`), finalized as
`success` / `partial` / `failed` with the counters `records_read`,
`records_written`, `records_failed` and a taxonomy `error_code`.

- The service owns the transaction boundary. Callers working against a
  non-default database must pass `session_factory=` so the ledger row lands in
  the same database as the data.
- Replaying a past run is **independent** of the DLQ: `kbo crawl replay` does
  not mutate DLQ state (`kbo dlq retry` does). Use `crawl replay` to reproduce a
  run, `dlq retry` to work the failure queue.

---

## 3. Dead letter queue

### 3.1 State machine

```text
pending ──retry──▶ retrying ──success──▶ resolved            (terminal)
   │                  │
   │                  ├──retryable failure──▶ pending        (next_retry_at set)
   │                  └──budget exhausted───▶ exhausted ──ignore──▶ ignored (terminal)
   └──ignore──▶ ignored (terminal)

requeue (operator override): ignored | exhausted ──▶ pending   (retry_count preserved)
```

Transitions are enforced in `src/services/crawl_dead_letter_state.py`
(`ALLOWED_TRANSITIONS`); an illegal change raises
`InvalidDlqTransitionError` before any row is mutated. `requeue` is the only
operator path that revives a terminal letter, and it deliberately keeps
`retry_count` so the audit trail counts automatic **and** forced attempts.

### 3.2 Backlog triage

```bash
python3 -m src.cli.kbo dlq status --json          # is anything pending/retrying?
python3 -m src.cli.kbo dlq stats  --json          # oldest due age, per-status counts
python3 -m src.cli.kbo dlq list --status pending --limit 20 --json
python3 -m src.cli.kbo dlq show <dlq_id> --json   # error_code, retry_count, replay lineage

export KBO_ALLOW_DLQ_MUTATION=1
python3 -m src.cli.kbo dlq retry   <dlq_id> --apply                     # pending + due only
python3 -m src.cli.kbo dlq requeue <dlq_id> --apply                     # ignored/exhausted → pending
python3 -m src.cli.kbo dlq ignore  <dlq_id> --reason "…" --apply        # no longer reproducible
```

Decision guide:

| Observation | Action |
| --- | --- |
| `pending`, `next_retry_at` in the future | wait — the retry job owns it |
| `pending` and due, transient code (`FETCH_TIMEOUT`, `RATE_LIMITED`, …) | `retry --apply` (or let the job pick it up) |
| `exhausted` but the root cause is fixed | `requeue --apply` |
| `exhausted`/`pending`, root cause permanent (removed page, retired player, policy block) | `ignore --reason … --apply` — accepted from either status |
| `retrying` and stale (older than `DLQ_STALE_RETRYING_SECONDS`) | recovery job finalizes it; re-check `dlq stats` after the next 30-min tick |

### 3.2b DLQ alerting

Four Prometheus rules cover the queue. All live in
`monitoring/prometheus/alert_rules_crawler.yml`. The first two read the gauges
`publish_dlq_state_metrics()` refreshes after each worker, recovery and operator
batch; the last two read the sweep's own heartbeat.

| Alert | Condition | Severity | First response |
| --- | --- | --- | --- |
| `KboDlqRecoveryStalled` | `kbo_crawl_dlq_stale_retrying_letters > 0` for 1m | critical | a letter outlived the staleness cutoff — recovery itself stopped. Check the `crawl_dead_letter_recovery` job ran, then `dlq list --status retrying` |
| `KboDlqBacklogAgeHigh` | `kbo_crawl_dlq_oldest_due_age_seconds > 86400` for 30m | warning | the drain is not keeping up. `dlq stats` for queue depth, then raise the retry batch limit or fix the failing crawler |
| `KboDlqSweepStalled` | `time() - kbo_crawl_dlq_last_successful_sweep_timestamp > 7200` for 10m | critical | **nobody is looking.** The two rules above are reading frozen gauges. Check the recovery job and DB reachability first — do not trust the queue numbers until a sweep has succeeded |
| `KboDlqSweepFailing` | `increase(kbo_crawl_dlq_sweep_failures_total[30m]) > 0` for 10m | warning | the DB is reachable but the queue read is not. `dlq stats` directly, because the gauges can look healthy while frozen |

The first two answer different questions and need different responses: a
*stranded* letter means a worker died mid-replay, while an *aged* backlog means
the worker is fine and the queue is growing faster than one pass per 10 minutes
drains it.

The last two exist because the first two could both stay silent while the queue
was in an unknown state. A sweep that cannot reach the database leaves the
gauges at their **previous** values rather than zeroing them, so "the queue is
empty" and "nobody could look" produced an identical dashboard. The heartbeat is
what separates them:

- `kbo_crawl_dlq_last_successful_sweep_timestamp` — Unix time of the last
  successful read, or 0 when none has run. It is recorded *only* after a read that
  completed; a failed read increments the counter below and leaves the timestamp
  alone, because the last known good reading is the only evidence left when the
  current one is missing.
- `kbo_crawl_dlq_sweep_failures_total` — sweeps that could not read the queue.
  Distinct from `kbo_crawl_dlq_failures_total`, which counts failures *found in*
  the queue. This counts times the queue itself was unreadable, which is the case
  that leaves every other gauge frozen and is therefore the least visible.

The 2h stall window is four times the 30-minute recovery tick. It is deliberately
loose: the condition is "the observer is gone", a busy maintenance window can
defer a tick past one interval, and paging on every deferral trains the reader to
ignore the rule. Not yet calibrated against production — the tick interval is the
basis, not a measurement (BUG-002).

Note the asymmetry in severity. `KboDlqSweepStalled` is critical because nothing
downstream can be trusted while it fires. `KboDlqSweepFailing` is only a warning
because its usual cause — an unreachable database — already pages through
`KBODatabaseUnavailable`; two criticals for one outage is how a page becomes
noise. What the warning adds is the narrower case: the database is up and this
read still is not.

Thresholds, and what they are worth:

- `> 0` for stranded letters is not a tunable. One stranded letter is already a
  stopped recovery; there is no healthy amount of stranded work. A rate-based
  threshold would need a baseline, and the baseline for this condition is the
  thing being investigated.
- The 24h backlog age was derived from the retry schedule
  (`RETRY_SCHEDULE = (60, 300, 900, 3600)` across a 5-attempt budget), **not**
  from production data — none was available when the rule was written (BUG-002).
  Re-measure `kbo_crawl_dlq_oldest_due_age_seconds` over a real week before
  treating it as calibrated.

Three further DLQ series are exported and deliberately unread by any rule —
`kbo_crawl_dlq_letters`, `..._due_letters`, `..._failures_total`,
`..._retry_attempts_total`, `..._retry_outcomes_total`,
`..._recovery_actions_total`. Each is registered as an exemption with a reason
in `tests/monitoring/test_crawler_alert_rules_contract.py`, so adding a new
unread DLQ series fails CI instead of joining the silent ones.

Firing behaviour is asserted, not assumed:
`monitoring/prometheus/tests/crawler_alert_dlq_test.yml` (30s interval, for the
1m rule), `crawler_alert_dlq_backlog_test.yml` (30m interval, for the 30m rule)
and `crawler_alert_dlq_sweep_test.yml` (heartbeat, including the never-set case
and a healthy sweep that must stay quiet). Each has a firing case and quiet
cases, including the exact-threshold boundary. Run any of them with:

```bash
promtool test rules monitoring/prometheus/tests/crawler_alert_dlq_test.yml
```

#### Queue state is also an incident, separately from the check

The recovery job opens `scheduler:crawl_dead_letter_recovery:*` when **the check**
misbehaves, and `dlq:*` when **the queue** is in a bad state. The split matters
because the two need different responses and one incident key cannot say both.

| Incident key | Opens when | Resolved by |
| --- | --- | --- |
| `dlq:stranded_retrying` | a letter outlived `DLQ_STALE_RETRYING_SECONDS` | the recovery job acting on it |
| `dlq:backlog_age` | the oldest due letter passed 24h | the drain catching up |
| `dlq:exhausted` | a letter spent its retry budget | an operator: `dlq retry` or `dlq ignore` |

`dlq:exhausted` is an `ERROR` rather than a `WARNING` for the same reason the
severity split exists above: unlike the other two it does not clear itself. The
retry budget is spent and only `kbo dlq retry <dlq_id> --apply` (guarded by
`KBO_ALLOW_DLQ_MUTATION=1`) or `kbo dlq ignore` changes it.

Read them with:

```bash
python3 -m src.cli.kbo incidents list --state active --source recovery --json
```

A healthy reading reconciles the whole `dlq:` namespace rather than staying
silent, so a recovered queue closes its own incident instead of waiting for the
manual `incidents resolve` in §4.2.

**An operator mutation does the same.** `dlq retry`, `requeue` and `ignore` all
re-derive the incidents from the reading after the mutation commits, so
answering `dlq:exhausted` closes it immediately rather than leaving the alert
open until the next 30-minute recovery tick. A queue that could not be read
derives nothing — reconciling against a reading nobody took would *close*
incidents for conditions that were never evaluated.

### 3.2c Sustained-partial alerting

One rule covers the quietest failure mode in the crawl family: a crawler that
keeps recording `partial` -- some sources failing while others succeed. It is
quiet by construction for the other rules, because the surviving sources keep
writing (so `KboCrawlerWriteDrop` usually stays healthy) and `partial` is a
success for the ledger. It is no longer invisible to `KboCrawlerNoRecentSuccess`,
which thresholds on full success (§3.2h), but that rule waits two of the
crawler's own cycles; this one is the early rung at 24h. "One source of three
quietly fails" is exactly that shape.

| Alert | Condition | Severity | First response |
| --- | --- | --- | --- |
| `KboCrawlerSustainedPartial` | `increase(kbo_crawl_runs_total{status="partial"}[24h]) > 0` unless a success increased in the same window, for 30m | warning | a crawler landed runs but none completed. Check that crawler's per-source results; if it enqueues DLQ letters, `python3 -m src.cli.kbo dlq list --status pending` shows what is still failing |

Why the shape is what it is:

- The success side uses `unless`, not `== 0`: a crawler that has never recorded
  a success has no success series, and `increase()` over a missing series yields
  no sample to compare -- the longest-running degradation would be the one the
  rule stays silent for.
- The 24h window follows the daily pipeline cadence (00:00-06:45 KST), the same
  schedule-derived choice as `KboDlqBacklogAgeHigh`. It also gives a daily
  crawler one full cycle of grace: after a single partial day, yesterday's
  success is still inside the window and nothing pages. No production sample was
  available when the rule was written (BUG-001) -- re-measure before treating
  the window as calibrated.
- Dropping `partial` from `SUCCESS_STATUSES` was deliberately **not** done: it
  would reclassify a working crawler as an outage and change the meaning of the
  existing critical. The detection is an added warning instead (BUG-001 in
  `Docs/certification/bug-hunt/BH0_CONTRACTS.md`).

Firing behaviour is asserted, not assumed:
`monitoring/prometheus/tests/crawler_alert_partial_test.yml` (1m interval, for
the 30m rule) covers sustained partials firing, the missing-success-series case,
the `for:` hold-back, and mixed/healthy staying quiet:

```bash
promtool test rules monitoring/prometheus/tests/crawler_alert_partial_test.yml
```

### 3.2e A source that is never consulted

`KboCrawlerSourceNeverConsulted` (warning) fires when a crawler keeps running
but has not actually asked its source for 48 hours.

It exists because of how a compliance skip is recorded. A run that robots.txt or
the compliance policy refuses is written as `success` — deliberately, because
nothing failed — and `success` is in `SUCCESS_STATUSES`, so it also advances
`kbo_crawl_last_success_timestamp`. `KboCrawlerNoRecentSuccess` therefore cannot
see a crawler that is skipped on *every* run: the freshness gauge is refreshed by
the very runs that collected nothing.

**Measured in production (2026-10-10):** `roster_transactions` and
`player_movement` were skipped on every run, while their domain tables held no
rows after 2026-08-16. Eight weeks of nothing collected, and no alert could see
it. `source_limited` was also the only checkpoint outcome ever written.

The rule reads `kbo_crawl_last_source_consulted_timestamp`, which only a run that
actually asked sets — a skipped run deliberately does not touch it, because
setting it there would reproduce the defect. `kbo_crawl_source_limited_total`
breaks the same condition down by reason once the alert has fired, so the first
question ("why") has an answer.

| Signal | Question it answers |
| --- | --- |
| `kbo_crawl_last_success_timestamp` | did the run finish successfully or partially? |
| `kbo_crawl_last_full_success_timestamp` | did a run finish **clean**? (what the freshness rule thresholds, §3.2h) |
| `kbo_crawl_last_source_consulted_timestamp` | did it actually ask the source? |
| `kbo_crawl_source_limited_total{reason}` | why not, if it did not |

**What to do when it fires.** It is a warning, not a critical, because being
blocked by policy is not the same as being broken. Read the reason label:

```bash
python3 -m src.cli.kbo dlq stats          # unrelated, but confirms the DB path
```

then decide, and record the decision here:

- `compliance_blocked` / `kbo_robots_blocked` **accepted** — the source is
  intentionally off-limits. Add it to `Docs/references/KNOWN_LIMITATIONS.md` so
  the next reader knows the silence is chosen, and expect this alert to keep
  firing (it is the record that the choice is still in force).
- **not acceptable** — the data is needed, so a permissioned route or a
  different source has to be found. Until then the table is stale and anything
  reading it is reading August.

Thresholds, and what they are worth:

- 48h rather than 7d: these crawlers run daily, so two missed days is a change
  in behaviour rather than a blip. Not yet calibrated against a real recovery
  (BUG-014) — the cadence is the basis, not a measurement.
- The run guard is `kbo_crawl_last_run_timestamp` against the crawler's own
  period (§3.2h), not the 6-hour `increase()`: a counter window shorter than the
  period was closed most of the time, so a crawler skipped for weeks produced a
  warning that resolved and reopened every day. A crawler that stopped running
  entirely is `KboSchedulerJobNotRunning`'s business, and reporting it here as
  well would raise two alerts for one condition.

Firing behaviour is pinned by
`monitoring/prometheus/tests/crawler_alert_source_limited_test.yml` — a crawler
skipped for days, one still asking, one that stopped running, one that stopped
45h ago (still inside the two-cycle guard, so still judged), one that skipped
once and resumed, a brand-new crawler whose gauge has never been set, and an
exempt crawler with no published interval.

### 3.2d Sustained-partial alerting — measured, and its premise does not hold

`KboCrawlerSustainedPartial` reads `kbo_crawl_runs_total{status="partial"}`.
Measured against production on 2026-10-09, over every run the ledger has
recorded since it began (1093 runs, 2026-09-29 onward):

| status | runs |
| --- | --- |
| `success` | 1088 |
| `failed` | 5 |
| `partial` | **0** |

The status has never been written. Not rare — absent. So the rule cannot be
calibrated, because there is no sample of the condition it detects: the 24h
window and the `> 0` threshold are both currently unexercised, and no amount of
production observation will change that until a partial run exists.

#### The partial path is proven; production has simply not exercised it

Worth being precise about, because the obvious next inference -- "the branch is
unreachable, so the rule watches nothing" -- is wrong and was checked before
being recorded. All five crawlers that can set `partial` have tests that drive
the mixed outcome and assert `status == "partial"`: `kbo_event` (one of seven
pages failing), `award` (one of two sources failing), `food` and `parking` (one
team failing), `player_movement` (one year failing). The branch is exercised on every
CI run.

So the zero is a fact about the field, not about the code. Every failure
production has recorded was total rather than partial -- all five failed runs
wrote nothing (`records_written=0`), which is what sends them to `failed`
instead. Until a mixed failure happens in production, the rule is *unvalidated*
rather than *calibrated*, and no re-measurement will change that.

#### Why this is not "the rule is fine, nothing is happening"

The six crawlers that record runs *do* have a partial path in code — `food`,
`parking`, `kbo_event`, `player_movement` and `award` all set
`RUN_STATUS_PARTIAL`. They have simply never taken it, because the failures
observed so far are total rather than partial: all five failed runs wrote
nothing (`records_written=0`), so they landed in the `failed` branch.

That is a fact about the data, not about the rule. The condition it watches for
is the dangerous one — *some* sources failing while others succeed — and the
ledger has no evidence it has ever happened. Either production is healthy, or
the partial path is unreachable in practice. **This measurement cannot tell
those apart**, and neither can the alert: a rule watching a status nothing
produces cannot distinguish "healthy" from "never fires".

#### What would make this measurable

- A crawler whose per-unit work is genuinely mixed in the field. `kbo_event`
  sweeps seven independent pages and fails per page, so it is the most likely
  producer; `food`/`parking` fail per team for the same reason.
- Until then, the honest description of this rule is *unvalidated*, not
  *calibrated*. Re-measure once a partial run exists; the 24h window is still
  the right starting point because it follows the daily pipeline cadence.

#### Related: the ledger cannot record a partial for the one path that most needs it

`RUN_INTERRUPTED` runs were absent entirely before `b2f3bc27`, which is why
`crawl_execution_runs.id=37` sat in `running` from 2026-10-03 until the sweeper
first ran. That row is now `failed` with `RUN_INTERRUPTED` and a `finished_at`
of 2026-10-09 12:00:00 — **the sweep working in production**, not a pending
deploy check.

--- | --- | --- | --- |
| `KboCrawlerSustainedPartial` | `increase(kbo_crawl_runs_total{status="partial"}[24h]) > 0` unless a success increased in the same window, for 30m | warning | a crawler landed runs but none completed. Check that crawler's per-source results; if it enqueues DLQ letters, `python3 -m src.cli.kbo dlq list --status pending` shows what is still failing |

Why the shape is what it is:

- The success side uses `unless`, not `== 0`: a crawler that has never recorded
  a success has no success series, and `increase()` over a missing series yields
  no sample to compare -- the longest-running degradation would be the one the
  rule stays silent for.
- The 24h window follows the daily pipeline cadence (00:00-06:45 KST), the same
  schedule-derived choice as `KboDlqBacklogAgeHigh`. It also gives a daily
  crawler one full cycle of grace: after a single partial day, yesterday's
  success is still inside the window and nothing pages. No production sample was
  available when the rule was written (BUG-001) -- re-measure before treating
  the window as calibrated.
- Dropping `partial` from `SUCCESS_STATUSES` was deliberately **not** done: it
  would reclassify a working crawler as an outage and change the meaning of the
  existing critical. The detection is an added warning instead (BUG-001 in
  `Docs/certification/bug-hunt/BH0_CONTRACTS.md`).

Firing behaviour is asserted, not assumed:
`monitoring/prometheus/tests/crawler_alert_partial_test.yml` (1m interval, for
the 30m rule) covers sustained partials firing, the missing-success-series case,
the `for:` hold-back, and mixed/healthy staying quiet:

```bash
promtool test rules monitoring/prometheus/tests/crawler_alert_partial_test.yml
```

### 3.2f A policy block is not a fetch error

Every crawler consults `compliance.is_allowed` before fetching, and since
2026-08-05 KBO's `robots.txt` answers `Disallow: /` for `*` — the entire site.
What a crawler does with that refusal is what this section is about.

**The rule: a refusal is recorded as `source_limited`, not as a failure, and
never as a dead letter.**

| Recorded as | Meaning | Retryable |
| --- | --- | --- |
| `success` + `checkpoint.outcome="source_limited"` | the policy refused us; nothing was asked | n/a — nothing to retry |
| `failed` + `FETCH_HTTP_ERROR` + DLQ letter | **wrong for a refusal**: no HTTP request was made | no retry can succeed |

Measured before the fix: `preview_crawler` recorded 459 refusals as
`FETCH_HTTP_ERROR` and produced 89 dead letters, 77 of them exhausted — from runs
that could never have succeeded (BUG-015). Those letters are what
`dlq:exhausted` was reporting.

**Why it is not merely cosmetic.** A refusal classified as a fetch error sends an
operator looking for a network fault, fills the retry queue with letters that
cannot drain, and spends the retry budget that real transient failures need. The
queue is a triage tool; a policy decision in it is noise that hides signal.

**How to tell them apart:**

```bash
python3 -m src.cli.kbo dlq list --status exhausted
python3 -m src.cli.kbo incidents list --state active --source recovery
```

If the letters carry `FETCH_HTTP_ERROR` and name a crawler whose source is
`koreabaseball.com`, the cause is almost certainly the robots policy rather than
a network fault. Confirm against the saved snapshots rather than guessing —
`docs/robots/` holds every robots.txt the compliance layer has read, so the
change history is recoverable:

```bash
ls docs/robots/ | tail -3 | xargs -I{} cat docs/robots/{}
```

**Blocked letters already in the queue.** They are not actionable by retry, so
`dlq ignore --reason "robots policy" --apply` is the accurate disposition (it
needs `KBO_ALLOW_DLQ_MUTATION=1`). Do not requeue them: the same refusal is
waiting.

**What is still open.** 24 of the 26 compliance-checking crawlers use
`koreabaseball.com` as their source, and the site is closed to generic agents.
Whether that is acceptable is an operator decision recorded in
`Docs/references/KNOWN_LIMITATIONS.md`. The advisory alert for it is
`KboCrawlerSourceNeverConsulted` (§3.2e).

### 3.2g Retrying a policy block cannot succeed

Two facts have to be held together, and holding only one of them produced 91
exhausted letters in production.

**The letter.** A policy block used to be recorded as `FETCH_HTTP_ERROR` with a
retryable dead letter, so the retry worker spent five attempts per letter on a
decision no attempt can change (BUG-015). New runs record `source_limited` and
queue nothing, so the flow has stopped at the source.

**The retry verdict.** `_outcome_from_persisted_run` decided success from the
stored run's status alone. A policy skip is stored as `success` — nothing failed
— so a retried letter would have resolved as *recovered* while nothing was
collected. That is the opposite error and it was live in the other direction:
the incident would close over a gap that is still there (BUG-016).

A policy skip is now reported as a non-retryable outcome
(`FETCH_BLOCKED`), which does two things: it does **not** resolve the letter, and
`_schedule_next_attempt` terminates it as `exhausted` immediately rather than
walking the budget down. Terminating is correct — the letter is not actionable —
and doing it without spending attempts is what stops a policy decision from
looking like a chronic failure.

#### Clearing the letters that are already queued

```bash
python3 -m src.cli.kbo dlq list --status exhausted --limit 200   # review first
python3 -m src.cli.kbo dlq ignore <dlq_id> --reason "robots policy" --apply
```

`ignore` accepts `exhausted` as well as `pending`; the CLI previously accepted
only `pending` while the lifecycle allowed both, so the recovery named above was
rejected by the caller's own precheck (BUG-016). `KBO_ALLOW_DLQ_MUTATION=1` is
required.

**Do not reach for `retry` or `requeue` first.** `retry` only accepts `pending`,
and both exist for a cause that has been *fixed*. A robots refusal is not a
cause you fix in the queue — if the block itself is resolved, the next scheduled
run collects the data and no letter is needed.

Firing behaviour and the verdict are pinned by
`tests/services/test_replay_source_limited_verdict.py` and
`tests/cli/test_dlq_operator_cli.py`.

### 3.2h Freshness is measured in the crawler's own period

Two rules read the outcome of the last run rather than a fixed window:

| Alert | Condition | Severity |
| --- | --- | --- |
| `KboCrawlerNoRecentSuccess` | `time() - kbo_crawl_last_full_success_timestamp > 2 * kbo_crawl_expected_interval_seconds` **and** the last run is inside the same window | critical |
| `KboCrawlerRecentFailure` | `kbo_crawl_last_failure_timestamp >= kbo_crawl_last_run_timestamp` **and** the last run is inside the window | warning |

**Six hours was the defect, not the threshold.** The freshness rule used
`increase(kbo_crawl_runs_total[6h]) > 0` as its guard and a flat `21600`
threshold. No scheduled crawler fits inside six hours: measured against the run
ledger on 2026-10-19, `food` and `seat` each run once a day. Those crawlers were
therefore judged for the six hours after their run and silent for the other
eighteen — the alert resolved and reopened every day, and the eighteen quiet
hours read as health. A constant cannot be right for a set that contains daily,
weekly and ten-minute crawlers.

`kbo_crawl_expected_interval_seconds` replaces the constant. It is published once
at scheduler start from the trigger of the job that starts the crawler — the
mapping lives in `CRAWLER_JOBS` in `src/monitoring/crawler_cadence.py`, and the
value is `expected_interval_seconds()` from `src/scheduler/cadence.py`, the same
function §5.1 describes. Moving a job's cron moves the alert window with it,
because nothing restates the period.

The old guard had the same shape of problem: a counter window shorter than the
period is a guard that is usually closed. Both rules now ask "is the last run
recent" against the crawler's own period instead.

#### Four timestamps, four questions

| Gauge | Question |
| --- | --- |
| `kbo_crawl_last_run_timestamp` | when did anything finish, whatever the outcome? |
| `kbo_crawl_last_full_success_timestamp` | when did a run finish **clean**? |
| `kbo_crawl_last_partial_success_timestamp` | when did a run finish with rejected records? |
| `kbo_crawl_last_failure_timestamp` | when did a run end in anything else? |

`kbo_crawl_last_success_timestamp` (success **or** partial) is kept for "did
anything land at all" and for the dashboards, but no rule thresholds on it any
more: a crawler stuck on `partial` advances it forever, so a rule reading it
cannot see the case it exists for.

- **`last_full_success`, not `last_success`.** `partial` is a success for the
  ledger and stays one — reclassifying it would report a working crawler as an
  outage. The freshness rule asks a narrower question, and a crawler stuck on
  partial reaches the critical only after two of its own cycles. The warning
  rung that fires first is `KboCrawlerSustainedPartial` (§3.2c).
- **A crawler that never succeeded exposes `0`**, so its age is huge and it
  fires from its first recorded run instead of staying silent.
- **`last_run` guards both rules** because a crawler that stopped running is
  `KboSchedulerJobNotRunning`'s question (§5.1). Without the guard, every
  retired crawler would page forever.
- **`KboCrawlerRecentFailure` exists because the critical waits.** One failed
  run after a good one leaves yesterday's clean success inside the window, and
  that grace is deliberate: a 06:45 failure is usually replayed from the dead
  letter queue within minutes. What was missing was the reading when the grace
  runs out — `last_failure >= last_run` says the most recent terminal result is a
  failure, and it clears the moment a later run succeeds. Warning, not critical,
  because a retry may still fix it.

#### Crawlers that are not judged

`NOT_SCHEDULED` in `src/monitoring/crawler_cadence.py` lists the crawlers with no
periodic local collection, with the reason: `awards` (monthly, CI
`periodic_extras.yml`), `kbo_event` and `realtime_issue` (CLI dispatch),
`player_batting_all_series` / `player_pitching_all_series` (weekly, CI), and
`snapshot_replay` (follows a recording, not a calendar). Their runs happen in a
process Prometheus does not scrape, so no window here could describe them. The
rules skip a crawler whose interval was never published — the absence of a
period is not a period of zero.

**When one fires.** Read the ledger before the metric:

```bash
python3 -m src.cli.kbo dlq list --crawler <crawler> --status pending
```

then `kbo_crawl_last_partial_success_timestamp` next to
`kbo_crawl_last_full_success_timestamp` — a partial that keeps landing while no
clean run does is the "one source of three" shape, and the per-source results in
the run entry say which one.

Firing behaviour is pinned by
`monitoring/prometheus/tests/crawler_alert_freshness_test.yml` (fires 20h after a
daily crawler's run, the case the 6h window could not express; quiet for a
healthy daily run, a weekly crawler inside its window, a stopped crawler and an
exempt crawler) and
`monitoring/prometheus/tests/crawler_alert_recent_failure_test.yml` (fires on a
failed latest run, stays quiet after a later success, on an old failure, on a
partial last run and without a published cadence):

```bash
promtool test rules monitoring/prometheus/tests/crawler_alert_freshness_test.yml
promtool test rules monitoring/prometheus/tests/crawler_alert_recent_failure_test.yml
```

### 3.3 Retry policy

`src/services/crawl_retry_policy.py`:

- backoff schedule `RETRY_SCHEDULE = (60, 300, 900, 3600)` seconds;
- `DEFAULT_MAX_RETRIES = 5` (a letter may carry its own budget); the schedule
  index is clamped, so a larger budget repeats the final delay instead of
  raising;
- only codes in `RETRYABLE_CODES` are retried — a non-retryable code goes
  straight to the terminal path. Do **not** widen this set casually.

### 3.4 Coverage caveat (important)

An empty DLQ does **not** mean "no failures". Dead letters are enqueued only by:

- `src/crawlers/award_crawler.py`
- `src/crawlers/roster_transaction_crawler.py`
- `src/crawlers/schedule_crawler.py`
- `src/crawlers/team_history_crawler.py`
- `src/crawlers/player_movement_crawler.py`
- `src/crawlers/kbo_event_crawler.py`
- `src/crawlers/parking_crawler.py`
- `src/crawlers/food_crawler.py`
- `src/services/game_collection_service.py`

Other crawlers' failures are recorded in the ledger but never enter the DLQ.
`src/crawlers/adoption_matrix.py` reports per-module `dead_letter` ownership —
use it to see which crawlers are actually covered before trusting DLQ silence.

---

## 4. Snapshot replay, validation, and drift

Snapshots are re-parsed from the **content-addressed artifact** recorded at
crawl time — no network access. Raw artifacts are read-only evidence.

### 4.1 Pre-check before trusting any drift result

1. **Evidence root** — artifacts must live under `evidence_root()`
   (`CRAWL_EVIDENCE_DIR`, default `data/crawl_evidence`). Replay refuses any
   stored path outside that root, so a misconfigured root shows up as
   `success=false` for **every** snapshot — not as drift. Verify before
   concluding "the parser broke":

   ```bash
   python3 -c "from src.repositories.crawl_evidence_repository import evidence_root as e; r=e(); print(r, r.exists(), len([p for p in r.rglob('*') if p.is_file()]))"
   ```

2. **Artifact freshness** — compare the newest artifact mtime with the crawl
   cadence. If nothing has been captured recently, the drift check has nothing
   meaningful to say, and a silent capture outage is the real incident.

### 4.2 Drift

`kbo snapshot validate` compares the re-parsed record count against the
`parsed_records` baseline captured at crawl time — i.e. it detects **parser
regression against unchanged input**.

```bash
python3 -m src.cli.kbo snapshot validate --limit 100 --json
python3 -m src.cli.kbo snapshot validate --snapshot-id 123 --json
python3 -m src.cli.kbo snapshot validate --limit 100 --fail-on-drift   # gate: exit 3
```

Fields: `total`, `with_baseline`, `drifted`, `matched`, `unknown_baseline`,
`failed`, `drifted_ids`, `failed_ids`.

- `unknown_baseline` means the snapshot predates baseline capture — it is
  reported but **never** counted as drift. Read §4.2a before treating a low
  `drifted` as good news: a high `unknown_baseline` makes the gate blind.
- `drifted` means the parser produced a different record count for identical
  bytes → fix the parser, then re-validate.
- `failed` means replay itself could not run (missing artifact, no registered
  parser, path outside the evidence root). Investigate `error` first; drift
  numbers are meaningless while `failed` is high.
- Gate semantics: `ok = drifted <= SNAPSHOT_DRIFT_MAX and failed <= SNAPSHOT_DRIFT_FAIL_MAX`.

### 4.2a Why a snapshot may have no baseline (read before trusting `drifted`)

The drift gate compares a re-parse against a baseline held in
`capture_metadata["parsed_records"]`, and **that column is written only at crawl
time** — by the crawler's own snapshot capture. `persist_snapshot`'s
`_mark_status` writes `parser_version` and `error_message` and nothing else.

So a snapshot has no baseline whenever it was not produced by a crawl:

| baseline | re-parsed | delta | counted as drift |
| --- | --- | --- | --- |
| absent | 4 | `None` | **no** |
| 4 | 4 | 0 | no |
| 7 | 4 | −3 | yes |
| non-integer | 4 | `None` | **no** |

The last row matters: a malformed baseline is treated as *absent*, not as an
error, so it also lands in `unknown_baseline` rather than `failed`.

**This is intended, not a gap.** Recording "today's parser output" as the
baseline for a re-parse would make the parser compare against itself, which
cannot detect drift in principle. Not judging is the honest answer; a
fail-closed rule would instead lock the gate every day over snapshots that have
nothing to compare.

What it costs is easy to misread. `kbo snapshot replay --persist` produces
snapshots with no baseline by construction, so a run of that produces rows that
**structurally cannot be judged**. If `unknown_baseline` is large, `drifted = 0`
means "nothing was compared", not "nothing changed". Check the ratio:

```bash
python3 -m src.cli.kbo snapshot validate --limit 100 --json \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(f"with_baseline={d["with_baseline"]} unknown={d["unknown_baseline"]} drifted={d["drifted"]}")'
```

Only `with_baseline` carries a verdict. The daily summary reports
`with_baseline=0` alongside `SNAPSHOT_DRIFT_MAX=0` and passes, which is correct
and easy to misread as a clean result.

The one gap that is *not* intended: a snapshot left at `parse_status='pending'`
by a crash between the last record commit and `_mark_status` has finished domain
rows but never reaches `done`. Nothing filters on `parse_status`, so it enters
the drift sample and contributes to `with_baseline=0` for the wrong reason. See
`tests/services/test_snapshot_persist_crash_window.py` (BUG-007).

### 4.3 Replay and persist

```bash
# read-only: show what the current parser produces
python3 -m src.cli.kbo snapshot replay --snapshot-id 123 --json

# record ledger runs for recent snapshots (ledger only, no domain writes)
export KBO_ALLOW_SNAPSHOT_REPLAY=1
python3 -m src.cli.kbo snapshot replay --limit 50 --apply

# write parsed records into the domain tables — HIGHEST RISK, idempotent upsert
export KBO_ALLOW_SNAPSHOT_PERSIST=1
python3 -m src.cli.kbo snapshot replay --snapshot-id 123 --persist --strict
```

- `--strict` exits `4` when any snapshot fails or is skipped — use it in gates.
- Records are committed **one record per transaction**. A row that violates a
  constraint is counted as `failed` while its clean siblings are still saved,
  and `parse_status` becomes `partial` (not `done`). Re-running is idempotent,
  so a `partial` result is safe to retry.

---

## 5. Scheduled jobs

| Job id | Trigger | Lock | `max_instances` | Notes |
| --- | --- | --- | --- | --- |
| `crawl_dead_letter_retry` | every 10 min | `MAINTENANCE_LOCK` | 1 | works up to `DLQ_RETRY_BATCH_SIZE` due letters per pass (default 5); alerts on `exhausted`/`errored` |
| `crawl_dead_letter_recovery` | every 30 min | `MAINTENANCE_LOCK` | 1 | rescues stale `retrying` letters, finalizes interrupted replay runs |
| `snapshot_drift_check` | daily 06:45 | `MAINTENANCE_LOCK` | 1 | validates `SNAPSHOT_DRIFT_SAMPLE_LIMIT` snapshots; opens a single `drift:snapshot` incident |

`DLQ_RETRY_BATCH_SIZE` can be set to a positive integer to tune the retry batch;
invalid values use the default, and values below 1 are clamped to 1. Batching
spreads a backlog across scheduler ticks instead of holding `MAINTENANCE_LOCK`
for one unbounded sweep. It bounds the number of letters, not wall-clock time:
individual replay handlers must still have bounded network timeouts.

The three jobs are registered in `src/scheduler/registry.py`; confirm registration
in `logs/scheduler.launchd.err.log` (`Registered job: crawl_dead_letter_retry`).

### 5.1 Scheduler liveness — cessation and the skips that look like success

Every other rule in this repository's alert files is conditioned on *activity*:
a left side such as `increase(...) > 0`, or a counter that has to move. Those
are exactly the series a stopped scheduler stops producing — the window ages the
last increment out and *resolves* the alert the job had raised. Collection
stopped across most crawlers on 2026-10-13 and no rule reported it, which is the
failure this section exists for.

Three rules watch silence. All live in
`monitoring/prometheus/alert_rules.yml`, group `kbo_scheduler_alerts`:

| Alert | Condition | `for` | What it means |
| --- | --- | --- | --- |
| `KBOSchedulerDown` | `up{job="kbo-scheduler"} == 0` | 10m | Prometheus has not scraped the scheduler for ten minutes. **Check this one first**: the same metric server feeds every other scheduler rule, so their silence during this alert is not health |
| `KBOSchedulerJobNotRunning` | `time() - kbo_scheduler_job_last_run_timestamp > 1.5 * kbo_scheduler_job_expected_interval_seconds` | 15m | The process is up and answering scrapes, but one job has stopped firing — skipped, wedged, or dropped from the schedule |
| `KBOSchedulerJobSkipped` | `kbo_scheduler_job_consecutive_skips > 0` | 1h | The process is up and the job is still firing, but a pre-flight gate returns before the job body, so every tick does nothing. The heartbeat stays fresh and APScheduler records each skip as a success — this rule is the only signal that separates "ran" from "was skipped" |

#### The three gauges

The rules read series the scheduler publishes about itself:

- `kbo_scheduler_job_last_run_timestamp{job_id}` — stamped on
  `EVENT_JOB_SUBMITTED` (`src/scheduler/metrics.py`), which sits *ahead of* the
  DB and lock gates. The stamp therefore means "the job was handed to the
  executor", not "the job did work". It is also **seeded at registration** with
  the process start time, so the gauge exists before a job's first firing:
  "never ran" shows up as staleness rather than as a missing series (`absent` is
  the one state the rule cannot see, and the seed removes it).
- `kbo_scheduler_job_expected_interval_seconds{job_id}` — the cadence the job
  declares, derived from its APScheduler trigger by `src/scheduler/cadence.py`
  and published by `_publish_job_cadence_contract()` immediately before
  `scheduler.start()` (`src/scheduler/registry.py`). The enumeration is
  `scheduler.get_jobs()`, the only point that sees every registered job,
  including the ones registered as bare functions.
- `kbo_scheduler_job_consecutive_skips{job_id}` — zeroed by every run that
  executed, success or failure, and incremented by every run a pre-flight gate
  skipped (`_with_db_fail_fast_guard`, `_with_lock_skip_guard`). The gate records
  the skip on a thread-local (`note_gate_skip`) and the lifecycle listener reads
  it when the run completes, because only the listener holds the *registered* job
  id: the gate knows the function's name, and `crawl_daily_games_job` registers
  as `crawl_daily_games`. A value above zero therefore means "the last attempt
  did no work" — one tick of contention clears itself on the next tick, and a
  value that stays up is a job that is not recovering.

#### The cadence is the longest gap, not the average

A job that fires every ten seconds between 12:00 and 22:00 has two gaps — the
ten seconds and the fourteen hours overnight. A rule built on the short one
would page every night about a job that is behaving exactly as scheduled.
Counting the quiet stretch is what lets one rule serve a monthly job and an
every-15-minute job with no fixed window and no exemption list. The derivation
is deterministic and takes no start time into account:

| Trigger shape | Cadence |
| --- | --- |
| `day_of_week` set, not `*` | 604800 (one week) |
| otherwise `day` set, not `*` | 2678400 (31 days) |
| otherwise | `quiet_hours * 3600 + max(3600 / (minutes * seconds), 1)`, cron fields counted as written |
| unreadable trigger | `0` — "no cadence known" |

`0` is the deliberate failure direction: the comparison has no right side and
the rule stays quiet. Collapsing an unknown cadence into the tightest window
would turn a job nobody understands into an alert that fires all day. The cost
is that such a job is unmonitored, which is why the registration path is
contract-tested to publish a cadence for every job it registers.

Measured for reference: every-15-minute job `900`, business-hours crawlers
`36900`, daily `86400`, weekly `604800`, monthly `2678400`.

`1.5 *` turns the interval into a window: a daily job must miss a full day (36h)
before it fires, an every-15-minute job must miss two ticks (22.5m). Loose
enough that a long maintenance window is not a page, tight enough that a day of
silence is.

#### Silence is ambiguous — check the deployment first

A rule that was never loaded cannot fire, and a gauge that was never exported
leaves `KBOSchedulerJobNotRunning` quiet for a reason that has nothing to do with
the scheduler. Both were true on 2026-10-19: the rules and gauges below were
already on `origin/main` while the running stack was an older build. Treat the
silence as a question, not as an answer:

```bash
# from anywhere that can reach the deployment's Prometheus
curl -sG --data-urlencode 'query=count(kbo_scheduler_job_last_run_timestamp)' \
    http://<prometheus>:9090/api/v1/query                 # empty => not deployed
curl -s http://<prometheus>:9090/api/v1/rules | grep -c KBOSchedulerJobNotRunning
```

An empty first result is the signature to look for: the series is **absent from
the scrape** rather than stale, which is the one state the rule itself cannot
see. `kbo_scheduler_job_total` is the control — if it carries a series per
registered job while the cadence gauges are missing, scraping is fine and the
*build* is older, not the metric server.

Record three facts separately, because they fail separately:

| Fact | Evidence | It does not prove |
| --- | --- | --- |
| The code is released | `git merge-base --is-ancestor <commit> origin/main` | that the host runs it |
| The instrumentation is live | the two probes above (all three gauges, all three rules) | that the crawler behaviour behind it is deployed |
| What the runs came from | `crawl_execution_runs.checkpoint->'contract'` (`src/db/build_contract.py`) | anything about a selective deployment |

The third row needs no host access and is the tie-breaker: a run stamped
`{'migrations': '065'}` was written by a build carrying PostgreSQL migration 065,
so it is a *floor* on the deployed revision, never a ceiling. Measured 2026-10-19
— ledger floor `065`, cadence gauges absent at every point in the previous 48h,
and `food` runs still writing `source_url = NULL` although `4ba108f5` (newer than
the cadence work) populates it. Three independent markers, one conclusion:
released, not deployed.

Activation is a host action, not a repository one. `docker-compose.prod.yml`
builds the scheduler from the checkout (`build: .`), so a plain `restart` reuses
the old image — the host needs a pull and a rebuild/`up --build`, and
`kbo_prometheus` needs its own restart because the compose mounts the rule files
read-only and Prometheus runs without `--web.enable-lifecycle` (it reads them only
at startup). Before restarting either, run
`python3 scripts/diagnose_scheduler_locks.py` and confirm
`data/locks/scheduler.pid` holds no live PID — two schedulers scraping under one
`job` label is the state in which these rules stop being trustworthy.

#### When one fires

1. Read `up{job="kbo-scheduler"}`. If it is `0`, the scheduler or its metric
   server is gone and `KBOSchedulerDown` is the rule doing the talking — go to
   the host and restart it. The other scheduler rules are unreadable until
   scrapes resume.
2. Otherwise the process is alive and one job is not firing. Compare its own
   series to see how late it is against its own contract — and whether the ticks
   that did arrive were skipped rather than executed:
   ```promql
   kbo_scheduler_job_last_run_timestamp{job_id="<job>"}
   kbo_scheduler_job_expected_interval_seconds{job_id="<job>"}
   kbo_scheduler_job_consecutive_skips{job_id="<job>"}
   ```
   A streak above zero is the subtler case: the heartbeat is fresh and
   `kbo_scheduler_job_total{status="success"}` is moving, and no work is
   happening. Step 3 then tells you which gate is doing the skipping.
3. Ask the scheduler host why it skipped. Both guards log a specific line and
   then **return normally**, and that normal return is the whole difficulty:
   ```bash
   # on the host running the scheduler
   grep -E "skipped: .*(timed out|database unreachable)" logs/scheduler.launchd.err.log | tail -20
   python3 scripts/diagnose_scheduler_locks.py        # exit 0 clean, 1 stale lock / duplicate scheduler
   python3 -m src.cli.kbo incidents list --state active --json
   ```
   `Job <name> skipped: <lock> timed out` is lock contention (the same condition
   `KBOLockSkipSpike` reports at a coarser grain); `Job <name> skipped: database
   unreachable` is the fail-fast gate, whose gauge is `kbo_db_available`.
4. If the job never appears in the log's `Registered job:` lines, it is missing
   from the schedule rather than stuck. Confirm the deployed registry against
   `src/scheduler/registry.py`. A job that is not registered exports no cadence,
   so `KBOSchedulerJobNotRunning` stays quiet for it by design;
   `KBOSchedulerDown` still watches the process.

#### Confirm the alert had somewhere to land

A rule that fires into a dead Alertmanager is indistinguishable from a rule that
did not fire. Before concluding "nothing happened", check the delivery path:
the prod compose keeps Prometheus and Alertmanager on the internal network with
no published ports, so the container state and Prometheus's own view are the
reachable facts.

```bash
# on the scheduler host
docker inspect --format '{{.State.Status}}' kbo_prometheus kbo_alertmanager
docker exec kbo_prometheus wget -qO- 'localhost:9090/api/v1/alertmanagers'
```

The second command is the one that catches the quiet failure: it lists the
Alertmanagers Prometheus actually believes it can reach, not the ones the
compose file declares. If the image carries no `wget`, the same URL answers
`curl -s` from inside the container.

Firing behaviour is asserted, not assumed. `scheduler_alert_cessation_test.yml`
covers the `for` hold, the per-cadence threshold (the same 40-minute age fires
for an every-15-minute job and stays quiet for a weekly one) and the
never-exported cadence; `scheduler_alert_skip_test.yml` covers the skip streak's
`for` boundary and, more to the point, its recovery — a run that executes resets
the gauge and resolves the alert, which an `increase()`-conditioned rule could
not do. Run both with:

```bash
promtool test rules monitoring/prometheus/tests/scheduler_alert_cessation_test.yml
promtool test rules monitoring/prometheus/tests/scheduler_alert_skip_test.yml
```

#### A skipped job counts as a success — what covers it now

Both guards return without raising, so APScheduler records the run as successful:
"it ran and did nothing" is indistinguishable from a real run in
`kbo_scheduler_job_total{status="success"}`, and `KBOSchedulerJobNotRunning`
does not catch it either, because the heartbeat is stamped at submission: a job
skipped on every tick keeps its heartbeat fresh forever. `KBOSchedulerJobSkipped`
reads the per-job streak (`kbo_scheduler_job_consecutive_skips`), which only a
gate can move, so a job whose every tick skips is reported while every other
signal says it is healthy. `KBODatabaseUnavailable` (all DB-bound jobs skip
together) and `KBOLockSkipSpike` (one lock contended by several jobs) remain the
coarser causes.

The gap that is left sits one level down, and no scheduler rule can close it: a
job that **executes** and quietly does nothing — a crawl that returns zero
records, a probe that finds nothing to compare — is a real run by every signal
in this section. Its own domain metrics have to carry that, and for crawlers they
do (the per-crawler freshness and partial-run alerts).

---

## 6. Behaviour during a database outage

Observed on 2026-10-03 (remote PostgreSQL unreachable for several hours while
the scheduler stayed up). Expected behaviour, not a bug list:

- **Advisory locks degrade to local file locks** —
  `Failed to acquire PostgreSQL advisory lock …, falling back to local lock`.
  Cross-host mutual exclusion is therefore *lost* during an outage: run the
  scheduler on exactly one host.
- **The reliability jobs do not pile up** — `max_instances=1` makes APScheduler
  skip an overlapping run (`maximum number of running instances reached (1)`).
- **The reliability jobs fail fast when the database is dead.** `crawl_dead_letter_retry`,
  `crawl_dead_letter_recovery`, and `snapshot_drift_check` probe the database with a short
  connect timeout (`DB_PROBE_CONNECT_TIMEOUT_SECONDS`, default 3s) **before** taking
  `MAINTENANCE_LOCK` and return early when it does not answer. Without the gate a single
  job spent ~150s on connect retries *while holding the lock* (measured 2026-10-03:
  `@retry(wait_exponential(min=120))` on top of the connect timeout), and other
  maintenance jobs were skipped after their bounded 60s lock wait. The gate is silent by
  design: it does not raise, so the job's tenacity retry and `alert_failure` callback stay
  quiet — the Prometheus `kbo_db_available` gauge owns the alerting.
- **Jobs without the gate still hold the lock while connecting.** Most maintenance jobs
  keep the older behaviour: they block on connect and other jobs sharing their tier lock
  skip via the bounded timeout.
- **A job blocked on connect still holds `MAINTENANCE_LOCK`** when it has no gate, so
  unrelated maintenance jobs skip via the bounded lock timeout (default 60s) and log
  `lock_skip` warnings. This is the designed fail-fast path, not a crash.
- **Alerting keeps working** — Telegram/Slack delivery is HTTP and independent
  of the database.
- **Expect a lot of noise** in `logs/scheduler.launchd.err.log`
  (`connection to server … Operation timed out`).

Diagnostics (all read-only):

```bash
python3 scripts/diagnose_scheduler_locks.py         # exit 0 clean, 1 stale lock / duplicate scheduler
python3 -m src.cli.apply_postgres_migrations --check # exit non-zero while migrations are pending
```

During an outage `diagnose_scheduler_locks.py` reports locks "held by a live
PID" — that is normal, not a stale lock. DB reachability itself is covered by the
Prometheus `db_availability` collector and the alert rules under `monitoring/`.

---

## 7. Environment reference

| Variable | Default | Purpose |
| --- | --- | --- |
| `KBO_ALLOW_DLQ_MUTATION` | unset | opt-in for `dlq retry/requeue/ignore --apply` |
| `KBO_ALLOW_CRAWL_REPLAY` | unset | opt-in for `crawl replay --apply` |
| `KBO_ALLOW_SNAPSHOT_REPLAY` | unset | opt-in for `snapshot replay --apply` |
| `KBO_ALLOW_SNAPSHOT_PERSIST` | unset | opt-in for `snapshot replay --persist` |
| `CRAWL_EVIDENCE_DIR` | `data/crawl_evidence` | evidence root; replay rejects paths outside it |
| `DLQ_STALE_RETRYING_SECONDS` | `1800` | a `retrying` letter older than this is rescued |
| `DLQ_RECHECK_DAYS` | `30` | an `exhausted` letter older than this stops excluding its game from collection (`0` = exclude forever; `ignored` is never re-checked) |
| `DLQ_RUN_STALE_SECONDS` | `3600` | an interrupted replay run older than this is finalized |
| `SNAPSHOT_DRIFT_SAMPLE_LIMIT` | `100` | snapshots validated per drift run |
| `SNAPSHOT_DRIFT_MAX` | `0` | drifted snapshots tolerated before the gate fails |
| `SNAPSHOT_DRIFT_FAIL_MAX` | `5` | failed replays tolerated before the gate fails |

---

## 8. Verification

```bash
# read-only sanity: the CLI surface exists and parses
python3 -m src.cli.kbo dlq --help
python3 -m src.cli.kbo snapshot validate --help

# targeted tests
nice -n 19 ./venv/bin/python -m pytest tests/services/test_snapshot_persist.py \
    tests/services/test_crawl_run_service.py tests/scheduler/test_snapshot_drift_job.py -q
```

---

## 9. Disaster-recovery rehearsal (Track C/D/E)

### 9.1 Track C — state ledger (restore detection)

The state ledger lives **outside** the database so a snapshot restored together
with the database cannot hide the restore. It answers: does the database still
look like the state an operator last trusted?

Commands (read-only except `record-repair`/`explain`):

```bash
# Establish trusted baseline (generation 1, promoted to trusted state)
python3 -m src.cli.kbo state observe --environment production --backup-lineage <label>

# Read-only compare against trusted ledger (writes nothing)
python3 -m src.cli.kbo state check --environment rehearsal

# Show ledger contents
python3 -m src.cli.kbo state show

# Approve one repair fingerprint with evidence digest
python3 -m src.cli.kbo state record-repair --name <fingerprint> --value <json> \
    --evidence <path> --reason <reason> --approval <change-id>

# Record why a regression signature is expected
python3 -m src.cli.kbo state explain --signature <sig> --reason <reason> --approval <change-id>
```

Verdicts: `MATCH` (0), `ROLLBACK_SUSPECTED` (1), `EXPLAINED` (0), `UNKNOWN` (2),
`IDENTITY_MISMATCH` (3). `ROLLBACK_SUSPECTED` fires when any append-only marker
(schema version, `MAX(id)`) moves backwards or an approved repair fingerprint is
no longer present with no explanation on record.

### 9.2 Track D — repair ledger (crash-safe data repair)

Every repair follows the state machine:

```
PLANNED -> BACKED_UP -> APPLYING -> COMMITTED_UNVERIFIED -> VERIFIED -> COMPLETED
```

Dry run by default; `--apply` + `KBO_ALLOW_*` required for writes. Pre-image backup
with SHA-256 is re-verified before writing. Idempotent: re-running a completed
manifest never re-applies.

### 9.3 Track E — DR rehearsal (isolated PG16)

Rehearse backup/restore against an isolated PG16 cluster **never** the production
database. All production access is SELECT-only.

Prerequisites:
- PostgreSQL 16 with `pgvector` extension (same version as production, currently 0.8.6)
- `maintenance_work_mem` >= 128MB for ivfflat index rebuild during restore
  (256MB is the default; production `bega_prod` is set to 256MB since
  2026-12-29, and the observed minimum for
  `idx_rag_chunks_embedding_ivfflat` is 65MB)

Steps:

```bash
# 1. Read-only pg_dump from production (SELECT only)
PGPASSWORD=<***> pg_dump -h <prod-host> -p 5432 -U bega_prod_user -d bega_prod \
    -Fc -f bega_prod.dump

# 2. Restore to isolated PG16 (port 55432, separate system_identifier)
initdb -D /tmp/kbo_dr_rehearsal/data -U postgres --auth=trust -E UTF8
pg_ctl -D /tmp/kbo_dr_rehearsal/data -o "-p 55432" start
createdb -h /tmp/kbo_dr_rehearsal -p 55432 -U postgres <rehearsal-db>

# 3. Restore (maintenance_work_mem must reach pg_restore via PGOPTIONS;
#    a SET in another psql session does not affect it)
PGOPTIONS='-c maintenance_work_mem=256MB' pg_restore -h 127.0.0.1 -p 55432 \
    -U postgres -d <rehearsal-db> --no-owner --no-privileges --exit-on-error bega_prod.dump

# 4. Verify row counts match production
psql ... -c "SELECT count(*) FROM game;"           # compare with production at dump time
psql ... -c "SELECT count(*) FROM rag_chunks;"     # compare with production at dump time

# 5. Verify migration revision and ANN index contract
python3 -m src.cli.apply_postgres_migrations --check   # exit 0
python3 -m src.cli.kbo state check --environment rehearsal  # ROLLBACK_SUSPECTED if restored older
```

The state ledger's `collect_index_contract` validates the `ivfflat` index
(`idx_rag_chunks_embedding_ivfflat`, lists=100, `vector_cosine_ops`) exists after
restore — a missing or changed index is reported as a schema regression.

A single-command rehearsal harness wraps restore + verification and emits a
Markdown/JSON report (`--json`):

```bash
# target database must already exist (createdb above); refuses port 5432 / bega_prod
python3 scripts/maintenance/rehearse_isolated_restore.py \
    --dump <path>/bega_prod.dump \
    --port 55432 --db <rehearsal-db> \
    --ledger data/state_ledger/bega_prod.json \
    --markdown-report
```

On an isolated cluster `state check` normally returns `IDENTITY_MISMATCH`
(different `system_identifier`/database name); the harness accepts an
identity-only mismatch and fails on any non-identity unexplained delta or
`ROLLBACK_SUSPECTED`. Pass `--strict-identity` to fail on `IDENTITY_MISMATCH` as
well.

### 9.4 `maintenance_work_mem` requirements

| Context | Value | Reason |
| --- | --- | --- |
| Production `bega_prod` | 256MB | `ALTER SYSTEM SET maintenance_work_mem = '256MB'` applied 2026-12-29 (`postgresql.auto.conf`, `pending_restart=f`); previously 64MB |
| ivfflat index restore | >= 128MB (256MB recommended) | observed failure at 64MB ("memory required is 65 MB") for `idx_rag_chunks_embedding_ivfflat` |
| `backup_postgres_databases.py` | `MAINTENANCE_WORK_MEM = "256MB"` | passed via `PGOPTIONS` to pg_dump/pg_restore sessions |
| `rehearse_isolated_restore.py` | default `--maintenance-work-mem 256MB` | passed via `PGOPTIONS` to `pg_restore` with `--exit-on-error` |
