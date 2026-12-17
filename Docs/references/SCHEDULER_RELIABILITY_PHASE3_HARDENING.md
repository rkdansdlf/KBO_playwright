# SCH-03.1 — Reconciliation Correctness Hardening

> **현황 (2026-12-17 갱신)**: R1·원장·정책 하드닝은 코드에 반영됐지만 활성화는 여전히
> `NO-GO`다. 남은 위험(host-local claim/ledger, UNKNOWN-evidence 3종)은 그대로이고,
> 7일 OBSERVE 데이터가 없다.

Baseline: `e8532aaf` (Phase 3) + `bddcf807` (SCH-03.1 verification), branch
`release/phase1-5-production-readiness`, HEAD at work start `b30935ac`
(= origin). This pass fixes correctness defects found by re-deriving the
executor's concurrency/identity/durability contracts — it does **not**
activate automatic recovery. Mode remains `disabled` by default; no
schedule, lock tier, or migration changed.

## R1 — Lock probe / execution race (FIXED, was activation-blocking)

**Defect (REPRODUCED by construction + tests):** the old `_default_lock_probe`
yielded unconditionally even when `acquire(blocking=False)` failed. Two
concurrent executors could both pass the probe, both spend attempt budget,
and both invoke the runner (the job's internal tier lock then serialized the
bodies, but the *budget* was double-spent and the loser burned an attempt on
a skip).

**Fix:** recovery now takes a dedicated **claim lock**
(`ForceProcessLock("reconciliation_claim")`, separate from every tier lock)
held across check-record-run. Failed claim acquisition spends nothing and
runs nothing (`claim_busy`). Holding a tier lock across the runner was
rejected: the job acquires it internally and `ForceProcessLock` is not
re-entrant for the holding thread — that was the original deadlock trap.
Normal-vs-recovery exclusion still comes from the job's internal tier lock;
identity-level duplicate *successful* execution is prevented by the
evidence re-check inside the claim. Guarantee stated honestly: at-least-once
bounded attempts, **not** exactly-once.

**Tests:** failed claim spends no budget; two-thread concurrent executors —
second gets `claim_busy`, exactly 1 attempt spent total; claim held across
runner (tier lock remains a different lock).

## R2 — Execution identity / business date (FIXED)

**Defect:** runners take no date argument; job bodies derive the processing
date from the clock at execution time. Recovering yesterday's slot identity
today would run today's work and misrecord it against yesterday's identity.

**Fix:** `JobPolicy.same_day_only` (default True). Date-scoped crawlers
(`crawl_daily_games`, `crawl_p0_non_game`, `crawl_p1p2_data`) refuse recovery
when `logical_slot.date() != execution date` → `manual_required` pointing at
the existing backfill path. Full-recompute bodies (`compute_standings`,
`data_integrity_check`, `sync_rag_incremental`) set False because their
result does not depend on the slot label. Midnight-crossing within the same
slot date is unaffected.

**Tests:** previous-day identity refused; midnight-crossing (window-open,
next calendar day) refused with business-date mismatch.

## R3 — Completion evidence coverage (defined; UNKNOWN preserved)

| Job | Completion evidence today | Running evidence | Missing evidence | Target date | Freshness | UNKNOWN when |
|---|---|---|---|---|---|---|
| `compute_standings` | none (no registry entry) | none | none trusted | slot−1d | — | always (until probe) |
| `data_integrity_check` | none (incidents are per-check outcomes, not slot completions) | none | none trusted | slot−1d window | — | always (until probe) |
| `sync_rag_incremental` | none (`indexed_at` max proves *some* chunk landed, not this slot ran) | none | none trusted | slot−1d season | — | always (until watermark) |

Candidate probes for Phase 4 (designed here, **not** implemented):
standings — `team_standings_daily` rows for the business date with
`updated_at >= slot`; integrity — incident-ledger resolution rows for the
evaluated dates at/after the slot; RAG — per-source max(`indexed_at`) plus a
run marker. None of these is promoted to MISSING/COMPLETED without the
freshness rule in the right column being implementable. These three jobs
remain UNKNOWN and therefore **never auto-execute** — unchanged from Phase 3.

## R4 — Attempt ledger durability (FIXED)

- **Atomic save:** temp file in the same directory + `fsync` + `os.replace`.
  Readers never see partial JSON; a kill mid-save leaves old or new complete
  file. Leftover `.tmp` files are ignored by `load`.
- **Malformed entries fail closed:** `load` validates every entry
  (`attempts` must be a non-negative int, bool excluded); any malformation
  sets `load_failed`, executor refuses (`manual_required`), file preserved.
  (Extends SCH-03.1 V1.)
- **Pruning:** entries older than 30 days by `last_attempt_at` are dropped on
  record; unparseable timestamps are kept. Identities expire from candidacy
  within ~48h, so pruning cannot resurrect budget for a live identity.
- **Kill-mid-run:** attempt recorded before runner starts (SCH-03.1 test
  retained); concurrent writers are serialized by the R1 claim lock.

## R5 — Observability correctness (FIXED)

Added `kbo_reconciliation_decisions{job_id,status}` gauge: every (job ×
status) series is set explicitly each pass (count of identities in that
status, including 0), so COMPLETED/RUNNING/UNKNOWN/BLOCKED/RETRY_ELIGIBLE/
RETRY_EXHAUSTED/MANUAL_REQUIRED are distinguishable at a glance instead of
collapsing into the missing gauge's 0. Existing gauge semantics unchanged;
labels stay bounded (6 jobs × 9 statuses).

## R6 — Executor eligibility recheck (FIXED)

Planner verdicts are no longer trusted at execution time. Inside the claim,
the executor re-evaluates with the execution `now`: window expiry,
business-date applicability, dependency completion (fresh evidence per
dependency identity), own completion/running state, unknown evidence, and
remaining budget — any failure refuses without spending an attempt (except
the pre-recorded attempt once the run actually starts). Mode and RECONCILE
allowlist are also re-checked in `_precheck`.

## R7 — Configuration & identity contract (FIXED)

- `RECONCILIATION_MODE`: unknown values fail closed to `disabled` (was:
  behaved like observe).
- `RECONCILIATION_MAX_PER_TICK`: unparseable values fail closed to 0
  (was: `int()` raise aborted the pass).
- `plan(policies=...)` now consistently uses the supplied policy set in
  `classify`/dependency resolution (was: silent global fallback → KeyError
  for custom jobs).
- `ExecutionIdentity.key` format unchanged (ledger compatibility); slots are
  one-per-day per policy by construction.

## Trigger verification (unchanged design, re-verified)

The 07:05 piggyback on `lock_health_check_job` runs before that job's own
dependency gate, once per day (misfire grace 600s, coalesce default False,
max_instances=1, no `coalesce` anywhere in `src/scheduler`). After a >600s
outage the pass is missed that day but next day's pass still surfaces
yesterday's identities (window+grace) as MANUAL_REQUIRED. A separate
reconciliation tick remains a SCH-03.2 decision; not introduced here.

## PostgreSQL integration

Still **BLOCKED** — see addendum in
`SCHEDULER_PHASE3_PG_INTEGRATION_REPORT.md`. No production PG was used as a
test target.

## Regression evidence (this run)

- `tests/scheduler/test_reconciliation.py`: **44 passed** (29 prior + 15 new hardening tests)
- `tests/scheduler/`: **459 passed**
- Ruff check/format on touched files: clean
- Parallel-session failures in `tests/repositories/` (2, vector-search SQL
  shape) remain separated and untouched, as in SCH-03.1.

## Updated release gates

| Gate | Verdict | Change vs SCH-03.1 |
|---|---|---|
| Code readiness | **GO** | R1–R7 fixes + tests landed |
| DISABLED deployment | **GO** | unchanged (default inert) |
| OBSERVE readiness | **CONDITIONAL GO** | unchanged conditions (deploy fixes, host metrics check, 7-day protocol) |
| PostgreSQL integration | **CONDITIONAL GO** | updated 2026-12-08: CI run 48063013555 `integration-test-postgres` SUCCESS incl. advisory-lock multiprocess/disconnect test PASSED on isolated PG16; reconciliation-specific PG concurrency still not directly run |
| LIMITED_RECOVERY | **NO-GO** | PG primitive verified, but reconciliation-on-PG run + 7-day OBSERVE data still missing |

### Post-hardening addendum (2026-12-08, SCH-03.2 Step 1)

CI dispatch on `ee6874ec` (run 48063013555): lint, migration-apply,
integration-test (SQLite), integration-test-postgres and slow-no-network
succeeded. Failures were confined to parallel-session domains and do not
touch reconciliation: `test_audit_remediation` thresholds (pass locally in
isolation; full-suite interference suspected), phase7 staging digest doc
(the lock-doc update exists only in the parallel session's uncommitted
tree), and rag-acceptance's missing dense vector index in the CI test DB.
Stage A/B host deployment remains operator-console-only (no SSH/SMB write
path from this environment); see `SCHEDULER_PHASE3_PG_INTEGRATION_REPORT.md`.

### Gate B evidence addendum (2026-12-14, multiprocess claim race)

`tests/scheduler/test_reconciliation.py::TestProcessClaimRace` runs the
**default** claim lock (not an injected probe) in two OS processes against
one ledger: the holder blocks inside its runner, the contender is refused
with `claim_busy` and spends no budget, and the ledger ends with exactly 1
attempt for the identity. This closes the gap left by the in-process
thread test, which only proved the executor honours a busy claim.

What it does and does not prove:

- Proved locally (file lock on this machine): two *processes* cannot both
  hold the recovery claim; budget is spent once.
- Already proved on isolated PG16 (CI run 48063013555): the advisory-lock
  primitive excludes a second process and frees on kill/disconnect.
- Still **not** proved: the reconciliation executor itself running end-to-end
  against PostgreSQL (claim + tier lock + runner in one process on PG).
  The claim lock *uses* the verified primitive when `DATABASE_URL` is
  PostgreSQL, so this is a composition gap, not a primitive gap.

Gate B therefore stays **CONDITIONAL GO** and LIMITED_RECOVERY stays
**NO-GO** until that composition run exists plus 7-day OBSERVE data. The
host is deployed on `dab9bce9` (Docker, `source=env` provenance confirmed
2026-12-13); OBSERVE clock starts at the 2026-12-14 07:05 tick.

### Gate B composition addendum (2026-12-14, isolated PG16 + ledger fix)

The composition gap above was closed by an isolated local PostgreSQL 16.16
(Homebrew, trust auth, disposable data dir on 127.0.0.1) — never production:

- Holder process acquires the claim through the real `pg_advisory_lock`
  path (`DATABASE_URL` PostgreSQL, `ENVIRONMENT=production`) and blocks
  inside its runner.
- Contender process is refused: `claim_busy`, `ran=False`, no budget spent.
- Holder is SIGKILLed; the advisory lock frees on session drop and a fresh
  process acquires the claim and runs.

That run exposed a real defect the file-lock test could not see:
`AttemptLedger` never re-read the file, so a second process starting from
an empty in-memory ledger overwrote the first process's recorded spend
(`attempts` stayed 1 after two spends). The claim lock serialized *who
runs*, but the budget ledger was not shared across processes.

Fix (`5536a522`): `record_attempt` / `set_result` reload before writing,
`load()` clears `load_failed` on success, and `_recheck_inside_claim`
reloads the ledger (fail-closed on unreadable) before judging budget.
Reload failure mutates nothing. Regression:
`TestProcessClaimRace` now kills the holder mid-run and asserts the retry
spends the second unit on top of the first (`attempts == 2`). Re-running
the composition check after the fix: contender `claim_busy`, retry runs,
`attempts == 2`, `load_failed == False`.

With this, Gate B evidence is: primitive on PG (CI) + claim race across
processes (local) + executor composition on PG (isolated local). The
remaining Gate B-adjacent item is the **normal scheduled job vs recovery
executor** race on PG, which needs the scheduler process itself; that is
covered at mock level and by the tier-lock contract, and is recorded as a
residual rather than claimed here. LIMITED_RECOVERY remains **NO-GO**
pending 7-day OBSERVE data.

## Remaining risks

- Claim lock is host-local (file/advisory via ForceProcessLock on the
  scheduler host): two scheduler *hosts* would not share the claim — but the
  tier locks have the same host locality today, and the single-instance PID
  guard already assumes one scheduler host. Documented, not waived.
- UNKNOWN-evidence policies (3 of 6 RECONCILE) still cannot be judged;
  probes are Phase 4.
- Attempt ledger on host-local disk: host loss resets budgets (fail-safe
  direction is more attempts, bounded by window+evidence gates).
