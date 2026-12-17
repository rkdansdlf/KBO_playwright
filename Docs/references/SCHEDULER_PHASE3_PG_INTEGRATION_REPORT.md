# SCH-03.1 — PostgreSQL Integration Verification Report

> **현황 (2026-12-17 갱신)**: 이 보고서의 `BLOCKED` 판정은 이후 CI로 일부 해소됐다.
> `integration-test-postgres`(run 48063013555, 격리 PG16)에서 advisory lock
> 멀티프로세스/단절 테스트가 통과했다. 다만 reconciliation-on-PG 동시성과 운영
> OBSERVE shadow는 여전히 미실측이라 LIMITED는 `NO-GO`다.

Verdict: **BLOCKED** — no isolated PostgreSQL environment was available in
this working environment, and production PostgreSQL was not used as a test
target (read-only constraint). Nothing in this report claims PG verification
that did not happen.

## Environment checks actually performed (2026-12-07, this machine)

| Check | Result |
|---|---|
| `docker` binary | absent |
| `podman` binary | absent |
| `psql` / `postgres` / `initdb` / `pg_ctl` binaries | all absent |
| Homebrew PostgreSQL (`/opt/homebrew/opt`) | not installed |
| TCP listener on 127.0.0.1 ports 5432/5433/5435/55433 | all closed |
| Production DB as test target | **refused by constraint** (read-only; no lock contention or fault injection against `bega_prod`) |

## Existing assets that would serve as the venue (not executed here)

- CI job `integration-test-postgres` in `.github/workflows/test_suite.yml`
  runs an isolated `pgvector/pgvector:pg16` service. However, the workflow's
  `push` triggers are `branches: [main, develop]` only, so pushes to
  `release/phase1-5-production-readiness` generated **no runs** (verified via
  `gh run list`: newest Test Suite run on this branch predates `e8532aaf`).
  Evidence therefore requires an explicit `workflow_dispatch` — an external
  execution approval that was not granted in this phase.
- Existing live tests waiting for that venue:
  `tests/db/test_postgres_fault_injection.py::test_live_postgres_advisory_lock_multiprocess_and_disconnect_release`
  (integration-marked, deselected locally without `KBO_E2E_DATABASE_URL`).

## What remains unverified (explicit list)

1. Two-process advisory-lock contention on real PostgreSQL.
2. Normal job vs recovery executor concurrent execution under the same lock.
3. Nested-lock absence under real `pg_advisory_lock` semantics (mock-level
   proof exists in `tests/scheduler/test_reconciliation.py`).
4. Lock release on session disconnect / process kill / connection-pool return.
5. DB fail-fast and recovery-cycle behaviour against a real server outage.
6. File-lock fallback vs advisory-lock mutual exclusion contract.

Mock/SQLite evidence exists for the *logic* of all of the above and is
recorded as such in the verification report; it is **not** PG evidence.

## Release consequence

Gate B (PostgreSQL integration readiness) = **NO-GO**, and therefore Gate E
(LIMITED_RECOVERY activation) = **NO-GO** regardless of other evidence.
Clearing this block requires exactly one of:

- an approved `workflow_dispatch` of `test_suite.yml` on this branch
  (records the `integration-test-postgres` run as evidence), or
- provisioning a disposable local/CI PostgreSQL and running the live suite
  against it (never against `bega_prod`).

## Result — CI dispatch evidence (2026-12-08)

`workflow_dispatch` run **48063013555** on
`release/phase1-5-production-readiness` @ `ee6874ec` (approved as SCH-03.2
Step 1). Job results:

| Job | Result |
|---|---|
| lint | success |
| migration-apply | success |
| integration-test (SQLite) | success |
| **integration-test-postgres** | **success** |
| slow-no-network | success |
| test (3.14) | failure — 3 tests in parallel-session domains (audit-remediation counts ×2, phase7 digest doc ×1; all pass locally, see verification addendum) |
| rag-acceptance | failure — dense vector index missing in CI test DB (parallel RAG domain) |
| test (3.15) | cancelled |

The isolated PG16 service job ran
`test_live_postgres_advisory_lock_multiprocess_and_disconnect_release`
**PASSED** (0.86s) — two-process advisory-lock competition and release on
process kill are now verified on real PostgreSQL, in isolation, never
against production. The reconciliation claim lock
(`ForceProcessLock("reconciliation_claim")`) uses the same advisory-lock
machinery when `DATABASE_URL` is PostgreSQL, but reconciliation-specific
concurrency (claim vs tier lock, executor vs normal job) was **not** run
against PG in this run — those tests are unit-level. Gate B therefore moves
BLOCKED → **CONDITIONAL GO** (primitive verified; reconciliation-on-PG run
still outstanding), and LIMITED_RECOVERY **remains NO-GO** until that run
plus 7-day OBSERVE shadow data exist.

## Host deployment status (Stage A/B)

Host execution is operator-console-only from this environment (no SSH;
SMB write path has no credential route — `Docs/runbooks/DEPLOYMENT_PROVENANCE.md`
lines 74–76). Stage A (DISABLED deploy) and Stage B (OBSERVE activation)
were therefore **not executed from here**; the runbook steps in
`SCHEDULER_PHASE3_DEPLOYMENT_RUNBOOK.md` plus the host checklist in
`DEPLOYMENT_PROVENANCE.md` (pull + `KBO_GIT_SHA` + `RECONCILIATION_MODE`
+ restart outside 00:00–02:40 KST) are the executable path. Note the host
checklist sets `observe` at deploy time, i.e. it folds Stage A+B into one
restart — acceptable because OBSERVE is judge-only, but the 7-day protocol
clock starts at that restart.

## Addendum — SCH-03.1 Hardening re-check (2026-12-07, later same day)

Environment re-checked during the hardening pass: `docker`, `podman`,
`psql`, `postgres`, `initdb`, `pg_ctl` all still absent; no Homebrew
PostgreSQL; TCP probes to 127.0.0.1 ports 5432/5433/5435/55433 all closed.
CI venue unchanged (`integration-test-postgres` exists in
`.github/workflows/test_suite.yml` with an isolated pg16 service, but push
triggers cover only `main`/`develop` and no dispatch was approved or
executed). Verdict unchanged: **BLOCKED**. The hardening changes (claim lock,
atomic ledger) are therefore verified only at mock/SQLite level and must not
be described as PG-verified.
