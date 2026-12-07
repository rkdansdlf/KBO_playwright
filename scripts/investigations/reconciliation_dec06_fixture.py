"""Dec 06 reconciliation planner fixture (read-only, executes nothing).

Runs the planner at the 2026-12-07 07:05 KST tick under three evidence
shapes and verifies OBSERVE/DISABLED never call a runner. The attempt
ledger is redirected to a temp file; real host state is never touched.

Investigation script, not production code. Companion report:
Docs/references/RECONCILIATION_VERIFICATION_20261207.md
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ.setdefault("KBO_ENV_FILE_LOADING", "0")

from src.constants import KST
from src.scheduler import reconciliation as rec

NOW = datetime(2026, 12, 7, 7, 5, tzinfo=KST)


def _rows(decisions: list[rec.Decision]) -> list[dict[str, str]]:
    """Render decisions as plain dicts for JSON output."""
    return [
        {
            "job": d.identity.job_id,
            "business_date": d.identity.business_date.isoformat(),
            "slot": d.identity.logical_slot.isoformat(),
            "status": d.status.value,
            "reason": d.reason,
        }
        for d in decisions
    ]


def main() -> None:
    """Run scenarios A/B/B2/C/D and print JSON."""
    out: dict[str, object] = {}

    # A: no registry snapshot -> UNKNOWN everywhere (conservative).
    provider_a = rec.RegistryEvidenceProvider(None, set())
    out["A_no_snapshot"] = _rows(rec.plan(now=NOW, evidence_provider=provider_a))

    # B: snapshot present; today's finalize failed, p1p2 entry absent,
    # unkeyed jobs (standings/integrity/rag) leave no evidence by design.
    summary = {
        "crawl_daily_games": {"status": "failure", "run_date": "2026-12-07"},
        "crawl_p0_non_game_job": {"status": "success", "run_date": "2026-12-07"},
    }
    provider_b = rec.RegistryEvidenceProvider(summary, set())
    out["B_snapshot_failure"] = _rows(rec.plan(now=NOW, evidence_provider=provider_b))

    # B2: today's finalize retry budget spent -> RETRY_EXHAUSTED.
    key_today_finalize = "crawl_daily_games|2026-12-06|2026-12-07"
    out["B2_budget"] = _rows(
        rec.plan(now=NOW, evidence_provider=provider_b, attempts={key_today_finalize: 2})
    )

    # C: weekly/DLQ jobs are never planner candidates.
    candidate_jobs = sorted({d.identity.job_id for d in rec.plan(now=NOW, evidence_provider=provider_b)})
    out["candidate_jobs"] = candidate_jobs
    out["weekly_or_dlq_in_candidates"] = [
        job
        for job in candidate_jobs
        if job in ("backup_db_weekly", "crawl_dead_letter_retry", "crawl_dead_letter_recovery")
    ]

    # D: OBSERVE plans but executes nothing; DISABLED is a no-op.
    calls: list[str] = []
    runners = {job: (lambda job=job: calls.append(job)) for job in candidate_jobs}
    tmp_state = Path(tempfile.mkdtemp()) / "reconciliation_attempts.json"
    os.environ["RECONCILIATION_STATE_FILE"] = str(tmp_state)
    os.environ["RECONCILIATION_MODE"] = "observe"
    decisions_d = rec.run_shadow_observation(now=NOW, runners=runners)
    out["D_observe"] = {"decisions": len(decisions_d), "runner_calls": list(calls)}
    os.environ["RECONCILIATION_MODE"] = "disabled"
    out["D_disabled_len"] = len(rec.run_shadow_observation(now=NOW, runners=runners))
    out["D_disabled_runner_calls"] = list(calls)

    out["E_business_dec06"] = [
        row for row in out["B_snapshot_failure"] if row["business_date"] == "2026-12-06"
    ]
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
