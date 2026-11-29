"""Data models and unified step-status contracts for the daily update pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from datetime import date
    from pathlib import Path

    from src.crawlers.game_detail_crawler import GameDetailCrawler
    from src.services.game_write_contract import GameWriteContract
    from src.services.recovery_manager import RecoveryManager


class StepStatus(StrEnum):
    """Canonical execution status for every stage of ``run_daily_update``."""

    SUCCESS = "SUCCESS"
    PARTIAL = "PARTIAL"
    EMPTY = "EMPTY"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    BLOCKED = "BLOCKED"


#: Core ingestion stages whose failure makes the daily finalize run incomplete.
REQUIRED_DAILY_STEPS: frozenset[str] = frozenset(
    {
        "step_1_schedule",
        "step_2_detail_crawl",
        "step_3_refresh_status",
    }
)

EXIT_CODE_SUCCESS = 0
EXIT_CODE_FAILURE = 1
EXIT_CODE_PARTIAL = 2


def resolve_daily_update_exit_code(result: Mapping[str, Any]) -> int:
    """Derive a deterministic CLI exit code from a daily update result payload.

    Contract:
    - ``0``: all steps succeeded, skipped, or returned empty cleanly.
    - ``1``: any required core step failed or was blocked (or explicit failure exit_code).
    - ``2``: core ingestion succeeded, but one or more optional steps failed, were
      blocked, or finished partially. Distinguishing ``2`` from ``1`` lets callers
      alert without blindly re-running already-persisted core game crawls.
    """
    explicit = result.get("exit_code")
    if isinstance(explicit, int) and not isinstance(explicit, bool):
        return explicit
    failed = set(result.get("failed_steps") or ())
    blocked = set(result.get("blocked_steps") or ())
    partial = set(result.get("partial_steps") or ())
    if (failed | blocked) & REQUIRED_DAILY_STEPS:
        return EXIT_CODE_FAILURE
    if failed or blocked or partial:
        return EXIT_CODE_PARTIAL
    return EXIT_CODE_SUCCESS


@dataclass(frozen=True, slots=True)
class StepOutcome:
    """Structured execution result for a single daily pipeline step."""

    step: str
    status: StepStatus
    message: str = ""
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the step outcome into a JSON-friendly dictionary."""
        payload: dict[str, Any] = {
            "step": self.step,
            "status": self.status.value,
        }
        if self.message:
            payload["message"] = self.message
        if self.details:
            payload["details"] = dict(self.details)
        if self.error:
            payload["error"] = self.error
        return payload


def record_step_outcome(ctx: object, outcome: StepOutcome) -> StepOutcome:
    """Attach ``outcome`` to ``ctx.step_outcomes`` when the context supports it.

    Unit tests frequently pass lightweight ``SimpleNamespace`` contexts to
    individual step coroutines; skipping storage when ``step_outcomes`` is
    absent keeps those call sites decoupled while full pipeline runs always
    retain the complete ledger.
    """
    outcomes = getattr(ctx, "step_outcomes", None)
    if isinstance(outcomes, dict):
        outcomes[outcome.step] = outcome
    return outcome


def get_step_outcome(ctx: object, step_name: str) -> StepOutcome | None:
    """Return the recorded :class:`StepOutcome` for ``step_name``, if any."""
    outcomes = getattr(ctx, "step_outcomes", None)
    if isinstance(outcomes, dict):
        value = outcomes.get(step_name)
        if isinstance(value, StepOutcome):
            return value
    return None


def summarize_step_outcomes(outcomes: Mapping[str, StepOutcome]) -> dict[str, Any]:
    """Summarize step outcomes into serialized records and status buckets."""
    serialized = {step: outcome.to_dict() for step, outcome in outcomes.items()}
    by_status: dict[str, list[str]] = {status.value: [] for status in StepStatus}
    for step, outcome in outcomes.items():
        by_status[outcome.status.value].append(step)
    return {
        "steps": serialized,
        "failed_steps": by_status[StepStatus.FAILED.value],
        "partial_steps": by_status[StepStatus.PARTIAL.value],
        "blocked_steps": by_status[StepStatus.BLOCKED.value],
        "empty_steps": by_status[StepStatus.EMPTY.value],
        "skipped_steps": by_status[StepStatus.SKIPPED.value],
        "succeeded_steps": by_status[StepStatus.SUCCESS.value],
    }


@dataclass(frozen=True, slots=True)
class DailyUpdateOptions:
    """Optional execution settings for a daily update run."""

    headless: bool = True
    limit: int | None = None
    step_runner: Callable[[Sequence[str]], None] | None = None
    summary_dir: str | Path | None = None
    seed_tomorrow_preview: bool = False
    run_auto_healer: bool = True
    run_postgame_reconciliation: bool = True
    postgame_reconcile_lookback_days: int = 3
    fix: bool = False
    skip_season_stats: bool = False
    run_p0_non_game: bool = True


@dataclass
class _RunContext:
    target_date: str
    year: int
    month: int
    today_kst: date
    runner: Callable
    write_contract: GameWriteContract
    summary_dir: str | Path | None = None
    seed_tomorrow_preview: bool = False
    run_auto_healer: bool = True
    run_postgame_reconciliation: bool = True
    postgame_reconcile_lookback_days: int = 3
    fix: bool = False
    skip_season_stats: bool = False
    run_p0_non_game: bool = True
    headless: bool = True
    limit: int | None = None
    daily_games: list[dict] = field(default_factory=list)
    detail_games: list[dict] = field(default_factory=list)
    freshness_dates: list[str] = field(default_factory=list)
    r_target_date: str = ""
    derived_refresh: list[str] = field(default_factory=list)
    healer_recovery_targets: list[dict[str, str]] = field(default_factory=list)
    reconciliation_changed_ids: list[str] = field(default_factory=list)
    reconciliation_dates: list[str] = field(default_factory=list)
    detail_failure_counts: dict[str, int] = field(default_factory=dict)
    detail_failure_game_ids: dict[str, list[str]] = field(default_factory=dict)
    relay_recovery_target_ids: set[str] = field(default_factory=set)
    p0_non_game_counts: dict[str, int] = field(default_factory=dict)
    p0_non_game_errors: dict[str, str] = field(default_factory=dict)
    status_refresh_game_ids: list[str] = field(default_factory=list)
    status_transitions: dict[str, Any] = field(default_factory=dict)
    detail_recovery_passes: int = 0
    detail_recovered_after_retry: int = 0
    detail_retry_escalation_game_ids: list[str] = field(default_factory=list)
    detail_recovery_attempts: dict[str, int] = field(default_factory=dict)
    detail_still_missing: set[str] = field(default_factory=set)
    detail_recovery_queue: RecoveryManager | None = None
    queued_recovery_game_ids: set[str] = field(default_factory=set)
    processed_game_ids: list[str] = field(default_factory=list)
    detail_games_by_id: dict[str, dict[str, str]] = field(default_factory=dict)
    step_outcomes: dict[str, StepOutcome] = field(default_factory=dict)


@dataclass
class RecoveryConfig:
    """Configuration bundle for iterative detail recovery passes."""

    ctx: _RunContext
    g_crawler: GameDetailCrawler
    detail_results_by_game: dict
    unrecovered_game_ids: set[str]
    recoverable_failure_ids: set[str]
    max_recovery_rounds: int
