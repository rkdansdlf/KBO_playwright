"""Tests for unified StepStatus/StepOutcome propagation and dependency policies in run_daily_update."""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.cli.pipelines import run_daily_update as pipeline
from src.cli.pipelines.daily_update.models import StepOutcome, StepStatus
from src.services.game_write_contract import GameWriteContract


def _full_ctx(target_date: str = "20260618", **overrides: object) -> pipeline._RunContext:
    ctx = pipeline._RunContext(
        target_date=target_date,
        year=int(target_date[:4]),
        month=int(target_date[4:6]),
        today_kst=date(int(target_date[:4]), int(target_date[4:6]), int(target_date[6:8])),
        runner=MagicMock(),
        write_contract=GameWriteContract(run_label=f"test:{target_date}", log=lambda _msg: None),
    )
    for key, value in overrides.items():
        setattr(ctx, key, value)
    return ctx


def test_step_6_3_is_blocked_when_step_6_2_completely_failed() -> None:
    """When both fielding and baserunning fail, team defense aggregation must be BLOCKED rather than stale."""
    ctx = _full_ctx()
    fielding = AsyncMock(side_effect=RuntimeError("fielding failed"))
    baserunning = AsyncMock(side_effect=RuntimeError("baserunning failed"))
    aggregate = AsyncMock()

    with (
        patch.object(pipeline, "crawl_fielding_step", fielding),
        patch.object(pipeline, "crawl_baserunning_step", baserunning),
        patch.object(pipeline, "aggregate_team_defense_step", aggregate),
    ):
        outcome_6_2 = asyncio.run(pipeline._step_6_2_fielding_baserunning(ctx))
        outcome_6_3 = asyncio.run(pipeline._step_6_3_team_defense_aggregate(ctx))

    assert outcome_6_2.status == StepStatus.FAILED
    assert outcome_6_3.status == StepStatus.BLOCKED
    assert outcome_6_3.message == "blocked_by:step_6_2_fielding_baserunning"
    aggregate.assert_not_awaited()
    assert ctx.step_outcomes["step_6_2_fielding_baserunning"].status == StepStatus.FAILED
    assert ctx.step_outcomes["step_6_3_team_defense_aggregate"].status == StepStatus.BLOCKED


def test_step_6_3_runs_as_partial_when_step_6_2_partially_succeeded() -> None:
    """When one of fielding/baserunning succeeds, step 6.3 still refreshes and marks PARTIAL."""
    ctx = _full_ctx()
    fielding = AsyncMock(side_effect=RuntimeError("fielding failed"))
    baserunning = AsyncMock()
    aggregate = AsyncMock()

    with (
        patch.object(pipeline, "crawl_fielding_step", fielding),
        patch.object(pipeline, "crawl_baserunning_step", baserunning),
        patch.object(pipeline, "aggregate_team_defense_step", aggregate),
    ):
        outcome_6_2 = asyncio.run(pipeline._step_6_2_fielding_baserunning(ctx))
        outcome_6_3 = asyncio.run(pipeline._step_6_3_team_defense_aggregate(ctx))

    assert outcome_6_2.status == StepStatus.PARTIAL
    assert outcome_6_3.status == StepStatus.PARTIAL
    aggregate.assert_awaited_once_with(2026)


def test_step_8_derived_stats_reports_partial_and_failed_explicitly() -> None:
    ctx = _full_ctx()
    ctx.runner.side_effect = [None, RuntimeError("matchups boom"), None, None]

    outcome = asyncio.run(pipeline._step_8_derived_stats(ctx))

    assert outcome.status == StepStatus.PARTIAL
    assert ctx.derived_refresh == ["standings", "stat_rankings"]
    assert "matchups" in outcome.details["failed"]


def test_step_6_1_distinguishes_empty_from_failed_and_success() -> None:
    ctx = _full_ctx()
    batting = MagicMock()
    batting.crawl.return_value = []
    batting.get_last_failure_reason.return_value = "robots_blocked"
    pitching = MagicMock()
    pitching.crawl.return_value = []
    pitching.get_last_failure_reason.return_value = "robots_blocked"

    with (
        patch.object(pipeline, "TeamBattingStatsCrawler", return_value=batting),
        patch.object(pipeline, "TeamPitchingStatsCrawler", return_value=pitching),
    ):
        outcome = asyncio.run(pipeline._step_6_1_team_season_stats(ctx))

    assert outcome.status == StepStatus.EMPTY


def test_log_dag_stage_failures_surfaces_step_outcomes_even_when_dag_caught_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Internal step failures/blocks must appear in the DAG summary log."""
    step_outcomes = {
        "step_6_2_fielding_baserunning": StepOutcome(
            step="step_6_2_fielding_baserunning",
            status=StepStatus.FAILED,
            error="fielding: timeout",
        ),
        "step_6_3_team_defense_aggregate": StepOutcome(
            step="step_6_3_team_defense_aggregate",
            status=StepStatus.BLOCKED,
            message="blocked_by:step_6_2_fielding_baserunning",
        ),
        "step_8_derived_stats": StepOutcome(
            step="step_8_derived_stats",
            status=StepStatus.PARTIAL,
            error="matchups: boom",
        ),
    }
    with caplog.at_level(logging.WARNING, logger=pipeline.logger.name):
        pipeline._log_dag_stage_failures({}, step_outcomes=step_outcomes)

    assert "step_6_2_fielding_baserunning(failed)" in caplog.text
    assert "step_6_3_team_defense_aggregate(blocked)" in caplog.text
    assert "step_8_derived_stats(partial)" in caplog.text


def test_finalize_run_update_includes_step_status_buckets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline, "_build_p0_readiness_for_context", lambda _ctx: {})
    monkeypatch.setattr(pipeline, "_write_finalize_outputs", lambda _ctx, _s, _p, path: path)
    monkeypatch.setattr(pipeline, "_log_finalize_summaries", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(pipeline, "_send_pbp_recovery_report", lambda _ctx: None)

    ctx = _full_ctx()
    ctx.step_outcomes["step_6_2_fielding_baserunning"] = StepOutcome(
        step="step_6_2_fielding_baserunning",
        status=StepStatus.FAILED,
        error="boom",
    )
    ctx.step_outcomes["step_6_3_team_defense_aggregate"] = StepOutcome(
        step="step_6_3_team_defense_aggregate",
        status=StepStatus.BLOCKED,
        message="blocked_by:step_6_2_fielding_baserunning",
    )
    ctx.step_outcomes["step_8_derived_stats"] = StepOutcome(
        step="step_8_derived_stats",
        status=StepStatus.PARTIAL,
        error="matchups: boom",
    )

    result = pipeline._finalize_run_update(ctx)

    assert result["failed_steps"] == ["step_6_2_fielding_baserunning"]
    assert result["blocked_steps"] == ["step_6_3_team_defense_aggregate"]
    assert result["partial_steps"] == ["step_8_derived_stats"]
    assert result["step_outcomes"]["step_6_3_team_defense_aggregate"]["status"] == "BLOCKED"
    assert result["stability"]["failed_steps"] == ["step_6_2_fielding_baserunning"]
    assert result["exit_code"] == 2


def test_main_exit_code_reflects_required_failure_and_optional_partial(monkeypatch: pytest.MonkeyPatch) -> None:
    """CLI main() must exit 1 on required step failure, 2 on optional failure/partial, and 0 on clean run."""
    from src.cli.pipelines.daily_update.models import (
        EXIT_CODE_FAILURE,
        EXIT_CODE_PARTIAL,
        EXIT_CODE_SUCCESS,
    )

    monkeypatch.setattr(pipeline, "execute_cli", lambda *_a, **_k: {"failed_steps": ["step_1_schedule"]})
    assert pipeline.main(["--date", "20260618"], acquire_lock=False) == EXIT_CODE_FAILURE

    monkeypatch.setattr(pipeline, "execute_cli", lambda *_a, **_k: {"blocked_steps": ["step_2_detail_crawl"]})
    assert pipeline.main(["--date", "20260618"], acquire_lock=False) == EXIT_CODE_FAILURE

    monkeypatch.setattr(
        pipeline,
        "execute_cli",
        lambda *_a, **_k: {
            "failed_steps": ["step_6_2_fielding_baserunning"],
            "blocked_steps": ["step_6_3_team_defense_aggregate"],
        },
    )
    assert pipeline.main(["--date", "20260618"], acquire_lock=False) == EXIT_CODE_PARTIAL

    monkeypatch.setattr(pipeline, "execute_cli", lambda *_a, **_k: {"partial_steps": ["step_8_derived_stats"]})
    assert pipeline.main(["--date", "20260618"], acquire_lock=False) == EXIT_CODE_PARTIAL

    monkeypatch.setattr(
        pipeline,
        "execute_cli",
        lambda *_a, **_k: {"failed_steps": [], "blocked_steps": [], "partial_steps": []},
    )
    assert pipeline.main(["--date", "20260618"], acquire_lock=False) == EXIT_CODE_SUCCESS


def test_master_ingestion_fails_when_required_step_fails_or_lock_contended() -> None:
    """Master DAG _run_ingestion must mark FAILED when a required daily step fails or lock is busy."""
    from src.orchestration.dto import StageExecutionStatus
    from src.orchestration.master import _run_ingestion

    failed_stage = _run_ingestion(
        {
            "date": "20260618",
            "run_main": lambda *_a, **_k: {
                "game_count": 0,
                "failed_steps": ["step_1_schedule"],
                "blocked_steps": [],
                "partial_steps": [],
            },
        }
    )
    assert failed_stage.status == StageExecutionStatus.FAILED
    assert "step_1_schedule" in (failed_stage.error_message or "")

    contended_stage = _run_ingestion({"date": "20260618", "run_main": lambda *_a, **_k: None})
    assert contended_stage.status == StageExecutionStatus.FAILED
    assert "lock" in (contended_stage.error_message or "").lower()


def test_legacy_daily_update_emits_warning_alert_on_step_failures() -> None:
    """Legacy scheduler path must emit alert_warning (not alert_success) when pipeline steps fail/block."""
    from src.scheduler.jobs.daily import _run_legacy_daily_update

    succ = MagicMock()
    warn = MagicMock()
    payload = {
        "target_date": "20260618",
        "stability": {"detail": {}, "relay": {}, "detail_recovery": {}},
        "failed_steps": ["step_6_2_fielding_baserunning"],
        "blocked_steps": ["step_6_3_team_defense_aggregate"],
        "partial_steps": [],
    }
    _run_legacy_daily_update(
        "20260618",
        lambda *_a, **_k: payload,
        pipeline.format_stability_alert_summary,
        succ,
        warn,
    )
    succ.assert_not_called()
    warn.assert_called_once()
    assert "failed_steps=step_6_2_fielding_baserunning" in warn.call_args.args[1]
    assert "blocked_steps=step_6_3_team_defense_aggregate" in warn.call_args.args[1]
