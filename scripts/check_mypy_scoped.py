"""Scoped mypy gate for certified-clean modules.

Runs mypy over an explicit allowlist of modules that have been verified to
produce zero attributed errors, and fails when any error is attributed to a
listed file. Errors in transitive dependencies are ignored here; they belong
to future cleanup batches.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

# Modules certified to produce zero mypy errors attributed to themselves.
# Add new files only after verifying `mypy <file>` reports no errors for them.
SCOPED_FILES: tuple[str, ...] = (
    "scripts/maintenance/fix_relay_state.py",
    "src/__init__.py",
    "src/analytics/matchup.py",
    "src/api/app.py",
    "src/api/auth.py",
    "src/api/routers/games.py",
    "src/api/routers/pipeline.py",
    "src/aggregators/team_stat_aggregator.py",
    "src/analytics/predictor.py",
    "src/analytics/sabermetrics.py",
    "src/cli/backfill/auto_healer.py",
    "src/cli/backfill/fix_player_names.py",
    "src/cli/backfill/backfill_advanced_stats.py",
    "src/api/routers/health.py",
    "src/api/routers/stadiums.py",
    "src/api/schemas.py",
    "src/certification/models.py",
    "src/crawlers/award_crawler.py",
    "src/crawlers/retire/detail.py",
    "src/crawlers/transit_time_crawler.py",
    "src/sources/relay/orchestrator.py",
    "src/sources/relay/relay_deduplicator.py",
    "src/sources/stats/fangraphs.py",
    "src/cli/backfill/regenerate_review_summaries.py",
    "src/cli/calc/calculate_projections.py",
    "src/cli/calc/recalc_player_stats.py",
    "src/cli/collection/ingest_historical_season.py",
    "src/cli/kbo.py",
    "src/certification/registry.py",
    "src/cli/collection/collect_profiles.py",
    "src/cli/collection/crawl_futures.py",
    "src/cli/collection/crawl_retire.py",
    "src/cli/collection/ingest_historical_archive.py",
    "src/cli/live/dashboard.py",
    "src/cli/analyze_data.py",
    "src/cli/api_server.py",
    "src/cli/build_rag_index.py",
    "src/cli/check_data_status.py",
    "src/cli/collect_games.py",
    "src/cli/crawl_awards.py",
    "src/cli/crawl_congestion.py",
    "src/cli/crawl_futures_schedule.py",
    "src/cli/crawl_legacy_reviews.py",
    "src/cli/crawl_milestones.py",
    "src/cli/crawl_operation_notices.py",
    "src/cli/crawl_parking.py",
    "src/cli/crawl_player_drafts.py",
    "src/cli/crawl_player_splits.py",
    "src/cli/crawl_press_releases.py",
    "src/cli/crawl_retire.py",
    "src/cli/crawl_roster_transactions.py",
    "src/cli/crawl_schedule.py",
    "src/cli/crawl_seat_sections.py",
    "src/cli/crawl_stadium_food.py",
    "src/cli/crawl_staff_register.py",
    "src/cli/crawl_team_events.py",
    "src/cli/crawl_ticket_info.py",
    "src/cli/crawl_transit_time.py",
    "src/cli/data_integrity_checker.py",
    "src/cli/db_healthcheck.py",
    "src/cli/gap_report.py",
    "src/cli/generate_game_preview.py",
    "src/cli/health_check.py",
    "src/cli/index_rag_knowledge.py",
    "src/cli/ingest_mock_game_html.py",
    "src/cli/run_pgvector_migration.py",
    "src/cli/seed_p1_data.py",
    "src/cli/lookup_official_players.py",
    "src/cli/monitor_data_freshness.py",
    "src/cli/pipelines/run_pipeline_demo.py",
    "src/cli/query_rag_knowledge.py",
    "src/cli/rag/apply_rag_rekey.py",
    "src/cli/rag/audit_rag_index.py",
    "src/cli/rag/reconcile_rag_stores.py",
    "src/cli/ingest_schedule_html.py",
    "src/cli/rag/build_oracle_sparse_index.py",
    "src/cli/rag/census_rag_identity.py",
    "src/cli/rag/propagate_rag_index.py",
    "src/cli/recalc_milestones.py",
    "src/cli/repair_game_stats.py",
    "src/cli/reports/compare_crawl_evidence.py",
    "src/cli/run_api_server.py",
    "src/cli/run_pipeline_demo.py",
    "src/cli/seed_data_sources.py",
    "src/cli/send_milestone_daily_summary.py",
    "src/cli/send_postgame_wpa_alerts.py",
    "src/cli/send_pregame_alerts.py",
    "src/cli/send_today_pregame_alerts.py",
    "src/cli/smart_polling_gate.py",
    "src/cli/pipelines/pipeline_dashboard.py",
    "src/cli/pipelines/run_daily_update.py",
    "src/cli/pipelines/run_weekly_maintenance.py",
    "src/cli/pipelines/run_advanced_daily.py",
    "src/cli/rag/repair_season_year_metadata.py",
    "src/cli/reports/audit_awards.py",
    "src/cli/reports/dashboard_report.py",
    "src/cli/reports/historical_coverage_report.py",
    "src/cli/reports/monitor_data_freshness.py",
    "src/cli/reports/quality_dashboard.py",
    "src/cli/reports/data_integrity_checker.py",
    "src/cli/reports/gap_report.py",
    "src/cli/sync/run_pgvector_migration.py",
    "src/cli/sync/apply_oracle_migrations.py",
    "src/cli/sync/stage_official_season_stats.py",
    "src/crawlers/circuit_breaker.py",
    "src/crawlers/draft_history_crawler.py",
    "src/crawlers/futures_schedule_crawler.py",
    "src/crawlers/game_detail_crawler.py",
    "src/crawlers/legacy_game_detail_crawler.py",
    "src/crawlers/milestone_crawler.py",
    "src/crawlers/player_splits_crawler.py",
    "src/crawlers/team_batting_stats_crawler.py",
    "src/crawlers/team_pitching_stats_crawler.py",
    "src/crawlers/registry.py",
    "src/crawlers/historical_season_crawler.py",
    "src/cli/rag/build_rag_index.py",
    "src/cli/rag/evaluate_rag_retrieval.py",
    "src/rag/indexer/knowledge_indexer.py",
    "src/rag/retrievers/hybrid.py",
    "src/reporting/scouting_engine.py",
    "src/crawlers/base.py",
    "src/db/drift_detector.py",
    "src/db/engine.py",
    "src/db/types.py",
    "src/models/dto.py",
    "src/models/game.py",
    "src/models/inspector.py",
    "src/models/player.py",
    "src/models/season.py",
    "src/models/team.py",
    "src/orchestration/master.py",
    "src/scheduler/jobs/daily.py",
    "src/scheduler/jobs/live.py",
    "src/scheduler/jobs/stadium.py",
    "src/scheduler/locks.py",
    "src/scheduler/jobs/maintenance.py",
    "src/services/rag_index_consistency.py",
    "src/services/award_snapshot_lifecycle.py",
    "src/services/award_source_audit.py",
    "src/pipeline/auto_healer_service.py",
    "src/pipeline/defect_detector.py",
    "src/services/multi_source_reconciler.py",
    "src/simulation/live_stream_processor.py",
    "src/services/rag_corpus_inventory.py",
    "src/services/historical_boxscore_ingestor.py",
    "src/services/historical_detail_backfill_service.py",
    "src/services/hybrid_retriever.py",
    "src/services/rag_index_propagation.py",
    "src/db/vector_engine.py",
    "src/formulas/engine.py",
    "src/monitoring/crawl_gate.py",
    "src/monitoring/selector_drift_sentinel.py",
    "src/parsers/base_parser.py",
    "src/parsers/player_profile_parser.py",
    "src/parsers/retired_player_parser.py",
    "src/rag/retrievers/oracle_dense.py",
    "src/services/rag_reconciliation.py",
    "src/services/rag_search_engine.py",
    "src/services/rag_sparse_terms.py",
    "src/scheduler/registry.py",
    "src/repositories/oracle_sparse_search_repository.py",
    "src/repositories/game_helpers.py",
    "src/repositories/game_relay.py",
    "src/services/staging_rollback.py",
    "src/services/rag_service.py",
    "src/services/rag_identity_census.py",
    "src/services/quarantine_service.py",
    "src/services/notification_service.py",
    "src/services/relay_recovery_engine.py",
    "src/services/staging_canary.py",
    "src/services/wpa_chart_service.py",
    "src/testing/synthetic_generator.py",
    "src/utils/lock.py",
    "src/utils/playwright_pool.py",
    "src/utils/url_validator.py",
    "src/validators/lineup_rules.py",
    "src/validators/quality_gate.py",
    "src/validators/season_team_code.py",
    "scripts/maintenance/audit_pa_formula.py",
    "scripts/maintenance/resolve_null_player_ids_conservative.py",
    "src/analytics/similarity.py",
    "src/certification/gates/schema.py",
    "src/certification/gates/vector_rag.py",
    "src/ci/verifier.py",
    "src/cli/backfill/backfill_pregame_previews.py",
    "src/cli/backfill/regenerate_game_stories.py",
    "src/cli/backfill/retry_daily_failures.py",
    "src/cli/calc/monthly_unified_audit.py",
    "src/cli/collection/crawl_external_stats.py",
    "src/cli/crawl_futures.py",
    "src/cli/crawl_p0_data.py",
    "src/services/historical_1982_pilot_service.py",
    "src/sync/table_dag.py",
    "src/cli/sync/sync_sqlite_to_postgres.py",
    "src/crawlers/fielding_stats_crawler.py",
    "src/api/__init__.py",
    "src/api/cache.py",
    "src/api/circuit_breaker.py",
    "src/api/dependencies.py",
    "src/api/live_stream_dto.py",
    "src/api/rate_limiter.py",
    "src/api/routers/__init__.py",
    "src/api/routers/analytics.py",
    "src/api/routers/futures.py",
    "src/api/routers/live_stream.py",
    "src/api/routers/milestones.py",
    "src/api/routers/notices.py",
    "src/api/routers/players.py",
    "src/api/routers/rag.py",
    "src/api/websocket_manager.py",
    "src/monitoring/__init__.py",
    "src/monitoring/anomaly_detector.py",
    "src/monitoring/crawler_cadence.py",
    "src/monitoring/crawler_selector_gate.py",
    "src/monitoring/db_availability.py",
    "src/monitoring/dto.py",
    "src/monitoring/failure_diagnosis.py",
    "src/monitoring/heartbeat.py",
    "src/monitoring/sla_tracker.py",
    "src/monitoring/trend_tracker.py",
    "src/repositories/__init__.py",
    "src/repositories/award_repository.py",
    "src/repositories/broadcast_repository.py",
    "src/repositories/congestion_repository.py",
    "src/repositories/crawl_dead_letter_repository.py",
    "src/repositories/crawl_evidence_repository.py",
    "src/repositories/crawl_execution_repository.py",
    "src/repositories/crawl_run_repository.py",
    "src/repositories/external_season_stats_repository.py",
    "src/repositories/fan_culture_repository.py",
    "src/repositories/foreign_player_repository.py",
    "src/repositories/futures_schedule_repository.py",
    "src/repositories/game_helper_normalization.py",
    "src/repositories/game_mvp_repository.py",
    "src/repositories/game_repository.py",
    "src/repositories/game_save.py",
    "src/repositories/game_season_resolution.py",
    "src/repositories/game_status.py",
    "src/repositories/injury_repository.py",
    "src/repositories/manager_change_repository.py",
    "src/repositories/milestone_repository.py",
    "src/repositories/operation_notice_repository.py",
    "src/repositories/oracle_upsert.py",
    "src/repositories/oracle_vector_search_repository.py",
    "src/repositories/parking_lot_repository.py",
    "src/repositories/place_repository.py",
    "src/repositories/player_basic_repository.py",
    "src/repositories/player_draft_repository.py",
    "src/repositories/player_game_stats.py",
    "src/repositories/player_repository.py",
    "src/repositories/player_season_pitching_repository.py",
    "src/repositories/player_splits_repository.py",
    "src/repositories/player_stats_repository.py",
    "src/repositories/press_release_repository.py",
    "src/repositories/rag_chunk_repository.py",
    "src/repositories/ranking_repository.py",
    "src/repositories/relay_repository.py",
    "src/repositories/roster_transaction_repository.py",
    "src/repositories/safe_batting_repository.py",
    "src/repositories/season_repository.py",
    "src/repositories/source_registry_repository.py",
    "src/repositories/stadium_food_repository.py",
    "src/repositories/stadium_info_repository.py",
    "src/repositories/stadium_repository.py",
    "src/repositories/team_event_repository.py",
    "src/repositories/team_repository.py",
    "src/repositories/team_stats_repository.py",
    "src/repositories/ticket_open_rule_repository.py",
    "src/repositories/ticket_price_repository.py",
    "src/repositories/transit_time_repository.py",
    "src/services/__init__.py",
    "src/services/auto_healer_queries.py",
    "src/services/boxscore_repair_service.py",
    "src/services/bulk_loader.py",
    "src/services/bulk_loader_dto.py",
    "src/services/crawl_dead_letter_state.py",
    "src/services/crawl_dead_letter_stats.py",
    "src/services/crawl_replay_dispatcher.py",
    "src/services/crawl_retry_policy.py",
    "src/services/crawl_run_ledger.py",
    "src/services/crawl_run_service.py",
    "src/services/embedding_service.py",
    "src/services/freshness_gate.py",
    "src/services/game_collection/__init__.py",
    "src/services/game_collection/models.py",
    "src/services/game_collection/persistence.py",
    "src/services/game_deduplication_service.py",
    "src/services/game_detail_runs.py",
    "src/services/game_preview_generator.py",
    "src/services/game_story_builder.py",
    "src/services/game_write_contract.py",
    "src/services/hitter_page_fetcher.py",
    "src/services/kbo_entity_resolver.py",
    "src/services/markdown_document_loader.py",
    "src/services/matchup_engine.py",
    "src/services/metadata_enrichment_service.py",
    "src/services/milestone_targets.py",
    "src/services/p0_readiness.py",
    "src/services/pbp_sh_sf_derivation.py",
    "src/services/player_status_confirmer.py",
    "src/services/postgame_reconciliation_service.py",
    "src/services/pregame_context_writer.py",
    "src/services/quality_hub.py",
    "src/services/query_router.py",
    "src/services/rag_answer_service.py",
    "src/services/rag_eval_corpus.py",
    "src/services/rag_index_backfill.py",
    "src/services/rag_index_identity.py",
    "src/services/rag_index_lifecycle.py",
    "src/services/rag_indexer.py",
    "src/services/rag_legacy_content_match.py",
    "src/services/rag_measurement.py",
    "src/services/rag_play_identity.py",
    "src/services/rag_primary_tombstone.py",
    "src/services/rag_rekey_manifest.py",
    "src/services/rag_search_index_contract.py",
    "src/services/rag_source_contract.py",
    "src/services/rag_tombstone_audit.py",
    "src/services/rag_vector_backfill.py",
    "src/services/rag_vector_tombstone.py",
    "src/services/recovery_manager.py",
    "src/services/relay_recovery_service.py",
    "src/services/relay_runs.py",
    "src/services/retrieval_evaluation.py",
    "src/services/schedule_collection_service.py",
    "src/services/snapshot_persist.py",
    "src/services/snapshot_replay.py",
    "src/services/split_calculator.py",
    "src/services/staging_identity.py",
    "src/services/standings_calculator.py",
    "src/services/stat_calculator.py",
    "src/services/wpa_calculator.py",
    "src/services/wpa_transitions.py",
)


def _mypy_runs() -> bool:
    """Return whether this interpreter can actually execute mypy.

    Without this preflight a missing mypy looks like a clean run: the subprocess prints
    "No module named mypy", no output line starts with a scoped file path, and the gate
    would report success while verifying nothing.
    """
    probe = subprocess.run(
        [sys.executable, "-m", "mypy", "--version"],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        check=False,
    )
    return probe.returncode == 0 and "mypy" in (probe.stdout or "").lower()


def classify_mypy_result(returncode: int, output: str) -> tuple[int, list[str]]:
    """Interpret one mypy run against the scoped allowlist.

    mypy exits 0 on success, 1 when it found errors and 2 when it could not
    check anything (bad configuration, missing plugin, unreadable file). Only
    the middle one is allowed to be "errors elsewhere, none in the certified
    files": treating 2 as success is how a broken config made this gate report
    "198 files clean" while mypy never ran.

    Args:
        returncode: The mypy process exit code.
        output: Combined stdout and stderr.

    Returns:
        ``(gate_exit_code, attributed_errors)``.

    """
    attributed = [line for line in output.splitlines() if line.startswith(SCOPED_FILES) and "error:" in line]
    if attributed:
        return 1, attributed
    if returncode not in (0, 1):
        return 2, []
    return 0, []


def main() -> int:
    """Run mypy on scoped files and fail on any attributed error."""
    repo_root = Path(__file__).resolve().parents[1]
    missing = [f for f in SCOPED_FILES if not (repo_root / f).exists()]
    if missing:
        sys.stderr.write(f"scoped mypy gate: listed files missing: {missing}\n")
        return 2
    if not _mypy_runs():
        sys.stderr.write(
            "scoped mypy gate: mypy is not importable by this interpreter, so the gate was skipped.\n"
            f"Install the dev extras first: {sys.executable} -m pip install -e '.[dev]'\n"
        )
        return 2
    proc = subprocess.run(
        [sys.executable, "-m", "mypy", *SCOPED_FILES],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    output = (proc.stdout or "") + (proc.stderr or "")
    exit_code, attributed = classify_mypy_result(proc.returncode, output)
    if exit_code == 1:
        sys.stdout.write("\n".join(attributed) + "\n")
        sys.stdout.write(f"scoped mypy gate: {len(attributed)} error(s) in certified files\n")
        return 1
    if exit_code == 2:
        sys.stderr.write(output.strip() + "\n")
        sys.stderr.write(
            f"scoped mypy gate: mypy exited {proc.returncode} without checking the certified files "
            "(configuration error). Nothing was verified.\n"
        )
        return 2
    sys.stdout.write(f"scoped mypy gate: {len(SCOPED_FILES)} files clean\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
