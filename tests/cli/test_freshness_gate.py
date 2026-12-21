import json
import logging
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.cli.freshness_gate import (
    _apply_freshness_date_filter,
    _check_past_scheduled_games,
    _check_scores,
    evaluate_freshness_gate,
    main,
)
from src.models.game import Game


class TestFreshnessGate:
    def test_default_run(self):
        with patch("src.cli.freshness_gate.SessionLocal") as mock_sf:
            mock_session = MagicMock()
            mock_sf.return_value.__enter__.return_value = mock_session
            mock_session.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
            result = main([])
            assert result == 0

    def test_with_date(self):
        with patch("src.cli.freshness_gate.SessionLocal") as mock_sf:
            mock_session = MagicMock()
            mock_sf.return_value.__enter__.return_value = mock_session
            mock_session.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
            result = main(["--date", "20250101"])
            assert result == 0

    def test_with_json(self):
        with patch("src.cli.freshness_gate.SessionLocal") as mock_sf:
            mock_session = MagicMock()
            mock_sf.return_value.__enter__.return_value = mock_session
            mock_session.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
            result = main(["--json"])
            assert result == 0

    def test_with_max_hours(self):
        with patch("src.cli.freshness_gate.SessionLocal") as mock_sf:
            mock_session = MagicMock()
            mock_sf.return_value.__enter__.return_value = mock_session
            mock_session.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
            result = main(["--max-hours", "48"])
            assert result == 0

    def test_failure_exit_code(self):
        with (
            patch("src.cli.freshness_gate.SessionLocal") as mock_sf,
            patch("src.cli.freshness_gate.collect_freshness_issues") as mock_collect,
            patch("src.cli.freshness_gate.evaluate_freshness_gate") as mock_evaluate,
        ):
            mock_sf.return_value.__enter__.return_value = MagicMock()
            mock_collect.return_value = {"missing_events": ["20250101LGKT"]}
            mock_evaluate.return_value = ["missing_events: 1 game(s) -> 20250101LGKT"]

            result = main([])

            assert result == 1

    def test_json_output_contains_issue_payload(self, caplog):
        with (
            patch("src.cli.freshness_gate.SessionLocal") as mock_sf,
            patch("src.cli.freshness_gate.collect_freshness_issues") as mock_collect,
            patch("src.cli.freshness_gate.evaluate_freshness_gate") as mock_evaluate,
            caplog.at_level(logging.INFO, logger="src.cli.freshness_gate"),
        ):
            mock_sf.return_value.__enter__.return_value = MagicMock()
            mock_collect.return_value = {"missing_events": ["20250101LGKT"]}
            mock_evaluate.return_value = ["missing_events: 1 game(s) -> 20250101LGKT"]

            result = main(["--json"])

            assert result == 1
            payload = json.loads(caplog.records[-1].message)
            assert payload == {"ok": False, "issues": {"missing_events": ["20250101LGKT"]}}

    def test_past_scheduled_games_are_reported(self):
        mock_session = MagicMock()
        mock_query = MagicMock()
        mock_query.filter.return_value = mock_query
        mock_query.order_by.return_value = mock_query
        mock_query.all.return_value = [SimpleNamespace(game_id="20250101LGKT0")]
        mock_session.query.return_value = mock_query
        issues = {"past_scheduled_games": []}

        _check_past_scheduled_games(
            mock_session,
            target_date="20250101",
            days=None,
            max_hours=None,
            issues=issues,
        )

        assert issues["past_scheduled_games"] == ["20250101LGKT0"]

    def test_completed_games_with_missing_scores_are_reported(self):
        issues = {"missing_scores": []}

        _check_scores(SimpleNamespace(game_id="20250101LGKT0", away_score=None, home_score=3), issues)

        assert issues["missing_scores"] == ["20250101LGKT0"]

    def test_both_scores_missing(self):
        issues = {"missing_scores": []}
        _check_scores(SimpleNamespace(game_id="G1", away_score=None, home_score=None), issues)
        assert issues["missing_scores"] == ["G1"]

    def test_no_scores_missing(self):
        issues = {"missing_scores": []}
        _check_scores(SimpleNamespace(game_id="G1", away_score=3, home_score=2), issues)
        assert issues["missing_scores"] == []

    def test_away_score_missing_only(self):
        issues = {"missing_scores": []}
        _check_scores(SimpleNamespace(game_id="G1", away_score=None, home_score=2), issues)
        assert issues["missing_scores"] == ["G1"]


class TestEvaluateIssues:
    def test_no_issues_returns_empty(self):
        mock_session = MagicMock()
        result = evaluate_freshness_gate(mock_session)
        assert result == []

    def test_with_issues_returns_list(self):
        mock_session = MagicMock()
        with patch("src.services.freshness_gate.collect_freshness_issues") as mock_collect:
            mock_collect.return_value = {"past_scheduled_games": ["G1"]}
            result = evaluate_freshness_gate(mock_session)
            assert len(result) > 0


class TestDateFilterFormats:
    """The gate is called with both YYYYMMDD and YYYY-MM-DD by different callers."""

    @pytest.mark.parametrize("raw", ["20260925", "2026-09-25"])
    def test_accepts_compact_and_iso_dates(self, raw: str) -> None:
        session = Session(create_engine("sqlite:///:memory:"))
        try:
            query = _apply_freshness_date_filter(session.query(Game), raw, None)
        finally:
            session.close()

        assert date(2026, 9, 25) in query.statement.compile().params.values()

    def test_rejects_unsupported_format(self) -> None:
        session = Session(create_engine("sqlite:///:memory:"))
        try:
            with pytest.raises(ValueError):
                _apply_freshness_date_filter(session.query(Game), "25/09/2026", None)
        finally:
            session.close()
