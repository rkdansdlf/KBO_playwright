"""Unit tests for start_time freshness window and batched prefetch in freshness_gate.py."""

from __future__ import annotations

import json
from datetime import datetime, time, timedelta
from types import SimpleNamespace
from typing import Any

from src.constants import KST
from src.services import freshness_gate as fg


class _FakeQuery:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows
        self.filter_calls = 0

    def filter(self, *args: Any, **kwargs: Any) -> _FakeQuery:
        self.filter_calls += 1
        return self

    def all(self) -> list[Any]:
        return list(self._rows)

    def one_or_none(self) -> Any:
        return self._rows[0] if self._rows else None


class _FakeSession:
    def __init__(self, responses: list[list[Any]] | None = None) -> None:
        self._responses = list(responses or [])
        self.query_calls = 0

    def query(self, *args: Any, **kwargs: Any) -> _FakeQuery:
        self.query_calls += 1
        rows = self._responses.pop(0) if self._responses else []
        return _FakeQuery(rows)


class TestStartTimeWindow:
    def test_recent_game_without_start_time_is_flagged(self) -> None:
        today = datetime.now(KST).date()
        game = SimpleNamespace(game_id="20261229LGOB0", game_date=today - timedelta(days=2))
        issues = fg._empty_issue_map()
        session = _FakeSession(responses=[[]])

        fg._check_metadata_start_time(session, game, issues)  # type: ignore[arg-type]

        assert issues["missing_start_time"] == ["20261229LGOB0"]
        assert session.query_calls == 1

    def test_boundary_day_is_still_checked(self) -> None:
        today = datetime.now(KST).date()
        boundary = today - timedelta(days=fg.START_TIME_WINDOW_DAYS)
        game = SimpleNamespace(game_id="20261130LGOB0", game_date=boundary)
        issues = fg._empty_issue_map()
        session = _FakeSession(responses=[[]])

        fg._check_metadata_start_time(session, game, issues)  # type: ignore[arg-type]

        assert issues["missing_start_time"] == ["20261130LGOB0"]
        assert session.query_calls == 1

    def test_older_game_outside_window_is_not_flagged_and_skips_query(self) -> None:
        today = datetime.now(KST).date()
        old_date = today - timedelta(days=fg.START_TIME_WINDOW_DAYS + 1)
        game = SimpleNamespace(game_id="20180401LGOB0", game_date=old_date)
        issues = fg._empty_issue_map()
        session = _FakeSession(responses=[[]])

        fg._check_metadata_start_time(session, game, issues)  # type: ignore[arg-type]

        assert issues["missing_start_time"] == []
        assert session.query_calls == 0

    def test_unknown_game_date_is_still_checked_for_safety(self) -> None:
        game = SimpleNamespace(game_id="20261229NODT0", game_date=None)
        issues = fg._empty_issue_map()
        session = _FakeSession(responses=[[]])

        fg._check_metadata_start_time(session, game, issues)  # type: ignore[arg-type]

        assert issues["missing_start_time"] == ["20261229NODT0"]


class TestStartTimeBatchPrefetch:
    def test_prefetch_batches_only_in_window_games_and_avoids_n_plus_1(self) -> None:
        today = datetime.now(KST).date()
        recent_ok = SimpleNamespace(game_id="G1", game_date=today - timedelta(days=1))
        recent_null = SimpleNamespace(game_id="G2", game_date=today - timedelta(days=3))
        recent_missing = SimpleNamespace(game_id="G3", game_date=today - timedelta(days=5))
        old_game = SimpleNamespace(game_id="G_OLD", game_date=today - timedelta(days=fg.START_TIME_WINDOW_DAYS + 10))

        session = _FakeSession(
            responses=[
                [
                    SimpleNamespace(game_id="G1", start_time=time(18, 30)),
                    SimpleNamespace(game_id="G2", start_time=None),
                ],
                [],
            ]
        )

        prefetched = fg._prefetch_start_times(
            session,  # type: ignore[arg-type]
            [recent_ok, recent_null, recent_missing, old_game],
            batch_size=2,
        )

        # 3 eligible games / batch_size=2 -> exactly 2 batched queries (old_game excluded)
        assert session.query_calls == 2
        assert prefetched == {"G1": time(18, 30), "G2": None}

        issues = fg._empty_issue_map()
        for g in (recent_ok, recent_null, recent_missing, old_game):
            fg._check_metadata_start_time(session, g, issues, start_times=prefetched)  # type: ignore[arg-type]

        # Zero extra queries during per-game checks
        assert session.query_calls == 2
        assert issues["missing_start_time"] == ["G2", "G3"]

    def test_prefetch_issues_zero_queries_when_all_games_are_historical(self) -> None:
        today = datetime.now(KST).date()
        old_games = [
            SimpleNamespace(game_id=f"OLD_{i}", game_date=today - timedelta(days=fg.START_TIME_WINDOW_DAYS + 30))
            for i in range(5)
        ]
        session = _FakeSession()

        prefetched = fg._prefetch_start_times(session, old_games)  # type: ignore[arg-type]

        assert prefetched == {}
        assert session.query_calls == 0
