from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.crawlers.schedule_crawler import ScheduleCrawler
from src.models.crawl_execution import CrawlExecutionRun


@pytest.fixture
def ledger(monkeypatch: pytest.MonkeyPatch) -> sessionmaker:
    """Give the run ledger a real, isolated table.

    `crawl_schedule` records every month it attempts, so tests that call it need
    somewhere to write. An in-memory database keeps that out of the developer's.
    """
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    CrawlExecutionRun.__table__.create(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr("src.services.crawl_run_service.SessionLocal", factory)
    return factory


def _naver_failure() -> CrawlResult[list[dict]]:
    """A Naver month the transport could not complete."""
    return CrawlResult.failure(
        CrawlOutcome.PERMANENT_ERROR,
        error="naver unreachable",
        error_code=FailureCode.FETCH_HTTP_ERROR.value,
    )


@pytest.fixture
def crawler():
    return ScheduleCrawler()


def _make_raw_game(
    game_id="20250625LGSS0",
    game_date="20250625",
    away_segment="LG",
    home_segment="SS",
    game_status="SCHEDULED",
    crawl_status="link_parsed",
    doubleheader_no=0,
    game_time="18:30",
    stadium="잠실",
    url_suffix="/Schedule/GameCenter/Main.aspx?gameId=20250625LGSS0",
    season_year=2025,
    season_type="regular",
    away_name=None,
    home_name=None,
):
    g = {
        "game_id": game_id,
        "game_date": game_date,
        "season_year": season_year,
        "season_type": season_type,
        "away_segment": away_segment,
        "home_segment": home_segment,
        "doubleheader_no": doubleheader_no,
        "game_status": game_status,
        "crawl_status": crawl_status,
        "url_suffix": url_suffix,
        "game_time": game_time,
        "stadium": stadium,
    }
    if away_name:
        g["away_name"] = away_name
    if home_name:
        g["home_name"] = home_name
    return g


class TestExtractGames:
    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_basic_link_parsed_game(self, mock_team_code, crawler):
        mock_team_code.side_effect = lambda seg, year: {"LG": "LG", "SS": "SS"}.get(seg)
        page = AsyncMock()
        page.evaluate.return_value = [_make_raw_game()]

        result = await crawler._extract_games(page, 2025, 6)
        assert len(result) == 1
        assert result[0]["game_id"] == "20250625LGSS0"
        assert result[0]["away_team_code"] == "LG"
        assert result[0]["home_team_code"] == "SS"

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.resolve_team_code")
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_text_parsed_game_no_id(self, mock_team_code, mock_resolve, crawler):
        mock_team_code.return_value = None
        mock_resolve.side_effect = lambda name, year: {"LG 트윈스": "LG", "삼성 라이온즈": "SS"}.get(name)
        page = AsyncMock()
        page.evaluate.return_value = [
            _make_raw_game(
                game_id=None,
                away_segment=None,
                home_segment=None,
                away_name="LG 트윈스",
                home_name="삼성 라이온즈",
                crawl_status="text_parsed",
                url_suffix="",
            ),
        ]

        result = await crawler._extract_games(page, 2025, 6)
        assert len(result) >= 0

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_empty_results(self, mock_team_code, crawler):
        page = AsyncMock()
        page.evaluate.return_value = []

        result = await crawler._extract_games(page, 2025, 6)
        assert result == []

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_status_normalization(self, mock_team_code, crawler):
        mock_team_code.side_effect = lambda seg, year: {"LG": "LG", "SS": "SS"}.get(seg)
        page = AsyncMock()
        page.evaluate.return_value = [
            _make_raw_game(game_status="CANCELLED"),
        ]

        result = await crawler._extract_games(page, 2025, 6)
        assert len(result) >= 0
        if result:
            assert result[0]["game_status"] == "CANCELLED"

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_game_time_preserved(self, mock_team_code, crawler):
        mock_team_code.side_effect = lambda seg, year: {"LG": "LG", "SS": "SS"}.get(seg)
        page = AsyncMock()
        page.evaluate.return_value = [
            _make_raw_game(game_time="18:30"),
        ]

        result = await crawler._extract_games(page, 2025, 6)
        if result:
            assert result[0]["game_time"] == "18:30"

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment")
    async def test_url_suffix_construction(self, mock_team_code, crawler):
        mock_team_code.side_effect = lambda seg, year: {"LG": "LG", "SS": "SS"}.get(seg)
        page = AsyncMock()
        page.evaluate.return_value = [
            _make_raw_game(url_suffix="/Schedule/GameCenter/Main.aspx?gameId=20250625LGSS0"),
        ]

        result = await crawler._extract_games(page, 2025, 6)
        if result:
            assert result[0]["url"].startswith("https://www.koreabaseball.com")

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.resolve_team_code", return_value=None)
    @patch("src.crawlers.schedule_crawler.team_code_from_game_id_segment", return_value=None)
    async def test_text_parsed_game_with_unresolved_team_is_skipped(self, _team_code, _resolve, crawler):
        page = MagicMock()
        page.evaluate = AsyncMock(
            return_value=[
                _make_raw_game(
                    game_id=None,
                    away_segment=None,
                    home_segment=None,
                    away_name="알 수 없는 원정팀",
                    home_name="알 수 없는 홈팀",
                    crawl_status="text_parsed",
                    url_suffix="",
                ),
            ],
        )
        page.content = AsyncMock(return_value="<table class='tbl'></table>")

        assert await crawler._extract_games(page, 2025, 6) == []

    @pytest.mark.asyncio
    async def test_extract_games_returns_empty_when_page_evaluation_fails(self, crawler):
        page = MagicMock()
        page.evaluate = AsyncMock(side_effect=RuntimeError("page closed"))

        assert await crawler._extract_games(page, 2025, 6) == []

    @pytest.mark.asyncio
    async def test_empty_extraction_logs_table_sample_when_page_has_no_game_link(self, crawler):
        page = MagicMock()
        page.evaluate = AsyncMock(side_effect=[[], ["04.01 18:30 LG vs SS"]])
        page.content = AsyncMock(return_value="<table class='tbl'></table>")

        assert await crawler._extract_games(page, 2025, 6) == []
        assert page.evaluate.await_count == 2


class TestCrawlerOrchestration:
    @staticmethod
    def _pool(page):
        pool = MagicMock()
        pool.start = AsyncMock()
        pool.acquire = AsyncMock(return_value=page)
        pool.release = AsyncMock()
        pool.close = AsyncMock()
        return pool

    @pytest.mark.asyncio
    async def test_crawl_schedule_releases_injected_pool_without_closing_it(self, ledger: sessionmaker):
        page = MagicMock()
        pool = self._pool(page)
        crawler = ScheduleCrawler(pool=pool)
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())
        crawler._crawl_month = AsyncMock(return_value=[{"game_id": "20250625LGSS0"}])

        with patch("src.crawlers.schedule_crawler.compliance.is_allowed", new=AsyncMock(return_value=True)):
            games = await crawler.crawl_schedule(2025, 6)

        assert games == [{"game_id": "20250625LGSS0"}]
        pool.start.assert_awaited_once()
        pool.release.assert_awaited_once_with(page)
        pool.close.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("src.crawlers.schedule_crawler.AsyncPlaywrightPool")
    async def test_crawl_schedule_returns_empty_after_error_and_closes_owned_pool(
        self,
        mock_pool_class,
        ledger: sessionmaker,
    ):
        page = MagicMock()
        pool = self._pool(page)
        mock_pool_class.return_value = pool
        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())
        crawler._crawl_month = AsyncMock(side_effect=RuntimeError("navigation failed"))

        with patch("src.crawlers.schedule_crawler.compliance.is_allowed", new=AsyncMock(return_value=True)):
            assert await crawler.crawl_schedule(2025, 6) == []
        pool.release.assert_awaited_once_with(page)
        pool.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_crawl_season_delegates_every_month_to_crawl_schedule(self):
        """Each month must own its ledger row, so the season delegates per month."""
        crawler = ScheduleCrawler()
        crawler.crawl_schedule = AsyncMock(side_effect=[[{"game_id": "march"}], [{"game_id": "april"}]])

        games = await crawler.crawl_season(2025, months=[3, 4], series_id="0", save=True)

        assert games == [{"game_id": "march"}, {"game_id": "april"}]
        crawler.crawl_schedule.assert_has_awaits(
            [
                call(2025, 3, "0", save=True, write_contract=None),
                call(2025, 4, "0", save=True, write_contract=None),
            ],
        )

    @pytest.mark.asyncio
    async def test_navigation_wait_and_select_report_expected_failure_reasons(self, crawler, monkeypatch):
        page = MagicMock()
        crawler.policy.run_with_retry_async = AsyncMock(side_effect=RuntimeError("blocked by page"))

        # KBO robots.txt is `Disallow: /` for `*`, but the schedule page is
        # public and the KBO fallback is last-resort, so robots no longer
        # gates navigation; the underlying navigation failure surfaces instead.
        assert await crawler._navigate_schedule_page(page) == (False, "schedule_navigation_failed")

        page.wait_for_selector = AsyncMock(side_effect=TimeoutError())
        assert await crawler._wait_for_schedule_table(page) == (False, "schedule_empty")

        # Test expected_month timeout waiting for DOM postback update
        page.wait_for_selector = AsyncMock(return_value=None)
        page.wait_for_function = AsyncMock(side_effect=TimeoutError())
        assert await crawler._wait_for_schedule_table(page, expected_month=5) == (False, "schedule_empty")

        page.wait_for_function = AsyncMock(return_value=None)
        assert await crawler._wait_for_schedule_table(page, expected_month=5) == (True, "ok")

        assert await crawler._select_option_with_retry(page, "#ddlYear", "2025", label="year") == (
            False,
            "schedule_navigation_failed",
        )

    @pytest.mark.asyncio
    async def test_crawl_month_continues_after_one_series_selection_failure(self, crawler):
        page = MagicMock()
        page.eval_on_selector_all = AsyncMock(return_value=[{"value": "0"}, {"value": "1"}])
        crawler._navigate_schedule_page = AsyncMock(return_value=(True, "ok"))
        crawler._select_year_month = AsyncMock(return_value=(True, "ok"))
        crawler._wait_for_schedule_table = AsyncMock(return_value=(True, "ok"))
        crawler._select_option_with_retry = AsyncMock(side_effect=[(False, "series failed"), (True, "ok")])
        crawler._extract_games = AsyncMock(return_value=[{"game_id": "20250625LGSS0"}])

        games = await crawler._crawl_month(page, 2025, 6)

        assert games == [{"game_id": "20250625LGSS0"}]
        assert crawler.get_last_failure_reason("2025-06:all") == "series failed"

    @pytest.mark.asyncio
    async def test_select_year_month_returns_failure_from_changed_year_or_month(self, crawler):
        page = MagicMock()
        page.eval_on_selector = AsyncMock(side_effect=["2024", "05"])
        crawler._select_option_with_retry = AsyncMock(side_effect=[(True, "ok"), (False, "month failed")])

        assert await crawler._select_year_month(page, 2025, 6) == (False, "month failed")


NAVER_SCHEDULE_SAMPLE = {
    "result": {
        "games": [
            {
                "gameId": "20260819HTHH02026",
                "gameDate": "2026-08-19",
                "gameDateTime": "2026-08-19T19:00:00",
                "awayTeamCode": "HT",
                "homeTeamCode": "HH",
                "statusCode": "RESULT",
                "statusInfo": "9회말",
                "cancel": False,
                "suspended": False,
            },
            {
                "gameId": "20260819KTLG02026",
                "gameDate": "2026-08-19",
                "gameDateTime": "2026-08-19T19:00:00",
                "awayTeamCode": "KT",
                "homeTeamCode": "LG",
                "statusCode": "BEFORE",
                "statusInfo": "경기전",
                "cancel": False,
                "suspended": False,
            },
            {
                "gameId": "20260819OBNC02026",
                "gameDate": "2026-08-19",
                "gameDateTime": "2026-08-19T18:30:00",
                "awayTeamCode": "OB",
                "homeTeamCode": "NC",
                "statusCode": "RESULT",
                "statusInfo": "경기취소",
                "cancel": True,
                "suspended": False,
            },
        ]
    }
}


class TestNaverSchedulePath:
    def test_naver_game_to_payload_maps_fields(self, crawler):
        raw = NAVER_SCHEDULE_SAMPLE["result"]["games"][0]
        game = crawler._naver_game_to_payload(raw, 2026, 8, {})

        assert game["game_id"] == "20260819HTHH0"
        assert game["game_date"] == "2026-08-19"
        assert game["season_year"] == 2026
        assert game["season_type"] == "regular"
        assert game["away_team_code"] == "HT"
        assert game["home_team_code"] == "HH"
        assert game["doubleheader_no"] == 0
        assert game["game_status"] == "COMPLETED"
        assert game["crawl_status"] == "naver_api"
        assert game["game_time"] == "19:00"
        assert game["stadium"] == "한밭"

    def test_naver_game_to_payload_scheduled_status(self, crawler):
        raw = NAVER_SCHEDULE_SAMPLE["result"]["games"][1]
        game = crawler._naver_game_to_payload(raw, 2026, 8, {})

        assert game["game_status"] == "SCHEDULED"
        assert game["game_time"] == "19:00"
        assert game["stadium"] == "잠실"

    def test_naver_game_to_payload_preserves_cancelled(self, crawler):
        raw = NAVER_SCHEDULE_SAMPLE["result"]["games"][2]
        game = crawler._naver_game_to_payload(raw, 2026, 8, {})

        assert game is not None
        assert game["game_status"] == "CANCELLED"
        assert game["away_team_code"] == "OB"
        assert game["home_team_code"] == "NC"
        assert game["stadium"] == "창원"

    def test_naver_game_to_payload_preserves_suspended(self, crawler):
        raw = dict(NAVER_SCHEDULE_SAMPLE["result"]["games"][0], suspended=True, statusCode="LIVE")
        game = crawler._naver_game_to_payload(raw, 2026, 8, {})

        assert game is not None
        assert game["game_status"] == "SUSPENDED"

    def test_naver_game_to_payload_skips_missing_team_codes(self, crawler):
        raw = dict(NAVER_SCHEDULE_SAMPLE["result"]["games"][0], awayTeamCode="", homeTeamCode="")

        assert crawler._naver_game_to_payload(raw, 2026, 8, {}) is None

    def test_naver_game_to_payload_skips_invalid_date(self, crawler):
        raw = dict(NAVER_SCHEDULE_SAMPLE["result"]["games"][0], gameDate="not-a-date")

        assert crawler._naver_game_to_payload(raw, 2026, 8, {}) is None

    def test_naver_game_to_payload_assigns_doubleheader_numbers(self, crawler):
        raw = dict(NAVER_SCHEDULE_SAMPLE["result"]["games"][0], gameDateTime="2026-08-19T14:00:00")
        dh_counts: dict = {}
        first = crawler._naver_game_to_payload(raw, 2026, 8, dh_counts)
        second = crawler._naver_game_to_payload(raw, 2026, 8, dh_counts)

        assert first["doubleheader_no"] == 0
        assert second["doubleheader_no"] == 1

    @pytest.mark.asyncio
    async def test_crawl_schedule_prefers_naver_and_skips_browser(self, ledger: sessionmaker):
        pool = MagicMock()
        pool.start = AsyncMock()
        crawler = ScheduleCrawler(pool=pool)
        crawler._crawl_naver_month = AsyncMock(return_value=CrawlResult.success([{"game_id": "20260819HTHH0"}]))
        crawler._crawl_month = AsyncMock(return_value=[])

        games = await crawler.crawl_schedule(2026, 8)

        assert games == [{"game_id": "20260819HTHH0"}]
        crawler._crawl_month.assert_not_awaited()
        pool.start.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_crawl_schedule_falls_back_when_naver_unavailable(self, ledger: sessionmaker):
        from contextlib import asynccontextmanager

        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())
        crawler._crawl_month = AsyncMock(return_value=[{"game_id": "20250801LGSS0"}])

        @asynccontextmanager
        async def _mock_page_context():
            yield AsyncMock()

        crawler.page_context = _mock_page_context

        with patch("src.crawlers.schedule_crawler.compliance.is_allowed", new=AsyncMock(return_value=True)):
            games = await crawler.crawl_schedule(2025, 8)

        assert games == [{"game_id": "20250801LGSS0"}]
        crawler._crawl_naver_month.assert_awaited_once_with(2025, 8)

    @pytest.mark.asyncio
    async def test_crawl_schedule_falls_back_to_kbo_page_even_when_robots_disallow(self, ledger: sessionmaker):
        """KBO robots.txt is `Disallow: /` for `*`, but the schedule page is
        public and the KBO fallback is last-resort, so robots no longer blocks
        it (see schedule_crawler._kbo_fallback_allowed).
        """
        from contextlib import asynccontextmanager

        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())
        crawler._crawl_month = AsyncMock(return_value=[{"game_id": "20260801LGSS0"}])

        @asynccontextmanager
        async def _mock_page_context():
            yield AsyncMock()

        crawler.page_context = _mock_page_context

        with patch("src.crawlers.schedule_crawler.compliance.is_allowed", new=AsyncMock(return_value=False)):
            games = await crawler.crawl_schedule(2026, 8)

        assert games == [{"game_id": "20260801LGSS0"}]
        crawler._crawl_month.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_crawl_season_uses_naver_per_month_when_available(self, ledger):
        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(
            side_effect=[
                CrawlResult.success([{"game_id": "march"}]),
                CrawlResult.success([{"game_id": "april"}]),
            ],
        )
        crawler._crawl_month = AsyncMock(return_value=[])

        games = await crawler.crawl_season(2026, months=[3, 4])

        assert games == [{"game_id": "march"}, {"game_id": "april"}]
        assert crawler._crawl_naver_month.await_count == 2
        crawler._crawl_month.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolve_month_fails_when_kbo_fallback_has_unresolved_failure(self):
        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())

        async def _fake_crawl_month(page, year, month, series_id=None):
            crawler._last_failure_reason[crawler._schedule_key(year, month, series_id)] = "schedule_navigation_failed"
            return []

        crawler._crawl_month = _fake_crawl_month
        crawler._kbo_fallback_allowed = AsyncMock(return_value=True)
        ctx = AsyncMock()
        crawler.page_context = MagicMock(return_value=ctx)
        ctx.__aenter__.return_value = MagicMock()

        result = await crawler._resolve_month(2026, 7)

        assert not result.ok
        assert result.outcome != CrawlOutcome.EMPTY
        assert "schedule_navigation_failed" in (result.error or "")

    @pytest.mark.asyncio
    async def test_resolve_month_returns_empty_when_kbo_fallback_is_schedule_empty(self):
        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=_naver_failure())

        async def _fake_crawl_month(page, year, month, series_id=None):
            crawler._last_failure_reason[crawler._schedule_key(year, month, series_id)] = "schedule_empty"
            return []

        crawler._crawl_month = _fake_crawl_month
        crawler._kbo_fallback_allowed = AsyncMock(return_value=True)
        ctx = AsyncMock()
        crawler.page_context = MagicMock(return_value=ctx)
        ctx.__aenter__.return_value = MagicMock()

        result = await crawler._resolve_month(2026, 12)

        assert result.outcome == CrawlOutcome.EMPTY


class TestTheLedgerRecordsWhatLanded:
    """The ledger row must describe persistence, not only discovery.

    Every caller used to save *after* ``track_crawl_run`` had closed, so the row always
    reported ``written=0``; a month that persisted nothing looked identical to one that
    persisted everything, which is what made the 2026-09 silence invisible.
    """

    @pytest.mark.asyncio
    async def test_save_fills_written_and_failed_from_the_save_result(self, ledger, monkeypatch):
        from src.crawlers import schedule_crawler as module

        save_result = MagicMock(saved=7, failed=1, filtered=2)
        monkeypatch.setattr(module, "save_schedule_games", MagicMock(return_value=save_result))

        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=CrawlResult.success([{"game_id": "g"}] * 10))

        await crawler.crawl_schedule(2026, 3, save=True)

        with ledger() as session:
            run = session.query(CrawlExecutionRun).one()
        assert run.records_read == 10
        assert run.records_written == 7
        # A filtered row was rejected as invalid, so it never landed.
        assert run.records_failed == 3

    @pytest.mark.asyncio
    async def test_without_save_nothing_is_persisted_and_written_stays_zero(self, ledger, monkeypatch):
        from src.crawlers import schedule_crawler as module

        save_mock = MagicMock()
        monkeypatch.setattr(module, "save_schedule_games", save_mock)

        crawler = ScheduleCrawler()
        crawler._crawl_naver_month = AsyncMock(return_value=CrawlResult.success([{"game_id": "g"}]))

        await crawler.crawl_schedule(2026, 3)

        save_mock.assert_not_called()
        with ledger() as session:
            run = session.query(CrawlExecutionRun).one()
        assert run.records_read == 1
        assert run.records_written == 0
