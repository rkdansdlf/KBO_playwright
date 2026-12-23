from __future__ import annotations

import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.food_crawler import TEAM_FOOD_SOURCES, FoodCrawler
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.models.crawl_dead_letter import CrawlDeadLetter
from src.models.crawl_execution import CrawlExecutionRun


@pytest.fixture(autouse=True)
def ledger_sessions(monkeypatch):
    """원장은 이제 ``run()``의 필수 의존성이므로 테스트용 DB를 연결한다."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    CrawlExecutionRun.__table__.create(engine)
    CrawlDeadLetter.__table__.create(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr("src.services.crawl_run_service.SessionLocal", factory)
    monkeypatch.setattr("src.services.crawl_dead_letter_service.SessionLocal", factory)


class TestParseFoodPage:
    def setup_method(self):
        self.crawler = FoodCrawler()

    def test_parses_menu_with_price(self):
        html = "<html><body>더블치즈버거: 8,500원</body></html>"
        info = {"stadium_id": "JAMSIL"}
        result = self.crawler._parse_food_page(html, info)
        assert len(result) == 1
        menus = result[0]["menus"]
        assert len(menus) >= 1
        assert menus[0]["menu_name"] == "더블치즈버거"
        assert menus[0]["price"] == 8500

    def test_no_price_no_result(self):
        html = "<html><body>메뉴 정보가 없습니다.</body></html>"
        info = {"stadium_id": "JAMSIL"}
        result = self.crawler._parse_food_page(html, info)
        assert result == []

    def test_vendor_metadata(self):
        html = "<html><body>떡볶이 3,000원</body></html>"
        info = {"stadium_id": "SAJIK"}
        result = self.crawler._parse_food_page(html, info)
        assert result[0]["vendor"]["stadium_id"] == "SAJIK"
        assert result[0]["vendor"]["order_method"] == "onsite"


def test_food_sources_cover_only_live_sources():
    assert TEAM_FOOD_SOURCES["LT"]["source_key"] == "lotte_giants_fnb"
    assert TEAM_FOOD_SOURCES["LT"]["url"] == "https://www.giantsclub.com/html/?pcode=207"
    # NC's stadium page carries no menu text anywhere on the NC site
    # (measured 2026-12-07), so it was removed rather than failing PARSE_EMPTY
    # on every run; the static Changwon seed remains its fallback.
    assert "NC" not in TEAM_FOOD_SOURCES
    assert not any("ncdinos.com" in info["url"] for info in TEAM_FOOD_SOURCES.values())


def test_the_expired_domain_is_gone():
    """gujangfood.com can never resolve again, so it must not be a source.

    It expired on 2026-08-08 and sits in the registry's redemption period with
    no NS records. Keeping it produced one DNS failure per run and no data.
    """
    assert "ALL" not in TEAM_FOOD_SOURCES
    assert not any("gujangfood" in info["url"] for info in TEAM_FOOD_SOURCES.values())


class TestFoodCrawlerOperations:
    @pytest.mark.asyncio
    async def test_crawl_team_fetches_vendors_and_records_snapshot(self):
        crawler = FoodCrawler()
        crawler._http.fetch_text = AsyncMock(
            return_value=CrawlResult.success("떡볶이 3,000원", http_status=200, url="https://example.invalid"),
        )

        vendors = await crawler._crawl_team_food("LT", TEAM_FOOD_SOURCES["LT"])

        assert vendors[0]["vendor"]["stadium_id"] == "SAJIK"
        assert crawler._raw_pages[0]["source_key"] == "lotte_giants_fnb"

    @pytest.mark.asyncio
    async def test_crawl_team_returns_empty_for_failed_fetch(self):
        crawler = FoodCrawler()
        crawler._http.fetch_text = AsyncMock(
            return_value=CrawlResult.failure(
                CrawlOutcome.RETRYABLE_ERROR,
                error="throttled: HTTP 503",
                http_status=503,
            ),
        )

        vendors = await crawler._crawl_team_food("LT", TEAM_FOOD_SOURCES["LT"])

        assert vendors == []
        assert crawler._raw_pages == []

    @pytest.mark.asyncio
    async def test_crawl_team_escalates_schema_change_to_error(self, caplog):
        crawler = FoodCrawler()
        crawler._http.fetch_text = AsyncMock(
            return_value=CrawlResult.failure(
                CrawlOutcome.SCHEMA_CHANGED,
                error="expected JSON, received text/html",
                http_status=200,
            ),
        )

        with caplog.at_level(logging.ERROR, logger="src.crawlers.food_crawler"):
            vendors = await crawler._crawl_team_food("LT", TEAM_FOOD_SOURCES["LT"])

        assert vendors == []
        assert any("structure changed" in record.getMessage() for record in caplog.records)

    @pytest.mark.asyncio
    async def test_a_closed_site_is_skipped_without_a_failure(self):
        """The Lotte site redirects to its shutdown notice; that is not a defect."""
        crawler = FoodCrawler()
        crawler._http.fetch_text = AsyncMock(
            return_value=CrawlResult.success(
                "<html><body>운영 중단 안내 이미지. 시즌을 준비하고 있습니다.</body></html>",
                http_status=200,
                url="https://www.giantsclub.com/close.html",
            ),
        )

        vendors = await crawler._crawl_team_food("LT", TEAM_FOOD_SOURCES["LT"])

        assert vendors == []
        assert crawler._team_failures == []

    @pytest.mark.asyncio
    async def test_an_empty_page_without_the_closure_notice_still_fails(self):
        """Exempting the closure page must not exempt a parser regression."""
        crawler = FoodCrawler()
        crawler._http.fetch_text = AsyncMock(
            return_value=CrawlResult.success(
                "<html><body>메뉴 정보가 없습니다.</body></html>",
                http_status=200,
                url="https://www.giantsclub.com/html/?pcode=207",
            ),
        )

        vendors = await crawler._crawl_team_food("LT", TEAM_FOOD_SOURCES["LT"])

        assert vendors == []
        assert [failure[1] for failure in crawler._team_failures] == [FailureCode.PARSE_EMPTY.value]

    @pytest.mark.asyncio
    async def test_run_saves_filtered_team_results(self):
        crawler = FoodCrawler()
        crawler._crawl_team_food = AsyncMock(return_value=[{"vendor": {"vendor_name": "매점"}}])
        crawler._save_to_db = MagicMock(return_value=(1, 0))

        records = await crawler.run(save=True, team_filter="LT")

        assert len(records) == 1
        crawler._crawl_team_food.assert_awaited_once_with("LT", TEAM_FOOD_SOURCES["LT"])
        crawler._save_to_db.assert_called_once_with(records)

    def test_save_to_db_persists_vendor_and_menu(self):
        session = MagicMock()
        vendor_repo = MagicMock()
        vendor_repo.save.return_value = MagicMock(id=7)
        menu_repo = MagicMock()
        crawler = FoodCrawler()
        crawler._raw_pages = [{"source_key": "lotte_giants_fnb"}]
        entry = {
            "team_code": "OB",
            "vendor": {"vendor_name": "매점"},
            "menus": [{"menu_name": "떡볶이", "price": 3000}],
        }

        with (
            patch("src.crawlers.food_crawler.SessionLocal") as session_local,
            patch("src.crawlers.food_crawler.save_raw_snapshots", return_value=1),
            patch("src.crawlers.food_crawler.StadiumFoodVendorRepository", return_value=vendor_repo),
            patch("src.crawlers.food_crawler.StadiumFoodMenuItemRepository", return_value=menu_repo),
        ):
            session_local.return_value.__enter__.return_value = session
            crawler._save_to_db([entry])

        menu_repo.save.assert_called_once_with({"vendor_id": 7, "menu_name": "떡볶이", "price": 3000})
        # Two commits, not one: the snapshots are committed before the domain rows, so a
        # domain write that dies still leaves the raw page a replay can re-parse.
        # Committing both together would discard the evidence along with the rows.
        assert session.commit.call_count == 2
        assert crawler._raw_pages == []
