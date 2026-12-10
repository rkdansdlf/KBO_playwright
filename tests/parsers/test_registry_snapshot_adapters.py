"""Snapshot replay adapters for previously unregistered source keys."""

from __future__ import annotations

from datetime import date

from src.parsers.registry import PARSER_REGISTRY, get_parser


class TestParkingAdapters:
    def test_daegu_and_ssg_parking_registered(self):
        assert "daegu_parking" in PARSER_REGISTRY
        assert "ssg_landers_parking" in PARSER_REGISTRY

    def test_daegu_parking_extracts_fees(self):
        parser = get_parser("daegu_parking")
        html = "<html><body>기본 요금: 1,000원 추가 요금: 500원</body></html>"
        result = parser(html, "daegu_parking", {})
        assert len(result) == 1
        assert result[0]["stadium_id"] == "DAEGU"
        assert {f["amount"] for f in result[0]["fee_rules"]} == {1000, 500}

    def test_ssg_parking_extracts_fees(self):
        parser = get_parser("ssg_landers_parking")
        html = "<html><body>경기 요금: 2,000원</body></html>"
        result = parser(html, "ssg_landers_parking", {})
        assert result[0]["stadium_id"] == "MUNHAK"


class TestSeatAdapters:
    def test_seat_keys_registered(self):
        assert "lg_twins_seat" in PARSER_REGISTRY
        assert "seoul_stadium_seat" in PARSER_REGISTRY

    def test_seat_page_extracts_sections(self):
        parser = get_parser("lg_twins_seat")
        html = "<html><body>중앙석 블루석 테이블석</body></html>"
        result = parser(html, "lg_twins_seat", {})
        names = {r["section_name"] for r in result}
        assert "중앙석" in names
        assert all(r["stadium_id"] == "JAMSIL" for r in result)


class TestNcFoodAdapter:
    def test_nc_food_seat_registered_and_parsed(self):
        assert "nc_dinos_food_seat" in PARSER_REGISTRY
        parser = get_parser("nc_dinos_food_seat")
        html = "<html><body>김밥: 3,000원 떡볶이: 4,000원</body></html>"
        result = parser(html, "nc_dinos_food_seat", {})
        assert len(result) == 1
        assert result[0]["vendor"]["stadium_id"] == "CHANGWON"
        assert {m["price"] for m in result[0]["menus"]} == {3000, 4000}


ROSTER_HTML = """
<html><body>
<div>오늘자 선수 등록현황</div>
<strong class="team">KIA</strong>
<ul><li><a href="/Kbo/Player.aspx?playerId=12345">홍길동</a></li></ul>
<div>오늘자 선수 말소현황</div>
<strong class="team">LG</strong>
<ul><li><a href="/Kbo/Player.aspx?playerId=67890">김철수</a></li></ul>
</body></html>
"""


class TestRosterAdapter:
    def test_today_roster_registered(self):
        assert "kbo_today_roster" in PARSER_REGISTRY

    def test_roster_parses_registered_and_deregistered(self):
        parser = get_parser("kbo_today_roster")
        result = parser(ROSTER_HTML, "kbo_today_roster", {"fetched_at": "2026-07-01T09:00:00"})
        by_action = {r["action"]: r for r in result}
        assert by_action["registered"]["player_id"] == 12345
        # The roster crawler's own team mapping (legacy HT code).
        assert by_action["registered"]["team_id"] == "HT"
        assert by_action["registered"]["transaction_date"] in ("2026-07-01", date(2026, 7, 1))
        assert by_action["deregistered"]["player_id"] == 67890


MOVEMENT_HTML = """
<html><body>
<table class="tbl-type02">
<thead><tr><th>일자</th><th>구분</th><th>팀</th><th>선수</th><th>비고</th></tr></thead>
<tbody>
<tr><td>2026-01-15</td><td>트레이드</td><td>KIA</td><td>홍길동</td><td>김철수 ↔ 홍길동</td></tr>
<tr><td>2026-01-16</td><td>FA</td><td>LG</td><td>김철수 투수</td><td></td></tr>
<tr><td>2026-01-17</td><td>신인</td><td>두산</td></tr>
<tr><td></td><td>웨이버</td><td>SSG</td><td>이영희</td><td>방출</td></tr>
</tbody>
</table>
</body></html>
"""


class TestPlayerMovementAdapter:
    """Offline replay of PlayerMovementCrawler's Trade.aspx table read."""

    def test_player_movement_registered(self):
        assert "kbo_player_movement" in PARSER_REGISTRY

    def test_extracts_rows_in_crawler_shape(self):
        parser = get_parser("kbo_player_movement")
        result = parser(MOVEMENT_HTML, "kbo_player_movement", {})
        assert result == [
            {
                "date": "2026-01-15",
                "section": "트레이드",
                "team_code": "KIA",
                "player_name": "홍길동",
                "remarks": "김철수 ↔ 홍길동",
            },
            {
                "date": "2026-01-16",
                "section": "FA",
                "team_code": "LG",
                "player_name": "김철수 투수",
                "remarks": "",
            },
        ]

    def test_short_and_dateless_rows_are_skipped(self):
        parser = get_parser("kbo_player_movement")
        result = parser(MOVEMENT_HTML, "kbo_player_movement", {})
        assert len(result) == 2
        assert all(r["date"] and r["section"] for r in result)

    def test_missing_table_returns_empty(self):
        parser = get_parser("kbo_player_movement")
        assert parser("<html><body>검색 결과가 없습니다</body></html>", "kbo_player_movement", {}) == []


class TestAwardAdapters:
    def test_award_keys_registered(self):
        assert "kbo_awards_wikipedia" in PARSER_REGISTRY
        assert "kbo_awards_yagoonara" in PARSER_REGISTRY

    def test_wikipedia_golden_glove_uses_positional_parser(self, monkeypatch):
        import src.crawlers.award_crawler as award_module
        from src.crawlers.award_crawler import AwardRecord

        seen = {}

        class FakeCrawler:
            def _parse_wiki_soup(self, soup, award_type):
                seen["award_type"] = award_type
                return [
                    AwardRecord(
                        year=2025, award_type=award_type, category="투수", player_name="홍길동", team_name="KIA"
                    )
                ]

        monkeypatch.setattr(award_module, "AwardCrawler", FakeCrawler)
        parser = get_parser("kbo_awards_wikipedia")
        result = parser(
            "<html><body>x</body></html>",
            "kbo_awards_wikipedia",
            {"source_url": "https://ko.wikipedia.org/wiki/KBO_골든글러브"},
        )
        assert seen["award_type"] == "골든글러브"
        assert result[0]["player_name"] == "홍길동"
        assert result[0]["award_type"] == "골든글러브"

    def test_wikipedia_mvp_default_branch(self, monkeypatch):
        import src.crawlers.award_crawler as award_module
        from src.crawlers.award_crawler import AwardRecord

        seen = {}

        class FakeCrawler:
            def _parse_wiki_soup(self, soup, award_type):
                seen["award_type"] = award_type
                return [
                    AwardRecord(year=2024, award_type=award_type, category=None, player_name="김철수", team_name="LG")
                ]

        monkeypatch.setattr(award_module, "AwardCrawler", FakeCrawler)
        parser = get_parser("kbo_awards_wikipedia")
        result = parser(
            "<html></html>", "kbo_awards_wikipedia", {"source_url": "https://ko.wikipedia.org/wiki/KBO_최우수선수상"}
        )
        assert seen["award_type"] == "MVP"
        assert result[0]["player_name"] == "김철수"
