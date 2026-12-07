from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from src.crawlers.player_batting_all_series_crawler import (
    BattingRowData,
    BattingSeriesCrawlRequest,
    TEAM_FILTER_REFRESH_WAIT_MS,
    _build_batting_data,
    _extract_basic2_stat_by_header,
    _extract_player_id_from_href,
    _finalize_batting_summary,
    _collect_basic2_pages,
    _collect_batting_stats_loop,
    _get_team_options,
    _handle_batting_fallback,
    _navigate_to_basic2,
    _apply_pa_sorting,
    _parse_basic2_header_data_legacy,
    _select_team_if_needed,
    _select_year_option,
    _select_series_option,
    _save_batting_if_needed,
    _is_basic2_headers,
    _merge_basic2_data,
    merge_batting_layout_fields,
    _parse_basic2_header_data_fast,
    parse_batting_stats_table,
    crawl_series_batting_stats,
    crawl_all_series,
    BattingCrawlContext,
    go_to_next_page,
    _parse_fast_row,
    build_batting_crawl_summary,
    get_series_mapping,
    safe_parse_number,
)


class TestGetSeriesMapping:
    def test_returns_dict(self):
        result = get_series_mapping()
        assert isinstance(result, dict)
        assert len(result) == 6

    def test_regular_mapping(self):
        result = get_series_mapping()
        assert result["regular"] == {"name": "KBO 정규시즌", "value": "0", "league": "REGULAR"}

    def test_all_keys_present(self):
        result = get_series_mapping()
        expected_keys = {"regular", "exhibition", "wildcard", "semi_playoff", "playoff", "korean_series"}
        assert set(result.keys()) == expected_keys

    def test_all_values_have_required_fields(self):
        result = get_series_mapping()
        for key, value in result.items():
            assert "name" in value
            assert "value" in value
            assert "league" in value


class TestSafeParseNumber:
    def test_integer(self):
        assert safe_parse_number("42", int) == 42

    def test_float(self):
        assert safe_parse_number("0.300", float) == 0.3

    def test_none_for_empty(self):
        assert safe_parse_number("", int) is None

    def test_none_for_none(self):
        assert safe_parse_number(None, int) is None

    def test_none_for_dash(self):
        assert safe_parse_number("-", int) is None

    def test_none_for_na(self):
        assert safe_parse_number("N/A", float) is None

    def test_whitespace_stripped(self):
        assert safe_parse_number("  42  ", int) == 42

    def test_invalid_string(self):
        assert safe_parse_number("abc", int) is None

    def test_zero_allowed(self):
        assert safe_parse_number("0", int) == 0

    def test_negative(self):
        assert safe_parse_number("-5", int) == -5

    def test_float_precision(self):
        result = safe_parse_number("0.333", float)
        assert result == 0.333


class TestExtractPlayerIdFromHref:
    def test_basic_href(self):
        assert _extract_player_id_from_href("/Player.aspx?playerId=12345") == 12345

    def test_href_with_extra_params(self):
        assert _extract_player_id_from_href("/Player.aspx?playerId=67890&season=2023") == 67890

    def test_none_href(self):
        assert _extract_player_id_from_href(None) is None

    def test_empty_href(self):
        assert _extract_player_id_from_href("") is None

    def test_no_player_id(self):
        assert _extract_player_id_from_href("/Player.aspx?other=value") is None

    def test_large_id(self):
        assert _extract_player_id_from_href("?playerId=999999") == 999999


class TestIsBasic2Headers:
    def test_basic2_with_BB(self):
        assert _is_basic2_headers(["이름", "BB", "SO"]) is True

    def test_basic2_with_slg(self):
        assert _is_basic2_headers(["이름", "SLG"]) is True

    def test_basic2_with_obp(self):
        assert _is_basic2_headers(["OBP"]) is True

    def test_basic2_with_ops(self):
        assert _is_basic2_headers(["OPS"]) is True

    def test_basic2_with_hbp(self):
        assert _is_basic2_headers(["HBP"]) is True

    def test_not_basic2(self):
        assert _is_basic2_headers(["이름", "AVG", "G", "AB"]) is False

    def test_empty_headers(self):
        assert _is_basic2_headers([]) is False

    def test_korean_headers(self):
        assert _is_basic2_headers(["볼넷"]) is True

    def test_combined_headers(self):
        assert _is_basic2_headers(["BB", "SO"]) is True


class _StubPlayerResolver:
    """Maps player_name -> canonical id, mirroring PlayerIdResolver.resolve_id."""

    def __init__(self, mapping):
        self.mapping = mapping

    def resolve_id(self, player_name, team_code, season, uniform_no=None, *, is_pitcher=None, position=None):
        return self.mapping.get(player_name)


class TestBuildBattingData:
    def _make_ctx(self, cells, series_key="regular", is_basic2=False, year=2023, resolver=None):
        return BattingRowData(
            cells=cells,
            player_id=12345,
            player_name="홍길동",
            team_code="LG",
            series_key=series_key,
            is_basic2=is_basic2,
            year=year,
            resolver=resolver,
        )

    def test_regular_basic1(self):
        cells = ["", "홍길동", "LG", "0.300", "120", "450", "100", "80", "20", "5", "15", "50", "10", "3", "2"]
        ctx = self._make_ctx(cells, series_key="regular", is_basic2=False)
        result = _build_batting_data(ctx)
        assert result["player_id"] == 12345
        assert result["player_name"] == "홍길동"
        assert result["team_code"] == "LG"
        assert result["season"] == 2023
        assert result["league"] == "REGULAR"
        assert result["avg"] == 0.3
        assert result["games"] == 120
        assert result["plate_appearances"] == 450
        assert result["at_bats"] == 100
        assert result["runs"] == 80
        assert result["hits"] == 20
        assert result["doubles"] == 5
        assert result["triples"] == 15
        assert result["home_runs"] == 50
        assert result["total_bases"] == 10
        assert result["rbi"] == 3
        assert result["sacrifice_hits"] == 2

    def test_regular_basic2(self):
        cells = [
            "",
            "홍길동",
            "LG",
            "0.300",
            "30",
            "5",
            "10",
            "15",
            "3",
            "0.500",
            "0.400",
            "0.900",
            "5",
            "0.250",
            "0.200",
        ]
        ctx = self._make_ctx(cells, series_key="regular", is_basic2=True)
        result = _build_batting_data(ctx)
        assert result["avg"] == 0.3
        assert result["walks"] == 30
        assert result["intentional_walks"] == 5
        assert result["hbp"] == 10
        assert result["strikeouts"] == 15
        assert result["gdp"] == 3
        assert result["slg"] == 0.5
        assert result["obp"] == 0.4
        assert result["ops"] == 0.9
        assert result["extra_stats"]["multi_hits"] == 5
        assert result["extra_stats"]["risp_avg"] == 0.25
        assert result["extra_stats"]["pinch_hit_avg"] == 0.2

    def test_exhibition_series(self):
        cells = ["", "홍길동", "LG", "0.250"]
        ctx = self._make_ctx(cells, series_key="exhibition")
        result = _build_batting_data(ctx)
        assert result["league"] == "EXHIBITION"

    def test_playoff_series(self):
        cells = ["", "홍길동", "LG", "0.350"]
        ctx = self._make_ctx(cells, series_key="playoff")
        result = _build_batting_data(ctx)
        assert result["league"] == "PLAYOFF"

    def test_year_fallback(self):
        cells = ["", "홍길동", "LG", "0.300"]
        ctx = self._make_ctx(cells, year=None)
        result = _build_batting_data(ctx)
        assert result["season"] >= 2024

    def test_short_cells(self):
        cells = ["", "홍길동", "LG"]
        ctx = self._make_ctx(cells)
        result = _build_batting_data(ctx)
        assert result["avg"] is None
        assert result["games"] is None

    def test_non_regular_series(self):
        cells = [
            "",
            "홍길동",
            "LG",
            "0.280",
            "50",
            "200",
            "30",
            "15",
            "3",
            "2",
            "5",
            "10",
            "2",
            "1",
            "3",
            "5",
            "2",
            "1",
        ]
        ctx = self._make_ctx(cells, series_key="korean_series")
        result = _build_batting_data(ctx)
        assert result["league"] == "KOREAN_SERIES"
        assert result["hits"] == 15
        assert result["doubles"] == 3
        assert result["triples"] == 2
        assert result["home_runs"] == 5
        assert result["stolen_bases"] == 2
        assert result["caught_stealing"] == 1
        assert result["walks"] == 3
        assert result["hbp"] == 5
        assert result["strikeouts"] == 2
        assert result["gdp"] == 1

    def test_resolver_id_replaces_href_id(self):
        """href의 순번 id는 유령 신원일 수 있다. 리졸버가 실존 id를 주면 그걸 쓴다."""
        cells = ["", "김범준", "HH", "0.300", "120", "450", "100", "80", "20", "5", "15", "50", "10", "3", "2"]
        ctx = BattingRowData(
            cells=cells,
            player_id=126,
            player_name="김범준",
            team_code="HH",
            series_key="regular",
            is_basic2=False,
            year=2026,
            resolver=_StubPlayerResolver({"김범준": 50710}),
        )
        result = _build_batting_data(ctx)
        assert result["player_id"] == 50710

    def test_resolver_abstention_keeps_href_id(self):
        cells = ["", "김범준", "HH", "0.300", "120", "450", "100", "80", "20", "5", "15", "50", "10", "3", "2"]
        ctx = BattingRowData(
            cells=cells,
            player_id=126,
            player_name="김범준",
            team_code="HH",
            series_key="regular",
            is_basic2=False,
            year=2026,
            resolver=_StubPlayerResolver({}),
        )
        result = _build_batting_data(ctx)
        assert result["player_id"] == 126


class TestExtractBasic2StatByHeader:
    def test_walks(self):
        batting_data = {}
        _extract_basic2_stat_by_header("BB", ["", "", "", "", "30"], batting_data)
        assert batting_data["walks"] == 30

    def test_strikeouts(self):
        batting_data = {}
        _extract_basic2_stat_by_header("SO", ["", "", "", "", "", "", "", "15"], batting_data)
        assert batting_data["strikeouts"] == 15

    def test_slg(self):
        batting_data = {}
        _extract_basic2_stat_by_header("SLG", ["", "", "", "", "", "", "", "", "", "0.500"], batting_data)
        assert batting_data["slg"] == 0.5

    def test_extra_stat(self):
        batting_data = {}
        _extract_basic2_stat_by_header("MH", ["", "", "", "", "", "", "", "", "", "", "", "", "5"], batting_data)
        assert batting_data["extra_stats"]["multi_hits"] == 5

    def test_unknown_header(self):
        batting_data = {}
        _extract_basic2_stat_by_header("UNKNOWN", ["", "", "", "10"], batting_data)
        assert "UNKNOWN" not in batting_data

    def test_cells_too_short(self):
        batting_data = {}
        _extract_basic2_stat_by_header("BB", ["", "", ""], batting_data)
        assert "walks" not in batting_data


class TestParseFastRow:
    def test_basic_row(self):
        row = {
            "cells": ["", "홍길동", "LG", "0.300", "120"],
            "linkHref": "/Player.aspx?playerId=12345",
            "linkText": "홍길동",
        }
        result = _parse_fast_row(row, "BB", 2023, {})
        assert result is not None
        player_id, data = result
        assert player_id == 12345
        assert data["player_name"] == "홍길동"

    def test_short_cells(self):
        row = {"cells": ["", "홍길동"], "linkHref": "/Player.aspx?playerId=12345"}
        result = _parse_fast_row(row, "BB", 2023, {})
        assert result is None

    def test_no_player_id(self):
        row = {"cells": ["", "홍길동", "LG"], "linkHref": "/Player.aspx?other=value"}
        result = _parse_fast_row(row, "BB", 2023, {})
        assert result is None

    @patch("src.crawlers.player_batting_all_series_crawler.get_team_code")
    def test_team_code_lookup(self, mock_get_team_code):
        mock_get_team_code.return_value = "LG"
        row = {
            "cells": ["", "홍길동", "LG", "0.300", "120"],
            "linkHref": "/Player.aspx?playerId=12345",
            "linkText": "홍길동",
        }
        result = _parse_fast_row(row, "BB", 2023, {})
        assert result is not None
        _, data = result
        assert data["team_code"] == "LG"

    @patch("src.crawlers.player_batting_all_series_crawler.get_team_code")
    def test_team_mapping_fallback(self, mock_get_team_code):
        mock_get_team_code.return_value = None
        row = {
            "cells": ["", "홍길동", "LG", "0.300", "120"],
            "linkHref": "/Player.aspx?playerId=12345",
            "linkText": "홍길동",
        }
        team_mapping = {"LG": "LG"}
        result = _parse_fast_row(row, "BB", 2023, team_mapping)
        assert result is not None
        _, data = result
        assert data["team_code"] == "LG"


class TestBuildBattingCrawlSummary:
    def test_all_valid(self):
        rows = [
            {
                "player_id": 1,
                "player_name": "A",
                "season": 2023,
                "team_code": "LG",
                "avg": 0.300,
                "games": 120,
                "at_bats": 400,
            },
            {
                "player_id": 2,
                "player_name": "B",
                "season": 2023,
                "team_code": "SS",
                "avg": 0.280,
                "games": 110,
                "at_bats": 380,
            },
        ]
        summary, valid = build_batting_crawl_summary(rows)
        assert summary["processed_rows"] == 2
        assert summary["valid_rows"] == 2
        assert summary["filtered_rows"] == 0
        assert len(valid) == 2

    def test_empty_list(self):
        summary, valid = build_batting_crawl_summary([])
        assert summary["processed_rows"] == 0
        assert summary["valid_rows"] == 0
        assert len(valid) == 0


class TestFinalizeBattingSummary:
    def test_returns_valid_data(self):
        all_players = [
            {
                "player_id": 1,
                "player_name": "A",
                "season": 2023,
                "team_code": "LG",
                "avg": 0.300,
                "games": 120,
                "at_bats": 400,
            },
            {
                "player_id": 2,
                "player_name": "B",
                "season": 2023,
                "team_code": "SS",
                "avg": 0.280,
                "games": 110,
                "at_bats": 380,
            },
        ]
        series_info = {"name": "정규시즌"}
        result = _finalize_batting_summary(all_players, series_info)
        assert len(result) == 2

    def test_empty_input(self):
        result = _finalize_batting_summary([], {"name": "테스트"})
        assert result == []


class TestBattingPageParsers:
    def test_fast_basic1_table_parser_builds_normalized_payload(self):
        page = MagicMock()
        page.evaluate.return_value = {
            "is_basic2": False,
            "results": [
                {
                    "player_id": 123,
                    "player_name": "홍길동",
                    "team_name": "LG 트윈스",
                    "raw_cells": [
                        "1",
                        "홍길동",
                        "LG 트윈스",
                        "0.333",
                        "10",
                        "40",
                        "30",
                        "12",
                        "3",
                        "1",
                        "2",
                        "8",
                        "1",
                        "0",
                        "4",
                        "1",
                        "5",
                        "0",
                        "0",
                    ],
                },
            ],
        }

        with (
            patch("src.crawlers.player_batting_all_series_crawler.get_team_mapping_for_year"),
            patch("src.crawlers.player_batting_all_series_crawler.resolve_team_code", return_value="LG"),
        ):
            records = parse_batting_stats_table(page, "regular", 2025, use_fast=True)

        assert records[0]["player_id"] == 123
        assert records[0]["team_code"] == "LG"
        assert records[0]["season"] == 2025
        assert records[0]["avg"] == 0.333
        assert records[0]["home_runs"] == 8

    def test_fast_table_parser_returns_empty_for_invalid_extraction(self):
        page = MagicMock()
        page.evaluate.return_value = {"is_basic2": False, "results": []}

        records = parse_batting_stats_table(page, "regular", 2025, use_fast=True)

        assert records == []

    def test_fast_basic2_header_parser_extracts_requested_stat(self):
        page = MagicMock()
        page.query_selector.return_value = None
        rows = [
            {
                "cells": ["1", "홍길동", "LG", "0.333", "12"],
                "linkHref": "/Player/Detail.aspx?playerId=123",
                "linkText": "홍길동",
            },
        ]

        with (
            patch("src.crawlers.player_batting_all_series_crawler.extract_rows_fast", return_value=rows),
            patch(
                "src.crawlers.player_batting_all_series_crawler.get_team_mapping_for_year", return_value={"LG": "LG"}
            ),
            patch("src.crawlers.player_batting_all_series_crawler.get_team_code", return_value="LG"),
        ):
            records = _parse_basic2_header_data_fast(page, "BB", "볼넷", 2025)

        assert records == {
            123: {
                "player_id": 123,
                "player_name": "홍길동",
                "team_code": "LG",
                "walks": 12,
            },
        }

    def test_merge_basic2_data_updates_only_non_identity_values(self):
        basic1 = [
            {
                "player_id": 123,
                "player_name": "홍길동",
                "team_code": "LG",
                "season": 2025,
                "league": "REGULAR",
                "avg": 0.3,
            },
        ]

        with patch(
            "src.crawlers.player_batting_all_series_crawler.crawl_basic2_with_headers",
            return_value={
                123: {
                    "player_id": 123,
                    "player_name": "다른 이름",
                    "team_code": "SS",
                    "walks": 12,
                    "ops": None,
                },
            },
        ):
            merged = _merge_basic2_data(basic1, MagicMock(), 2025, {}, MagicMock())

        assert merged == [
            {
                "player_id": 123,
                "player_name": "홍길동",
                "team_code": "LG",
                "season": 2025,
                "league": "REGULAR",
                "avg": 0.3,
                "walks": 12,
            },
        ]

    def test_legacy_table_parser_reads_dom_rows(self):
        class Node:
            def __init__(self, text="", *, href=None, children=None):
                self.text = text
                self.href = href
                self.children = children or {}

            def get_attribute(self, name):
                return self.href if name == "href" else None

            def query_selector(self, selector):
                return self.children.get(selector)

            def query_selector_all(self, selector):
                return self.children.get(selector, [])

            def text_content(self):
                return self.text

        headers = [
            Node(value) for value in ["순위", "선수명", "팀명", "AVG", "G", "PA", "AB", "R", "H", "2B", "3B", "HR"]
        ]
        cells = [Node(value) for value in ["1", "홍길동", "LG", "0.333", "10", "40", "30", "8", "12", "3", "1", "2"]]
        cells[1].children["a"] = Node("홍길동", href="/Player/Detail.aspx?playerId=123")
        row = Node(children={"td": cells})
        table = Node(children={"thead": Node(children={"th": headers}), "tbody": Node(children={"tr": [row]})})
        page = MagicMock()
        page.query_selector.side_effect = lambda selector: table if selector == "table" else None

        with (
            patch("src.crawlers.player_batting_all_series_crawler.get_team_mapping_for_year"),
            patch("src.crawlers.player_batting_all_series_crawler.resolve_team_code", return_value="LG"),
        ):
            records = parse_batting_stats_table(page, "regular", 2025, use_fast=False)

        assert records[0]["player_id"] == 123
        assert records[0]["hits"] == 12
        assert records[0]["home_runs"] == 2

    def test_legacy_basic2_parser_reads_header_specific_stat(self):
        class Node:
            def __init__(self, text="", *, href=None, children=None):
                self.text = text
                self.href = href
                self.children = children or {}

            def get_attribute(self, name):
                return self.href if name == "href" else None

            def query_selector(self, selector):
                return self.children.get(selector)

            def query_selector_all(self, selector):
                return self.children.get(selector, [])

            def text_content(self):
                return self.text

        cells = [Node(value) for value in ["1", "홍길동", "LG", "0.333", "12"]]
        cells[1].children["a"] = Node("홍길동", href="/Player/Detail.aspx?playerId=123")
        row = Node(children={"td": cells})
        table = Node(children={"tbody": Node(children={"tr": [row]})})
        page = MagicMock()
        page.query_selector.side_effect = lambda selector: table if selector == "table" else None

        with (
            patch(
                "src.crawlers.player_batting_all_series_crawler.get_team_mapping_for_year", return_value={"LG": "LG"}
            ),
            patch("src.crawlers.player_batting_all_series_crawler.get_team_code", return_value="LG"),
        ):
            records = _parse_basic2_header_data_legacy(page, "BB", "볼넷", 2025)

        assert records[123]["walks"] == 12

    def test_collect_basic2_pages_merges_duplicate_player_rows(self):
        page = MagicMock()
        players = {}

        with (
            patch("src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector", side_effect=[True, True]),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 1, "avg": 0.3}],
                    [{"player_id": 1, "walks": 10}, {"player_id": 2, "avg": 0.2}],
                ],
            ),
            patch("src.crawlers.player_batting_all_series_crawler.go_to_next_page", side_effect=[True, False]),
        ):
            _collect_basic2_pages(page, 2025, players)

        assert players == {
            1: {"player_id": 1, "avg": 0.3, "walks": 10},
            2: {"player_id": 2, "avg": 0.2},
        }

    def _merge_two_pages(self, rows):
        players: dict = {}
        page = MagicMock()
        with (
            patch(
                "src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector",
                side_effect=[True, True],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[[dict(row)] for row in rows],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.go_to_next_page",
                side_effect=[True, False],
            ),
        ):
            _collect_basic2_pages(page, 2004, players)
        return players[91511]

    def test_collect_basic2_pages_keeps_both_layouts_regardless_of_page_order(self):
        """A layout's missing column is not a value, and must not overwrite one.

        The batting page carries different columns depending on its layout, and
        ``_build_batting_data`` reads a fixed index per branch. The basic2 branch
        fills ``walks``/``hbp``; the regular branch fills ``plate_appearances``
        and the sacrifices. Each names the other branch's columns anyway, and a
        cell outside its own headers reads as ``None`` from
        ``safe_parse_number``.

        ``dict.update`` accepts that ``None`` as an answer, so when the regular
        layout was paged in after basic2 the walk counts were erased while the
        sacrifices stayed. That is not hypothetical: season rows exist with
        ``walks`` NULL next to a real ``sacrifice_hits`` of 24.

        Both orders are asserted because only one of them loses data, so a test
        that happened to page basic2 last would have passed against the defect.
        """
        basic2_row = {"player_id": 91511, "walks": 63, "hbp": 4}
        regular_row = {
            "player_id": 91511,
            "plate_appearances": 581,
            "sacrifice_hits": 24,
            "sacrifice_flies": 2,
            "walks": None,
            "hbp": None,
        }

        for label, rows in (
            ("basic2 then regular", [basic2_row, regular_row]),
            ("regular then basic2", [regular_row, basic2_row]),
        ):
            merged = self._merge_two_pages(rows)

            assert merged["walks"] == 63, f"the basic2 walk count was lost, {label}"
            assert merged["hbp"] == 4, f"the basic2 HBP was lost, {label}"
            assert merged["sacrifice_hits"] == 24, f"the sacrifice hits were lost, {label}"
            assert merged["sacrifice_flies"] == 2, f"the sacrifice flies were lost, {label}"
            assert merged["plate_appearances"] == 581, f"the plate appearances were lost, {label}"

    def test_collect_basic2_pages_still_overwrites_a_value_with_a_later_value(self):
        """Skipping ``None`` must not mean keeping a stale reading.

        Within one layout the pager repeats players and the later row is the
        corrected one. Treating "absent" as "unchanged" would pin the first
        page's numbers for the whole crawl.
        """
        players: dict = {}
        page = MagicMock()

        with (
            patch(
                "src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector",
                side_effect=[True, True],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 1, "walks": 10, "hbp": 2}],
                    [{"player_id": 1, "walks": 14, "hbp": 2}],
                ],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.go_to_next_page",
                side_effect=[True, False],
            ),
        ):
            _collect_basic2_pages(page, 2025, players)

        assert players[1]["walks"] == 14

    def test_collect_basic2_pages_keeps_zero_distinct_from_absent(self):
        """A reported zero is a result; only an absent cell is not.

        Collapsing both into "unchanged" would pin the earlier reading for a
        player whose later row genuinely reports zero walks.
        """
        players: dict = {}
        page = MagicMock()

        with (
            patch(
                "src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector",
                side_effect=[True, True],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 1, "walks": 10}],
                    [{"player_id": 1, "walks": 0}],
                ],
            ),
            patch(
                "src.crawlers.player_batting_all_series_crawler.go_to_next_page",
                side_effect=[True, False],
            ),
        ):
            _collect_basic2_pages(page, 2025, players)

        assert players[1]["walks"] == 0

    def test_go_to_next_page_clicks_enabled_number_button(self):
        page = MagicMock()
        button = MagicMock()
        button.get_attribute.return_value = None
        page.query_selector.side_effect = [MagicMock(), button]
        policy = MagicMock()

        moved = go_to_next_page(page, 1, policy)

        assert moved is True
        policy.delay.assert_called_once()
        assert page.query_selector.call_args_list[0].args[0] == 'td[id*="paging"], div.paging'
        page.click.assert_called_once_with('a[href*="btnNo2"]', timeout=15000)

    def test_navigate_to_basic2_returns_false_when_link_is_unavailable(self):
        with patch("src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector", return_value=False):
            moved = _navigate_to_basic2(MagicMock(), None)

        assert moved is False

    def test_crawl_series_orchestrates_basic1_basic2_and_finalization(self):
        page = MagicMock()
        browser = MagicMock()
        context = MagicMock()
        context.new_page.return_value = page
        browser.new_context.return_value = context
        playwright = MagicMock()
        playwright.chromium.launch.return_value = browser
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        manager.__exit__.return_value = False

        def _collect(ctx):
            ctx.all_players_data.append({"player_id": 123, "player_name": "홍길동"})

        crawled = [{"player_id": 123, "player_name": "홍길동", "walks": 12}]

        with (
            patch("src.crawlers.player_batting_all_series_crawler.sync_playwright", return_value=manager),
            patch("src.crawlers.player_batting_all_series_crawler.install_sync_resource_blocking"),
            patch("src.crawlers.player_batting_all_series_crawler.compliance") as mock_compliance,
            patch("src.crawlers.player_batting_all_series_crawler._select_season_and_series"),
            patch(
                "src.crawlers.player_batting_all_series_crawler._get_team_options",
                return_value=[{"value": "", "text": "전체"}],
            ),
            patch("src.crawlers.player_batting_all_series_crawler._collect_batting_stats_loop", side_effect=_collect),
            patch("src.crawlers.player_batting_all_series_crawler._merge_basic2_data", return_value=crawled),
            patch("src.crawlers.player_batting_all_series_crawler._finalize_batting_summary", return_value=crawled),
            patch("src.crawlers.player_batting_all_series_crawler._save_batting_if_needed") as save,
        ):
            mock_compliance.is_allowed_sync.return_value = True
            result = crawl_series_batting_stats(
                BattingSeriesCrawlRequest(year=2025, series_key="regular", save_to_db=True, headless=True),
            )

        assert result == crawled
        playwright.chromium.launch.assert_called_once_with(headless=True)
        browser.close.assert_called_once()
        save.assert_called_once_with(crawled, save_to_db=True)

    def test_crawl_series_uses_db_fallback_when_kbo_page_is_blocked(self):
        page = MagicMock()
        browser = MagicMock()
        context = MagicMock()
        context.new_page.return_value = page
        browser.new_context.return_value = context
        playwright = MagicMock()
        playwright.chromium.launch.return_value = browser
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        manager.__exit__.return_value = False
        fallback_rows = [{"player_id": 123, "player_name": "홍길동", "source": "FALLBACK"}]

        with (
            patch("src.crawlers.player_batting_all_series_crawler.sync_playwright", return_value=manager),
            patch("src.crawlers.player_batting_all_series_crawler.install_sync_resource_blocking"),
            patch("src.crawlers.player_batting_all_series_crawler.compliance") as mock_compliance,
            patch(
                "src.crawlers.player_batting_all_series_crawler.fallback_batting_from_db",
                return_value=fallback_rows,
            ) as db_fallback,
            patch("src.crawlers.player_batting_all_series_crawler.FallbackMonitor.log_fallback"),
            patch(
                "src.crawlers.player_batting_all_series_crawler._finalize_batting_summary",
                side_effect=lambda rows, _series_info: rows,
            ),
            patch("src.crawlers.player_batting_all_series_crawler._save_batting_if_needed") as save,
        ):
            mock_compliance.is_allowed_sync.return_value = False
            result = crawl_series_batting_stats(
                BattingSeriesCrawlRequest(year=2025, series_key="regular", save_to_db=True, headless=True),
            )

        assert result == [{"player_id": 123, "player_name": "홍길동", "source": "FALLBACK_AUTO"}]
        db_fallback.assert_called_once_with(2025, "regular", reason="KBO robots.txt blocked")
        page.goto.assert_not_called()
        save.assert_called_once_with(result, save_to_db=True)
        browser.close.assert_called_once()

    def test_crawl_series_rejects_unknown_series_before_browser_start(self):
        with patch("src.crawlers.player_batting_all_series_crawler.sync_playwright") as browser:
            result = crawl_series_batting_stats(BattingSeriesCrawlRequest(year=2025, series_key="unknown"))

        assert result == []
        browser.assert_not_called()

    def test_season_and_series_selectors_wait_and_apply_values(self):
        page = MagicMock()
        policy = MagicMock()

        with patch("src.crawlers.player_batting_all_series_crawler.retry_wait_for_selector", return_value=True):
            _select_year_option(page, 2025, policy)
            _select_series_option(page, "0", policy)

        page.select_option.assert_any_call(
            'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeason$ddlSeason"]',
            "2025",
        )
        page.select_option.assert_any_call(
            'select[name="ctl00$ctl00$ctl00$cphContents$cphContents$cphContents$ddlSeries$ddlSeries"]',
            value="0",
        )
        assert policy.delay.call_count == 2

    def test_team_helpers_extract_select_and_sort(self):
        page = MagicMock()
        page.eval_on_selector_all.return_value = [{"value": "LG", "text": "LG"}, {"value": "", "text": "전체"}]
        page.query_selector.return_value = MagicMock()
        policy = MagicMock()

        options = _get_team_options(page, by_team=True)
        selected = _select_team_if_needed(page, options[0], by_team=True, policy=policy)
        _apply_pa_sorting(page, policy)

        assert options == [{"value": "LG", "text": "LG"}]
        assert selected is True
        assert page.select_option.called
        page.wait_for_function.assert_called_once()
        page.wait_for_timeout.assert_called_once_with(TEAM_FILTER_REFRESH_WAIT_MS)
        assert page.click.called

    def test_collect_batting_loop_updates_duplicate_player_until_last_page(self):
        page = MagicMock()
        policy = MagicMock()
        data = []
        ctx = BattingCrawlContext(
            page=page,
            year=2025,
            series_key="regular",
            iteration_targets=[{"value": "", "text": "전체"}],
            by_team=False,
            limit=None,
            policy=policy,
            unique_players=set(),
            all_players_data=data,
        )

        with (
            patch("src.crawlers.player_batting_all_series_crawler._apply_pa_sorting"),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 1, "avg": 0.3}],
                    [{"player_id": 1, "walks": 12}, {"player_id": 2, "avg": 0.2}],
                ],
            ),
            patch("src.crawlers.player_batting_all_series_crawler.go_to_next_page", side_effect=[True, False]),
        ):
            _collect_batting_stats_loop(ctx)

        assert data == [{"player_id": 1, "avg": 0.3, "walks": 12}, {"player_id": 2, "avg": 0.2}]

    def test_collect_batting_loop_does_not_lose_fields_to_a_later_absent_column(self):
        """The duplicate-player fold carries the same layouts as the pager above.

        ``_collect_batting_loop`` folds a player who appears on two pages into the
        row already collected. The rows come from the same per-layout parsing, so
        the second page can be the branch that does not own ``walks`` and reports
        ``None`` for it -- which used to erase the count the first page supplied.
        """
        page = MagicMock()
        policy = MagicMock()
        data = []
        ctx = BattingCrawlContext(
            page=page,
            year=2004,
            series_key="regular",
            iteration_targets=[{"value": "", "text": "전체"}],
            by_team=False,
            limit=None,
            policy=policy,
            unique_players=set(),
            all_players_data=data,
        )

        with (
            patch("src.crawlers.player_batting_all_series_crawler._apply_pa_sorting"),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 91511, "walks": 63, "hbp": 4}],
                    [{"player_id": 91511, "sacrifice_hits": 24, "sacrifice_flies": 2, "walks": None, "hbp": None}],
                ],
            ),
            patch("src.crawlers.player_batting_all_series_crawler.go_to_next_page", side_effect=[True, False]),
        ):
            _collect_batting_stats_loop(ctx)

        assert data[0]["walks"] == 63
        assert data[0]["hbp"] == 4
        assert data[0]["sacrifice_hits"] == 24
        assert data[0]["sacrifice_flies"] == 2


class TestBasic2MergeRespectsTeamSplits:
    """basic2 carries league-wide season totals, so it may only enrich a whole season.

    A ``by_team=True`` crawl keeps one row per ``(player_id, team_code)``. For a
    player traded mid-season those rows hold *that team's* share, and the basic2
    page reports one league-wide total for the player. Writing that total onto a
    split row states a number the row never had -- and since the PA contract is
    ``PA = AB + BB + HBP + SH + SF``, it manufactures a quality-gate violation
    instead of removing one.
    """

    @staticmethod
    def _merge(basic1, basic2):
        with patch(
            "src.crawlers.player_batting_all_series_crawler.crawl_basic2_with_headers",
            return_value=basic2,
        ):
            return _merge_basic2_data(basic1, MagicMock(), 2026, {}, MagicMock())

    def test_team_split_rows_survive_the_merge(self):
        split_rows = [
            {"player_id": 62700, "team_code": "KIA", "plate_appearances": 248, "at_bats": 225},
            {"player_id": 62700, "team_code": "HH", "plate_appearances": 96, "at_bats": 92},
        ]

        merged = self._merge(split_rows, {62700: {"player_id": 62700, "team_code": "HH", "walks": 30}})

        assert len(merged) == 2
        assert [row["team_code"] for row in merged] == ["KIA", "HH"]
        assert merged[0]["plate_appearances"] == 248
        assert merged[1]["plate_appearances"] == 96

    def test_a_split_player_does_not_receive_the_league_wide_total(self):
        split_rows = [
            {"player_id": 62700, "team_code": "KIA", "plate_appearances": 248},
            {"player_id": 62700, "team_code": "HH", "plate_appearances": 96},
        ]

        merged = self._merge(split_rows, {62700: {"player_id": 62700, "team_code": "HH", "walks": 30}})

        assert all("walks" not in row for row in merged)

    def test_a_single_row_player_still_receives_basic2(self):
        rows = [{"player_id": 52605, "team_code": "KIA", "plate_appearances": 593}]

        merged = self._merge(rows, {52605: {"player_id": 52605, "team_code": "KIA", "walks": 85}})

        assert merged[0]["walks"] == 85

    def test_rows_absent_from_basic2_are_not_dropped(self):
        rows = [
            {"player_id": 1, "team_code": "LG", "plate_appearances": 10},
            {"player_id": 2, "team_code": "SS", "plate_appearances": 20},
        ]

        merged = self._merge(rows, {1: {"player_id": 1, "team_code": "LG", "walks": 5}})

        assert [row["player_id"] for row in merged] == [1, 2]

    def test_the_merge_returns_the_callers_list(self):
        rows = [{"player_id": 1, "team_code": "LG", "plate_appearances": 10}]

        merged = self._merge(rows, {1: {"player_id": 1, "team_code": "LG", "walks": 5}})

        assert merged is rows

    def test_basic2_is_merged_when_team_splits_are_preserved(self):
        page = MagicMock()
        browser = MagicMock()
        context = MagicMock()
        context.new_page.return_value = page
        browser.new_context.return_value = context
        playwright = MagicMock()
        playwright.chromium.launch.return_value = browser
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        manager.__exit__.return_value = False

        def _collect(ctx):
            ctx.all_players_data.append({"player_id": 123, "player_name": "홍길동", "team_code": "LG"})

        merged_rows = [{"player_id": 123, "player_name": "홍길동", "team_code": "LG", "walks": 12}]

        with (
            patch("src.crawlers.player_batting_all_series_crawler.sync_playwright", return_value=manager),
            patch("src.crawlers.player_batting_all_series_crawler.install_sync_resource_blocking"),
            patch("src.crawlers.player_batting_all_series_crawler.compliance") as mock_compliance,
            patch("src.crawlers.player_batting_all_series_crawler._select_season_and_series"),
            patch(
                "src.crawlers.player_batting_all_series_crawler._get_team_options",
                return_value=[{"value": "LG", "text": "LG"}],
            ),
            patch("src.crawlers.player_batting_all_series_crawler._collect_batting_stats_loop", side_effect=_collect),
            patch(
                "src.crawlers.player_batting_all_series_crawler._merge_basic2_data",
                return_value=merged_rows,
            ) as merge,
            patch(
                "src.crawlers.player_batting_all_series_crawler._finalize_batting_summary",
                side_effect=lambda rows, _series_info: rows,
            ),
            patch("src.crawlers.player_batting_all_series_crawler._save_batting_if_needed"),
        ):
            mock_compliance.is_allowed_sync.return_value = True
            crawl_series_batting_stats(
                BattingSeriesCrawlRequest(year=2026, series_key="regular", headless=True, by_team=True),
            )

        merge.assert_called_once()

    def test_basic2_is_not_merged_for_postseason_series(self):
        page = MagicMock()
        browser = MagicMock()
        context = MagicMock()
        context.new_page.return_value = page
        browser.new_context.return_value = context
        playwright = MagicMock()
        playwright.chromium.launch.return_value = browser
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        manager.__exit__.return_value = False

        def _collect(ctx):
            ctx.all_players_data.append({"player_id": 123, "player_name": "홍길동", "team_code": "LG"})

        with (
            patch("src.crawlers.player_batting_all_series_crawler.sync_playwright", return_value=manager),
            patch("src.crawlers.player_batting_all_series_crawler.install_sync_resource_blocking"),
            patch("src.crawlers.player_batting_all_series_crawler.compliance") as mock_compliance,
            patch("src.crawlers.player_batting_all_series_crawler._select_season_and_series"),
            patch(
                "src.crawlers.player_batting_all_series_crawler._get_team_options",
                return_value=[{"value": "LG", "text": "LG"}],
            ),
            patch("src.crawlers.player_batting_all_series_crawler._collect_batting_stats_loop", side_effect=_collect),
            patch("src.crawlers.player_batting_all_series_crawler._merge_basic2_data") as merge,
            patch(
                "src.crawlers.player_batting_all_series_crawler._finalize_batting_summary",
                side_effect=lambda rows, _series_info: rows,
            ),
            patch("src.crawlers.player_batting_all_series_crawler._save_batting_if_needed"),
        ):
            mock_compliance.is_allowed_sync.return_value = True
            crawl_series_batting_stats(
                BattingSeriesCrawlRequest(year=2026, series_key="korean_series", headless=True, by_team=True),
            )

        merge.assert_not_called()


class TestMergeBattingLayoutFields:
    """The single place that decides which reading survives a fold."""

    def test_an_absent_column_does_not_replace_a_value(self):
        target = {"player_id": 1, "walks": 63, "sacrifice_hits": 24}

        merge_batting_layout_fields(target, {"walks": None, "sacrifice_hits": None, "plate_appearances": 581})

        assert target == {"player_id": 1, "walks": 63, "sacrifice_hits": 24, "plate_appearances": 581}

    def test_a_reported_zero_does_replace_a_value(self):
        target = {"player_id": 1, "walks": 63}

        merge_batting_layout_fields(target, {"walks": 0})

        assert target["walks"] == 0

    def test_a_real_value_replaces_an_earlier_one(self):
        target = {"player_id": 1, "walks": 10}

        merge_batting_layout_fields(target, {"walks": 14})

        assert target["walks"] == 14

    def test_identity_fields_are_not_replaced_by_a_later_disagreement(self):
        target = {"player_id": 1, "player_name": "홍길동", "team_code": "LG", "source": "CRAWLER"}

        merge_batting_layout_fields(
            target,
            {"player_id": 2, "player_name": "다른 이름", "team_code": "SS", "season": 2025, "source": "FALLBACK"},
        )

        assert target == {"player_id": 1, "player_name": "홍길동", "team_code": "LG", "source": "CRAWLER"}

    def test_the_target_is_edited_in_place(self):
        """Callers hold this dict in a registry keyed by player id."""
        target = {"player_id": 1}
        registry = {1: target}

        merge_batting_layout_fields(target, {"walks": 5})

        assert registry[1] is target
        assert registry[1]["walks"] == 5

    def test_collect_batting_loop_preserves_team_split_rows(self):
        page = MagicMock()
        policy = MagicMock()
        data = []
        ctx = BattingCrawlContext(
            page=page,
            year=2021,
            series_key="regular",
            iteration_targets=[{"value": "LG", "text": "LG"}],
            by_team=False,
            limit=None,
            policy=policy,
            unique_players=set(),
            all_players_data=data,
            preserve_team_splits=True,
        )

        with (
            patch("src.crawlers.player_batting_all_series_crawler._apply_pa_sorting"),
            patch(
                "src.crawlers.player_batting_all_series_crawler.parse_batting_stats_table",
                side_effect=[
                    [{"player_id": 1, "team_code": "LG", "hits": 3}],
                    [{"player_id": 1, "team_code": "KH", "hits": 2}],
                ],
            ),
            patch("src.crawlers.player_batting_all_series_crawler.go_to_next_page", side_effect=[True, False]),
        ):
            _collect_batting_stats_loop(ctx)

        assert data == [
            {"player_id": 1, "team_code": "LG", "hits": 3},
            {"player_id": 1, "team_code": "KH", "hits": 2},
        ]

    def test_batting_fallback_marks_source_and_saves_payloads(self):
        rows = [{"player_id": 123, "source": "FALLBACK"}]

        with (
            patch("src.crawlers.player_batting_all_series_crawler.fallback_batting_from_db", return_value=rows),
            patch("src.crawlers.player_batting_all_series_crawler.FallbackMonitor.log_fallback") as monitor,
            patch("src.crawlers.player_batting_all_series_crawler.save_batting_stats_safe", return_value=1) as save,
        ):
            result = _handle_batting_fallback(2025, "regular", "test failure", save_to_db=True)

        assert result == [{"player_id": 123, "source": "FALLBACK_AUTO"}]
        monitor.assert_called_once()
        save.assert_called_once_with(result)

    def test_save_batting_if_needed_ignores_empty_payloads_and_saves_nonempty(self):
        with patch("src.crawlers.player_batting_all_series_crawler.save_batting_stats_safe", return_value=1) as save:
            _save_batting_if_needed([], save_to_db=True)
            _save_batting_if_needed([{"player_id": 123}], save_to_db=True)

        save.assert_called_once_with([{"player_id": 123}])

    def test_crawl_all_series_delegates_each_mapping_with_shared_options(self):
        policy = MagicMock()
        mapping = {
            "regular": {"name": "정규시즌"},
            "exhibition": {"name": "시범경기"},
        }
        playwright = MagicMock()
        browser = MagicMock()
        playwright.chromium.launch.return_value = browser
        manager = MagicMock()
        manager.__enter__.return_value = playwright
        manager.__exit__.return_value = False

        with (
            patch("src.crawlers.player_batting_all_series_crawler.sync_playwright", return_value=manager),
            patch("src.crawlers.player_batting_all_series_crawler.RequestPolicy", return_value=policy),
            patch("src.crawlers.player_batting_all_series_crawler.get_series_mapping", return_value=mapping),
            patch(
                "src.crawlers.player_batting_all_series_crawler.crawl_series_batting_stats",
                side_effect=[[{"player_id": 1}], [{"player_id": 2}]],
            ) as crawl_series,
        ):
            result = crawl_all_series(2025, limit=10, save_to_db=True, headless=True, by_team=True)

        assert result == {"regular": [{"player_id": 1}], "exhibition": [{"player_id": 2}]}
        assert crawl_series.call_count == 2
        policy.delay.assert_called()
