"""Registry mapping source keys to parser functions."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from bs4 import BeautifulSoup

from .team_event_parser import parse_team_events
from .ticket_parser import parse_ticket_page

ParserFunc = Callable[[str, str, dict[str, Any] | None], list[dict[str, Any]]]

_MIN_SECTION_NAME_LENGTH = 2


def _parse_ticket_map(_html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    return []


def _parse_lotte_giants_food(
    html: str, _source_key: str, _metadata: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Parse Lotte Giants food page (giantsclub.com/food)."""
    menu_pattern = re.compile(r"([가-힣a-zA-Z0-9\s]{2,30})\s*:?\s*(\d{1,3}(?:,\d{3})*)\s*(?:원)")
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text(separator=" ", strip=True)
    vendors = []

    menu_matches = menu_pattern.findall(text)
    menus = []
    for name, price_str in menu_matches:
        menus.append(
            {
                "menu_name": name.strip(),
                "price": int(price_str.replace(",", "")),
                "category": "etc",
            },
        )

    if menus:
        vendors.append(
            {
                "vendor": {
                    "stadium_id": "SAJIK",
                    "vendor_name": "SAJIK 구장 매점",
                    "order_method": "onsite",
                    "confidence": "low",
                },
                "menus": menus,
            },
        )

    return vendors


def _parse_parking_page(html: str, stadium_id: str) -> list[dict[str, Any]]:
    """Extract parking fee rules from a stadium parking page."""
    from src.crawlers.parking_crawler import PARKING_FEE_PATTERN

    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text(separator=" ", strip=True)

    fees = []
    for match in PARKING_FEE_PATTERN.finditer(text):
        label, amount = match.group(1), match.group(2).replace(",", "")
        fees.append({"label": label, "amount": int(amount)})

    return [
        {
            "stadium_id": stadium_id,
            "lot_name": f"{stadium_id} 주차장",
            "fee_rules": fees,
        },
    ]


def _parse_jamsil_parking(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Parse Jamsil stadium parking page (stadium.seoul.go.kr)."""
    return _parse_parking_page(html, "JAMSIL")


def _parse_daegu_parking(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Parse Daegu parking page (samsunglions.com)."""
    return _parse_parking_page(html, "DAEGU")


def _parse_ssg_parking(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Parse SSG parking page (ssglanders.com)."""
    return _parse_parking_page(html, "MUNHAK")


def _parse_seat_page(html: str, source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay SeatCrawler section extraction for a snapshot page."""
    from src.crawlers.seat_crawler import MIN_SEAT_SECTION_NAME_LENGTH, SECTION_PATTERNS

    stadium_id = _SEAT_STADIUM_BY_SOURCE_KEY.get(source_key, "JAMSIL")
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text(separator=" ", strip=True)

    sections = []
    seen = set()
    for pattern in SECTION_PATTERNS:
        for match in pattern.finditer(text):
            name = match.group(0).strip()
            if name in seen or len(name) < MIN_SEAT_SECTION_NAME_LENGTH:
                continue
            seen.add(name)
            sections.append(
                {
                    "stadium_id": stadium_id,
                    "section_name": name,
                    "section_code": None,
                    "seat_grade": name,
                    "source_id": None,
                },
            )
    return sections


_SEAT_STADIUM_BY_SOURCE_KEY = {
    "lg_twins_seat": "JAMSIL",
    "seoul_stadium_seat": "JAMSIL",
}


def _parse_nc_food(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Parse NC Dinos stadium food page (ncdinos.com stadium.do)."""
    from src.crawlers.food_crawler import MENU_PATTERN

    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text(separator=" ", strip=True)

    menus = [
        {"menu_name": name.strip(), "price": int(price_str.replace(",", "")), "category": "etc"}
        for name, price_str in MENU_PATTERN.findall(text)
    ]
    if not menus:
        return []
    return [
        {
            "vendor": {
                "stadium_id": "CHANGWON",
                "vendor_name": "CHANGWON 구장 매점",
                "order_method": "onsite",
                "confidence": "low",
            },
            "menus": menus,
        },
    ]


def _parse_today_roster(html: str, _source_key: str, metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay the roster crawler's mobile-page parse for a snapshot."""
    from datetime import datetime

    from src.constants import KST
    from src.crawlers.roster_transaction_crawler import RosterTransactionCrawler

    fetched_at = (metadata or {}).get("fetched_at")
    try:
        target_date = datetime.fromisoformat(str(fetched_at)).date() if fetched_at else datetime.now(KST).date()
    except ValueError:
        target_date = datetime.now(KST).date()
    return RosterTransactionCrawler()._parse_mobile_html(html, target_date)  # noqa: SLF001


def _award_type_from_url(source_url: str) -> str:
    """Map a wikipedia snapshot URL to the award-type label the crawler used."""
    if "골든글러브" in source_url:
        return "골든글러브"
    if "수비상" in source_url:
        return "수비상"
    if "신인상" in source_url:
        return "신인상"
    return "MVP"


def _parse_awards_wikipedia(
    html: str, _source_key: str, metadata: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Replay AwardCrawler's wikipedia table parse for a snapshot."""
    from dataclasses import asdict

    from src.crawlers.award_crawler import AwardCrawler

    source_url = str((metadata or {}).get("source_url") or "")
    soup = BeautifulSoup(html, "html.parser")
    records = AwardCrawler()._parse_wiki_soup(soup, _award_type_from_url(source_url))  # noqa: SLF001
    return [asdict(record) for record in records]


#: Trade.aspx movement rows are Date / Section / Team / Player / Remarks.
_MOVEMENT_MIN_CELLS = 5


def _parse_player_movement(
    html: str, _source_key: str, _metadata: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Replay PlayerMovementCrawler's Trade.aspx table read for a snapshot.

    Mirrors the crawler's in-page extraction exactly: the ``.tbl-type02``
    table's body rows, columns Date / Section / Team / Player / Remarks,
    rows with fewer than five cells or no date skipped. Records keep the
    crawler's shape because ``PlayerRepository.save_player_movements``
    consumes it.
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.select_one(".tbl-type02")
    if table is None:
        return []
    records: list[dict[str, Any]] = []
    for tr in table.select("tbody tr"):
        cells = [td.get_text(strip=True) for td in tr.find_all("td")]
        if len(cells) < _MOVEMENT_MIN_CELLS:
            continue
        date_raw, section, team_code, player_name, remarks = cells[:_MOVEMENT_MIN_CELLS]
        if not date_raw or not section:
            continue
        records.append(
            {
                "date": date_raw,
                "section": section,
                "team_code": team_code,
                "player_name": player_name,
                "remarks": remarks,
            }
        )
    return records


def _parse_awards_yagoonara(
    html: str, _source_key: str, _metadata: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Replay AwardCrawler's yagoonara table parse for a snapshot."""
    from dataclasses import asdict

    from src.crawlers.award_crawler import AwardCrawler

    soup = BeautifulSoup(html, "html.parser")
    records = AwardCrawler()._parse_yagoonara(soup)  # noqa: SLF001
    return [asdict(record) for record in records]


PARSER_REGISTRY: dict[str, ParserFunc] = {
    "lg_twins_events": parse_team_events,
    "hanwha_eagles_events": parse_team_events,
    "doosan_bears_events": parse_team_events,
    "ssg_landers_events": parse_team_events,
    "nc_dinos_events": parse_team_events,
    "kia_tigers_events": parse_team_events,
    "lotte_giants_events": parse_team_events,
    "samsung_lions_events": parse_team_events,
    "kt_wiz_events": parse_team_events,
    "kiwoom_heroes_events": parse_team_events,
    "kbo_ticket_map": _parse_ticket_map,
    "lg_twins_ticket": parse_ticket_page,
    "hanwha_eagles_ticket": parse_ticket_page,
    "samsung_lions_ticket": parse_ticket_page,
    "kt_wiz_ticket": parse_ticket_page,
    "doosan_bears_ticket": parse_ticket_page,
    "lotte_giants_ticket": parse_ticket_page,
    "kia_tigers_ticket": parse_ticket_page,
    "nc_dinos_ticket": parse_ticket_page,
    "ssg_landers_ticket": parse_ticket_page,
    "kiwoom_heroes_ticket": parse_ticket_page,
    "lotte_giants_fnb": _parse_lotte_giants_food,
    "jamsil_parking_official": _parse_jamsil_parking,
    "daegu_parking": _parse_daegu_parking,
    "ssg_landers_parking": _parse_ssg_parking,
    "lg_twins_seat": _parse_seat_page,
    "seoul_stadium_seat": _parse_seat_page,
    "nc_dinos_food_seat": _parse_nc_food,
    "kbo_today_roster": _parse_today_roster,
    "kbo_player_movement": _parse_player_movement,
    "kbo_awards_wikipedia": _parse_awards_wikipedia,
    "kbo_awards_yagoonara": _parse_awards_yagoonara,
}


def get_parser(source_key: str) -> ParserFunc | None:
    """Get parser.

    Args:
        source_key: Source Key.
        source_key: Source Key.
        source_key: Source Key.

    Returns:
        The result of the operation.

    """
    return PARSER_REGISTRY.get(source_key)
