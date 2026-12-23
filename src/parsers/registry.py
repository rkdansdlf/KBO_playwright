"""Registry mapping source keys to parser functions."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from bs4 import BeautifulSoup

from .team_event_parser import parse_team_events
from .ticket_parser import parse_ticket_page

if TYPE_CHECKING:
    from datetime import date

    from bs4.element import Tag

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


#: Register.aspx roster rows carry the player link in cells[1] (>= No/Name/...)
_REGISTER_MIN_CELLS = 4


def _register_team_id(soup: BeautifulSoup) -> str:
    """Return the roster page's selected team (hidden field, else active tab)."""
    team_el = soup.select_one("input[id$='hfSearchTeam']")
    team_id = str(team_el.get("value") or "").strip() if team_el is not None else ""
    if team_id:
        return team_id
    active = soup.select_one("li[data-id].on")
    return str(active.get("data-id") or "").strip() if active is not None else ""


def _register_target_date(soup: BeautifulSoup, metadata: dict[str, Any] | None) -> date | None:
    """Return the roster page's search date, falling back to the capture time."""
    from datetime import datetime

    from src.constants import KST

    date_el = soup.select_one("input[id$='hfSearchDate']")
    date_raw = str(date_el.get("value") or "").strip() if date_el is not None else ""
    if date_raw:
        try:
            return datetime.strptime(date_raw, "%Y%m%d").replace(tzinfo=KST).date()
        except ValueError:
            pass
    fetched_at = (metadata or {}).get("fetched_at")
    if not fetched_at:
        return None
    try:
        return datetime.fromisoformat(str(fetched_at)).date()
    except ValueError:
        return None


def _register_record(tr: Tag, team_id: str, target_date: date) -> dict[str, Any] | None:
    """Build one desktop-roster record from a table row, mirroring the crawler."""
    cells = tr.find_all("td")
    if len(cells) < _REGISTER_MIN_CELLS:
        return None
    link = cells[1].find("a")
    name = cells[1].get_text(strip=True)
    if link is None or not name:
        return None
    match = re.search(r"playerId=(\d+)", str(link.get("href") or ""))
    if not match:
        return None
    return {
        "transaction_date": target_date,
        "team_id": team_id,
        "player_id": int(match.group(1)),
        "player_name": name,
        "action": "registered",
        "roster_level": "first_team",
        "source_type": "kbo_today_page",
        "confidence": "high",
        "dedupe_key": f"{target_date}_{team_id}_{name}_registered",
    }


def _parse_player_register(html: str, _source_key: str, metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay the desktop Register.aspx roster read for a snapshot.

    The saved page is the initial (server-rendered) team state, with the team
    and search date in the ``hfSearchTeam`` / ``hfSearchDate`` hidden fields.
    Rows mirror ``RosterTransactionCrawler._extract_desktop_roster``: every
    ``.tNData`` table in the record panel, cells[1] link carrying the player
    id. Without a team the rows cannot be attributed, so nothing is emitted
    rather than guessing.
    """
    soup = BeautifulSoup(html, "html.parser")
    team_id = _register_team_id(soup)
    if not team_id:
        return []
    target_date = _register_target_date(soup, metadata)
    if target_date is None:
        return []

    panel = soup.select_one("[id$='udpRecord']")
    tables = panel.select("table.tNData") if panel is not None else soup.select("table.tNData")
    records: list[dict[str, Any]] = []
    for table in tables:
        for tr in table.select("tbody tr"):
            record = _register_record(tr, team_id, target_date)
            if record is not None:
                records.append(record)
    return records


#: TeamHistory.aspx columns are team slots tracked across year rows.
_TEAM_HISTORY_SLOT_COUNT = 12


def _parse_team_history(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay TeamHistoryCrawler's standings-history read for a snapshot.

    Mirrors the crawler: year from the row ``th``, per-slot rank from
    ``span.nums``, team identity from the cell ``img`` alt/src or the name
    span, with slot name/logo carried forward into years whose cell only
    carries a rank.
    """
    soup = BeautifulSoup(html, "html.parser")
    slots: list[dict[str, str | None]] = [{"name": None, "logo": None} for _ in range(_TEAM_HISTORY_SLOT_COUNT)]
    records: list[dict[str, Any]] = []
    for tr in soup.select("table.tData.tbd02 tbody tr"):
        year = _history_year(tr)
        if year is None:
            continue
        for slot_index, cell in enumerate(tr.find_all("td")):
            if slot_index >= _TEAM_HISTORY_SLOT_COUNT:
                break
            record = _history_record(cell, slot_index, year, slots)
            if record is not None:
                records.append(record)
    return records


def _history_year(tr: Tag) -> int | None:
    """Return a history row's year from its ``th``, or None when unreadable."""
    year_th = tr.find("th")
    if year_th is None:
        return None
    try:
        return int(year_th.get_text(strip=True))
    except ValueError:
        return None


def _history_record(
    cell: Tag,
    slot_index: int,
    year: int,
    slots: list[dict[str, str | None]],
) -> dict[str, Any] | None:
    """Return one slot's history entry, carrying its identity forward."""
    nums = cell.select_one("span.nums")
    rank: int | None = None
    if nums is not None:
        try:
            rank = int(nums.get_text(strip=True))
        except ValueError:
            rank = None
    _history_identity(cell, slots[slot_index])
    if rank is None or not slots[slot_index]["name"]:
        return None
    return {
        "season": year,
        "team_name": slots[slot_index]["name"],
        "logo_url": slots[slot_index]["logo"],
        "ranking": rank,
        "slot_index": slot_index,
    }


def _history_identity(cell: Tag, slot: dict[str, str | None]) -> None:
    """Refresh one slot's team name/logo from a history cell."""
    img = cell.find("img")
    if img is not None:
        if img.get("alt"):
            slot["name"] = str(img.get("alt"))
        if img.get("src"):
            slot["logo"] = str(img.get("src"))
        return
    name_span = cell.select_one("span:not(.nums)")
    if name_span is not None and name_span.get_text(strip=True):
        slot["name"] = name_span.get_text(strip=True)


#: TeamInfo.aspx modal labels -> crawler record keys.
_TEAM_INFO_LABELS: dict[str, str] = {
    "구단사무실": "address",
    "대표전화": "phone",
    "홈페이지": "homepage",
    "창단년도": "found_year",
    "연고지역": "city",
    "구단주": "owner",
    "대표이사": "ceo",
}


def _parse_team_info(html: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay TeamInfoCrawler's team-profile read for a snapshot.

    The live crawl clicks each row's ``showTg`` link to reveal the profile
    modal; offline, the same modal divs are already in the saved DOM, so the
    fields are read straight from each ``layerPop`` panel.
    """
    soup = BeautifulSoup(html, "html.parser")
    records: list[dict[str, Any]] = []
    for pop in soup.select("div[id^='layerPop']"):
        heading = pop.select_one("h1, h2, h3, h4")
        name = heading.get_text(strip=True) if heading is not None else ""
        name = name.removesuffix(" 구단정보").strip()
        if not name:
            continue
        record: dict[str, Any] = {
            "name": name,
            "found_year": None,
            "city": None,
            "owner": None,
            "ceo": None,
            "address": None,
            "phone": None,
            "homepage": None,
        }
        for th in pop.select("th"):
            key = _TEAM_INFO_LABELS.get(th.get_text(strip=True))
            td = th.find_next_sibling("td")
            if key is not None and td is not None:
                record[key] = td.get_text(strip=True)
        records.append(record)
    return records


def _parse_naver_news(text: str, _source_key: str, _metadata: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Replay the realtime-issue Naver news read (API JSON or HTML fallback)."""
    import json

    from src.crawlers.realtime_issue_crawler import RealtimeIssueCrawler

    stripped = text.lstrip()
    if stripped.startswith("{"):
        try:
            return RealtimeIssueCrawler._parse_naver_news_api_response(json.loads(stripped))  # noqa: SLF001
        except ValueError, TypeError:
            return []
    soup = BeautifulSoup(text, "html.parser")
    return RealtimeIssueCrawler._parse_naver_news_html(soup)  # noqa: SLF001


def _parse_mlbpark_bullpen(
    html: str, _source_key: str, _metadata: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Replay the realtime-issue MLBPark Bullpen read for a snapshot."""
    from src.crawlers.realtime_issue_crawler import RealtimeIssueCrawler

    soup = BeautifulSoup(html, "html.parser")
    return RealtimeIssueCrawler._parse_mlbpark_posts(soup)  # noqa: SLF001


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
    "kbo_player_register": _parse_player_register,
    "kbo_team_history": _parse_team_history,
    "kbo_team_info": _parse_team_info,
    "kbo_official_events": parse_team_events,
    "naver_sports_news": _parse_naver_news,
    "mlbpark_bullpen": _parse_mlbpark_bullpen,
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
