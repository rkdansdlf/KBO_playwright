"""Small normalization helpers shared by the game repositories.

Values that reach a game column arrive from three sources -- boxscore, relay
and derived aggregates -- so they are compared and coerced in one place here.
The team-identity helpers deliberately stay in
:mod:`src.repositories.game_helpers`, where their callers and patch points are.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from src.constants import KST
from src.utils.game_status import GAME_STATUS_COMPLETED, GAME_STATUS_DRAW
from src.utils.type_helpers import safe_float_or_none, safe_int_or_none

logger = logging.getLogger(__name__)


MIN_TIME_COMPONENTS = 2


def _dict_sort_key(record: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((k, str(v)) for k, v in record.items()))


def _records_match_existing(existing_rows: list[Any], model: type[Any], mappings: list[dict[str, Any]]) -> bool:
    if len(existing_rows) != len(mappings):
        return False

    comparable_columns = [
        column.name for column in model.__table__.columns if column.name not in {"id", "created_at", "updated_at"}
    ]
    existing = [
        _normalize_record_for_compare({name: getattr(row, name) for name in comparable_columns})
        for row in existing_rows
    ]
    incoming = [
        _normalize_record_for_compare({name: mapping.get(name) for name in comparable_columns}) for mapping in mappings
    ]
    return sorted(existing, key=_dict_sort_key) == sorted(incoming, key=_dict_sort_key)


def _records_match_existing_objects(existing_rows: list[Any], model: type[Any], records: list[Any]) -> bool:
    if len(existing_rows) != len(records):
        return False

    comparable_columns = [
        column.name for column in model.__table__.columns if column.name not in {"id", "created_at", "updated_at"}
    ]
    existing = [
        _normalize_record_for_compare({name: getattr(row, name) for name in comparable_columns})
        for row in existing_rows
    ]
    incoming = [
        _normalize_record_for_compare({name: getattr(row, name) for name in comparable_columns}) for row in records
    ]
    return sorted(existing, key=_dict_sort_key) == sorted(incoming, key=_dict_sort_key)


def _normalize_record_for_compare(record: dict[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    for key, value in record.items():
        if isinstance(value, Decimal):
            normalized[key] = str(value.normalize())
        elif isinstance(value, (datetime, date)):
            normalized[key] = value.isoformat()
        else:
            normalized[key] = value
    return normalized


def _stat_int(stats: dict[str, Any], key: str) -> int:
    val = safe_int_or_none(stats.get(key))
    return val if val is not None else 0


def _stat_float(stats: dict[str, Any], key: str) -> float | None:
    return safe_float_or_none(stats.get(key))


def _normalize_player_id(value: object) -> int | None:
    if value in (None, "", "null"):
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def _outs_to_decimal(outs: object) -> Decimal | None:
    if outs in (None, "", 0):
        return Decimal(0) if outs == 0 else None
    try:
        whole, remainder = divmod(int(outs), 3)
        return Decimal(whole) + (Decimal(remainder) / Decimal(3))
    except TypeError, ValueError, ZeroDivisionError:
        return None


def _safe_time(value: object) -> time | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value.time()
    try:
        parts = str(value).split(":")
        if len(parts) >= MIN_TIME_COMPONENTS:
            return datetime.strptime(":".join(parts[:MIN_TIME_COMPONENTS]), "%H:%M").replace(tzinfo=KST).time()
    except ValueError:
        logger.info("Failed to parse start_time value")
        return None
    return None


def _resolve_winner(home: dict[str, Any], away: dict[str, Any]) -> tuple[str | None, int | None]:
    """Determine winning team code and score based on box score.

    Args:
        home: Home.
        away: Away.
        home: Home.
        away: Away.

    """
    home_score = home.get("score")

    away_score = away.get("score")
    if home_score is None or away_score is None:
        return None, None
    if home_score > away_score:
        return home.get("code"), home_score
    if away_score > home_score:
        return away.get("code"), away_score
    return None, home_score


def _resolve_terminal_status(home_score: object, away_score: object) -> str:
    if home_score is not None and away_score is not None and home_score == away_score:
        return GAME_STATUS_DRAW
    return GAME_STATUS_COMPLETED
