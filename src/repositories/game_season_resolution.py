"""Season-id resolution for game rows.

Games arrive naming a season by id, by code, by name or only by date, and the
season table has historically been written under three id conventions. These
helpers answer "which season row is this game?" without touching the game
payload itself; :mod:`src.repositories.game_helpers` owns the rest.
"""

from __future__ import annotations

import contextlib
import logging
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from src.constants import DATE_STR_LEN
from src.repositories.season_repository import get_or_create_season
from src.utils.season_classification import (
    ALLSTAR,
    SEASON_TYPE_TO_LEAGUE_CODE,
    SEASON_TYPE_TO_LEAGUE_NAME,
    normalize_season_type,
    ongoing_postseason_stage,
    season_payload_type,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


def _coerce_int(value: object) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def _resolve_league_type_code(season_type: object) -> int:
    as_int = _coerce_int(season_type)
    if as_int is not None:
        return as_int
    key = normalize_season_type(season_type)
    return SEASON_TYPE_TO_LEAGUE_CODE.get(key or "regular", 0)


def _resolve_game_date_obj(raw_date: object) -> date | None:
    if isinstance(raw_date, date):
        return raw_date
    if isinstance(raw_date, datetime):
        return raw_date.date()
    if isinstance(raw_date, str):
        val_clean = raw_date.replace("-", "").replace("/", "").strip()
        if len(val_clean) == DATE_STR_LEN and val_clean.isdigit():
            with contextlib.suppress(ValueError):
                return date(int(val_clean[:4]), int(val_clean[4:6]), int(val_clean[6:]))
    return None


def _query_db_season_by_date_range(session: Session, season_year: int, game_date: date) -> int | None:
    try:
        return _coerce_int(
            session.execute(
                text(
                    """
                    SELECT MIN(season_id)

                    FROM kbo_seasons
                    WHERE season_year = :season_year
                      AND start_date IS NOT NULL
                      AND end_date IS NOT NULL
                      AND :game_date BETWEEN start_date AND end_date
                    """,
                ),
                {"season_year": season_year, "game_date": game_date},
            ).scalar(),
        )
    except SQLAlchemyError:
        logger.warning("Failed to query season_id from database")
        return None


def _query_db_season_by_code(session: Session, season_year: int, league_type_code: int) -> int | None:
    try:
        return _coerce_int(
            session.execute(
                text(
                    """
                    SELECT MIN(season_id)

                    FROM kbo_seasons
                    WHERE season_year = :season_year
                      AND league_type_code = :league_type_code
                    """,
                ),
                {"season_year": season_year, "league_type_code": league_type_code},
            ).scalar(),
        )
    except SQLAlchemyError:
        logger.warning("Failed to query season_id from kbo_seasons")
        return None


def _query_db_postseason_by_date_range(session: Session, season_year: int, game_date: date) -> int | None:
    """Return the postseason ``kbo_seasons`` row whose configured span holds a date."""
    try:
        return _coerce_int(
            session.execute(
                text(
                    """
                    SELECT MIN(season_id)

                    FROM kbo_seasons
                    WHERE season_year = :season_year
                      AND league_type_code BETWEEN 2 AND 5
                      AND start_date IS NOT NULL
                      AND end_date IS NOT NULL
                      AND :game_date BETWEEN start_date AND end_date
                    """,
                ),
                {"season_year": season_year, "game_date": game_date},
            ).scalar(),
        )
    except SQLAlchemyError:
        logger.warning("Failed to query postseason season_id from database")
        return None


def _query_db_season_by_name(session: Session, season_year: int, league_type_name: str) -> int | None:
    try:
        return _coerce_int(
            session.execute(
                text(
                    """
                    SELECT MIN(season_id)

                    FROM kbo_seasons
                    WHERE season_year = :season_year
                      AND league_type_name = :league_type_name
                    """,
                ),
                {"season_year": season_year, "league_type_name": league_type_name},
            ).scalar(),
        )
    except SQLAlchemyError:
        logger.warning("Failed to query season_id by league_type_name")
        return None


def _resolve_unknown_postseason_stage(
    session: Session,
    game_data: dict[str, Any],
    game_date_obj: date | None,
    existing_season_id: int | None,
) -> int | None:
    """Resolve a "postseason" game whose stage neither source nor calendar names.

    Trust a configured postseason span in ``kbo_seasons``, then whatever the row
    already had. A game with no ``season_id`` yet (a new row) takes the stage
    still in progress on its date (:func:`ongoing_postseason_stage`: a series
    only slips later, so a game between two windows belongs to the series that
    already began). When even that is unknown, None is returned and the caller
    must not create the row with ``season_id`` NULL.
    """
    if game_date_obj is not None:
        mapped = _query_db_postseason_by_date_range(session, game_date_obj.year, game_date_obj)
        if mapped is not None:
            return mapped
    if existing_season_id is not None:
        logger.warning(
            "Postseason stage unknown for %s on %s; keeping season_id=%s",
            game_data.get("game_id"),
            game_date_obj,
            existing_season_id,
        )
        return existing_season_id
    stage = ongoing_postseason_stage(game_date_obj) if game_date_obj is not None else None
    if stage is not None and game_date_obj is not None:
        logger.warning(
            "Postseason stage unknown for %s on %s; using the stage in progress (%s)",
            game_data.get("game_id"),
            game_date_obj,
            stage,
        )
        return _season_id_for_type(session, game_date_obj.year, SEASON_TYPE_TO_LEAGUE_CODE[stage], None)
    logger.warning(
        "Postseason stage unknown for %s on %s and no season_id stored; not resolvable",
        game_data.get("game_id"),
        game_date_obj,
    )
    return None


def _resolve_schedule_season_id(
    session: Session,
    game_data: dict[str, Any],
    existing_season_id: int | None,
) -> int | None:
    """Resolve the ``kbo_seasons`` row a game belongs to.

    The season *type* is decided first (source signal, then the season
    calendar, see :mod:`src.utils.season_classification`), and only then mapped
    to a row by ``(season_year, league_type_code)``. The ``kbo_seasons`` date
    spans are not used to pick the type: overlapping or stale spans there are
    what labelled exhibition games as regular and regular games as KS.
    """
    explicit = _coerce_int(game_data.get("season_id"))
    if explicit is not None:
        return explicit

    season_year = _coerce_int(game_data.get("season_year"))
    game_date_obj = _resolve_game_date_obj(game_data.get("game_date"))
    if game_date_obj is not None:
        season_year = game_date_obj.year
    if season_year is None:
        return existing_season_id

    season_type = season_payload_type({**game_data, "game_date": game_date_obj})
    if season_type == ALLSTAR:
        mapped = _query_db_season_by_name(session, season_year, SEASON_TYPE_TO_LEAGUE_NAME[ALLSTAR])
        if mapped is not None:
            return mapped
        season_type = "regular"
    if season_type is None:
        return _resolve_unknown_postseason_stage(session, game_data, game_date_obj, existing_season_id)

    return _season_id_for_type(session, season_year, SEASON_TYPE_TO_LEAGUE_CODE[season_type], existing_season_id)


def _season_id_for_type(
    session: Session,
    season_year: int,
    league_type_code: int,
    existing_season_id: int | None,
) -> int:
    """Map a decided (year, type) to its kbo_seasons row, creating it when absent."""
    mapped = _query_db_season_by_code(session, season_year, league_type_code)
    if mapped is not None:
        return mapped
    if existing_season_id is not None and _query_db_league_code_of(session, existing_season_id) is None:
        # The current id is not a kbo_seasons row we know (an official id the
        # table does not carry): nothing proves it wrong, so keep it rather than
        # minting a parallel row.
        return existing_season_id
    return _ensure_season_exists(session, season_year, league_type_code)


def _query_db_league_code_of(session: Session, season_id: int) -> int | None:
    try:
        return _coerce_int(
            session.execute(
                text("SELECT league_type_code FROM kbo_seasons WHERE season_id = :season_id"),
                {"season_id": season_id},
            ).scalar(),
        )
    except SQLAlchemyError:
        logger.warning("Failed to query league_type_code for season_id")
        return None


def _resolve_season_id_fallback(
    session: Session,
    game_data: dict[str, Any],
    existing_season_id: int | None,
    season_year: int | None,
    *,
    create_missing: bool = True,
) -> int | None:
    if season_year is None:
        return existing_season_id
    league_type_code = _resolve_league_type_code(game_data.get("season_type"))
    mapped = _query_db_season_by_code(session, season_year, league_type_code)
    if mapped is not None:
        return mapped
    if existing_season_id is not None:
        return existing_season_id
    if create_missing:
        return _ensure_season_exists(session, season_year, league_type_code)
    # Do not invent ``year * 100 + code``: after the 2026-12-17 dedupe the row for
    # a season keeps whatever id it has (2025 regular is 259), so the
    # conventional id is usually not a row at all and would orphan the game.
    logger.warning(
        "No kbo_seasons match for year=%s type=%s; not creating it (create_missing=False)",
        season_year,
        league_type_code,
    )
    return None


def _ensure_season_exists(
    session: Session,
    season_year: int,
    league_type_code: int,
) -> int:
    """Auto-create a kbo_seasons row if missing; return its season_id.

    The row is resolved by ``(season_year, league_type_code)``, never by the id
    convention: an existing row keeps whatever ``season_id`` it already carries.

    Args:
        session: Session.
        season_year: Season Year.
        league_type_code: League Type Code.

    Returns:
        The existing or newly created season id.

    """
    return get_or_create_season(session, season_year, league_type_code)


def _resolve_game_season_id(
    session: Session,
    game_data: dict[str, Any],
    game_date: date,
    existing_season_id: int | None,
) -> int | None:
    """Resolve season_id for non-schedule write paths that only know game_date.

    Args:
        session: Session.
        game_data: Game Data.
        game_date: Game Date.
        existing_season_id: Existing Season ID.
        session: Session.
        game_data: Game Data.
        game_date: Game Date.
        existing_season_id: Existing Season ID.

    """
    if existing_season_id is not None:
        return existing_season_id
    season_data = {
        "game_id": game_data.get("game_id"),
        "season_id": game_data.get("season_id"),
        "season_year": game_data.get("season_year") or game_date.year,
        "game_date": game_date,
        # No season_type means "not stated", so the calendar decides.
        "season_type": game_data.get("season_type"),
        "season_type_confirmed": game_data.get("season_type_confirmed"),
    }
    return _resolve_schedule_season_id(session, season_data, existing_season_id)
