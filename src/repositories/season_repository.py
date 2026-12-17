"""The one place that decides which ``kbo_seasons`` row a season is.

``kbo_seasons`` has two identities: the surrogate ``season_id`` primary key and
the natural key ``(season_year, league_type_code)``. The natural key is the real
one -- a game's season is ``2026 regular``, not ``202600`` -- but every writer
looked the row up by whichever id convention it happened to know, and three
conventions were in use at once (``year * 100 + code``, ``year * 10`` and a
legacy sequential counter). Production ended up with 736 rows for 393 pairs;
``scripts.maintenance.dedupe_kbo_seasons`` merged them on 2026-12-17.

Merging once does not prevent a second time. ``get_or_create_season`` is the
single entry point that resolves by the natural key, so a writer cannot invent a
parallel row by asking a different question. ``uq_kbo_seasons_year_code``
(``migrations/postgresql/073``, ``migrations/sqlite/074``) is the backstop for
writers that bypass it.

Callers own the transaction. Nothing here commits.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from sqlalchemy import insert, select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.models.season import KboSeason
from src.utils.season_classification import (
    SEASON_TYPE_TO_LEAGUE_CODE,
    SEASON_TYPE_TO_LEAGUE_NAME,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

#: ``league_type_code`` -> display name, derived rather than copied.
_CODE_TO_NAME: dict[int, str] = {
    code: SEASON_TYPE_TO_LEAGUE_NAME[key] for key, code in SEASON_TYPE_TO_LEAGUE_CODE.items()
}


class SeasonIdentityConflictError(RuntimeError):
    """The conventional ``season_id`` is taken by a different season.

    This is the one case a create cannot resolve. Minting a different id would
    recreate exactly the parallel-row problem the dedupe removed, so the caller
    is told to look at the table instead.
    """


def canonical_season_id(season_year: int, league_type_code: int) -> int:
    """Return the id convention new rows use (``YYYYCC``).

    Args:
        season_year: Season year.
        league_type_code: League type code.

    Returns:
        The conventional surrogate id.

    """
    return season_year * 100 + league_type_code


def season_type_name(league_type_code: int) -> str:
    """Return the display name for a league type code.

    Args:
        league_type_code: League type code.

    Returns:
        The canonical Korean name, or ``Type <code>`` when the code is unknown.

    """
    return _CODE_TO_NAME.get(league_type_code, f"Type {league_type_code}")


def query_season_id(session: Session, season_year: int, league_type_code: int) -> int | None:
    """Return the ``season_id`` of the row holding ``(season_year, league_type_code)``.

    Args:
        session: Session.
        season_year: Season year.
        league_type_code: League type code.

    Returns:
        The row's id, or None when no row carries the pair.

    """
    return (
        session.execute(
            select(KboSeason.season_id)
            .where(
                KboSeason.season_year == season_year,
                KboSeason.league_type_code == league_type_code,
            )
            .order_by(KboSeason.season_id),
        )
        .scalars()
        .first()
    )


def get_or_create_season(
    session: Session,
    season_year: int,
    league_type_code: int,
    *,
    league_type_name: str | None = None,
) -> int:
    """Return the id of the season, creating it only when the pair is absent.

    The lookup is by natural key, so an existing row is returned whatever id it
    carries (legacy counter, ``year * 10``, or ``year * 100 + code``). A create
    is race-safe where the dialect supports a conflict clause: the insert says
    "do nothing on conflict" and the row is read back, so two writers racing on
    the same pair converge on one row instead of one of them failing.

    Args:
        session: Session (the caller owns the transaction).
        season_year: Season year.
        league_type_code: League type code.
        league_type_name: Name for a newly created row; derived when omitted.

    Returns:
        The existing or newly created ``season_id``.

    Raises:
        SeasonIdentityConflictError: When the conventional id belongs to a row
            with a different ``(season_year, league_type_code)``.

    """
    existing = query_season_id(session, season_year, league_type_code)
    if existing is not None:
        return existing

    season_id = canonical_season_id(season_year, league_type_code)
    name = league_type_name or season_type_name(league_type_code)
    logger.warning(
        "Auto-creating kbo_seasons row: year=%s, code=%s (%s), season_id=%s",
        season_year,
        league_type_code,
        name,
        season_id,
    )
    values = {
        "season_id": season_id,
        "season_year": season_year,
        "league_type_code": league_type_code,
        "league_type_name": name,
    }
    dialect = session.get_bind().dialect.name
    table = KboSeason.__table__
    if dialect == "postgresql":
        # No conflict target: this works whether or not the unique constraint is
        # deployed yet, and it also absorbs a primary-key clash, which the read
        # below then reports instead of hiding.
        session.execute(postgres_insert(table).values(**values).on_conflict_do_nothing())
    elif dialect == "sqlite":
        session.execute(sqlite_insert(table).values(**values).on_conflict_do_nothing())
    elif dialect in {"mysql", "mariadb"}:
        session.execute(insert(table).values(**values).prefix_with("IGNORE"))
    else:
        # Legacy dialects (Oracle) have no conflict clause here. A concurrent
        # duplicate aborts the caller's transaction loudly, which is the safe
        # direction for a store that is no longer the operational one.
        session.add(KboSeason(**values))
    session.flush()

    created = query_season_id(session, season_year, league_type_code)
    if created is not None:
        return created

    holder = session.get(KboSeason, season_id)
    msg = (
        f"kbo_seasons.season_id={season_id} is taken by "
        f"year={holder.season_year if holder else '?'} code={holder.league_type_code if holder else '?'}; "
        f"cannot create ({season_year}, {league_type_code}) without minting a parallel id"
    )
    raise SeasonIdentityConflictError(msg)
