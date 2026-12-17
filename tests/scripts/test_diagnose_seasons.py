"""``fix_null_seasons`` reports what it actually created.

The script runs ``INSERT ... ON CONFLICT DO NOTHING``: when the row appears
between the diagnosis and the insert, nothing is written, so counting the attempt
as a creation would report work that did not happen.
"""

from __future__ import annotations

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from scripts.maintenance.diagnose_seasons import fix_null_seasons
from src.models.season import KboSeason

ALL_CORE_ROWS = 49 * 6


def _factory() -> sessionmaker:
    # ``sqlite://`` plus StaticPool: every session shares the one in-memory connection.
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    KboSeason.__table__.create(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


def _count(factory: sessionmaker) -> int:
    with factory() as session:
        return session.scalar(select(func.count()).select_from(KboSeason)) or 0


def test_it_creates_the_missing_rows() -> None:
    factory = _factory()

    assert fix_null_seasons(dry_run=False, session_factory=factory) == ALL_CORE_ROWS
    assert _count(factory) == ALL_CORE_ROWS

    # Everything exists now, so a second run has nothing to do.
    assert fix_null_seasons(dry_run=False, session_factory=factory) == 0


def test_a_legacy_id_is_kept_instead_of_a_second_row() -> None:
    factory = _factory()
    with factory() as session:
        session.add(KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
        session.commit()

    assert fix_null_seasons(dry_run=False, session_factory=factory) == ALL_CORE_ROWS - 1

    with factory() as session:
        assert session.get(KboSeason, 19820) is not None
        assert session.get(KboSeason, 198200) is None
    assert _count(factory) == ALL_CORE_ROWS


def test_dry_run_writes_nothing() -> None:
    factory = _factory()

    assert fix_null_seasons(dry_run=True, session_factory=factory) == ALL_CORE_ROWS
    assert _count(factory) == 0
