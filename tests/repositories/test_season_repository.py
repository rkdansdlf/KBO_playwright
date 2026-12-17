"""``get_or_create_season``: one kbo_seasons row per (season_year, league_type_code)."""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from src.models.season import KboSeason
from src.repositories import season_repository
from src.repositories.season_repository import (
    SeasonIdentityConflictError,
    canonical_season_id,
    get_or_create_season,
    query_season_id,
    season_type_name,
)


@pytest.fixture
def session() -> Session:
    engine = create_engine("sqlite:///:memory:")
    KboSeason.__table__.create(engine)
    return sessionmaker(bind=engine)()


def _count(session: Session) -> int:
    return session.scalar(select(func.count()).select_from(KboSeason)) or 0


def test_a_missing_season_is_created_with_the_conventional_id(session: Session) -> None:
    assert get_or_create_season(session, 2026, 0) == 202600

    row = session.get(KboSeason, 202600)
    assert row is not None
    assert (row.season_year, row.league_type_code) == (2026, 0)
    assert row.league_type_name == "정규시즌"


def test_an_existing_row_is_kept_whatever_its_id(session: Session) -> None:
    """1982 was minted as ``19820``; resolving by id convention would split it."""
    session.add(KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
    session.flush()

    assert get_or_create_season(session, 1982, 0) == 19820
    assert _count(session) == 1
    assert session.get(KboSeason, 198200) is None


def test_the_name_is_derived_or_given(session: Session) -> None:
    assert season_type_name(5) == "한국시리즈"
    assert season_type_name(99) == "Type 99"

    get_or_create_season(session, 2026, 5, league_type_name="KS")
    assert session.get(KboSeason, 202605).league_type_name == "KS"


def test_a_racing_writer_converges_on_the_existing_row(
    session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The window between the lookup and the insert is real; the insert must not double the row.

    The first lookup is forced to miss, which is exactly what a second writer sees
    when the row is committed between its SELECT and its INSERT.
    """
    session.add(KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
    session.flush()

    real_query = season_repository.query_season_id
    calls = {"n": 0}

    def flaky(session_: Session, year: int, code: int) -> int | None:
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return real_query(session_, year, code)

    monkeypatch.setattr(season_repository, "query_season_id", flaky)

    assert get_or_create_season(session, 1982, 0) == 19820
    assert calls["n"] >= 2
    assert _count(session) == 1


def test_a_conventional_id_taken_by_another_season_is_reported(session: Session) -> None:
    session.add(KboSeason(season_id=198200, season_year=2020, league_type_code=5, league_type_name="한국시리즈"))
    session.flush()

    with pytest.raises(SeasonIdentityConflictError, match="198200"):
        get_or_create_season(session, 1982, 0)


def test_the_caller_owns_the_transaction(session: Session) -> None:
    get_or_create_season(session, 2026, 1)
    session.rollback()

    assert query_season_id(session, 2026, 1) is None


def test_canonical_season_id_is_year_times_100_plus_code() -> None:
    assert canonical_season_id(2026, 5) == 202605
