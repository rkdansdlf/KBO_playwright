from __future__ import annotations

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from scripts.maintenance.seed_data import _seed_default_seasons, _season_insert_sql
from src.models.season import KboSeason


def test_default_seasons_are_idempotent_on_sqlite() -> None:
    engine = create_engine("sqlite:///:memory:")
    KboSeason.__table__.create(engine)

    with Session(engine) as session:
        _seed_default_seasons(session)
        _seed_default_seasons(session)

        count = session.scalar(select(func.count()).select_from(KboSeason))

    assert count == 49 * 6


def test_a_legacy_id_does_not_produce_a_second_row() -> None:
    """The natural key, not ``season_id``, decides what already exists."""
    engine = create_engine("sqlite:///:memory:")
    KboSeason.__table__.create(engine)

    with Session(engine) as session:
        session.add(KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
        session.commit()

        _seed_default_seasons(session)

        assert session.scalar(select(func.count()).select_from(KboSeason)) == 49 * 6
        assert session.get(KboSeason, 19820) is not None
        assert session.get(KboSeason, 198200) is None


def test_the_postgres_insert_ignores_any_conflict() -> None:
    sql = _season_insert_sql("postgresql")

    assert sql is not None
    assert "ON CONFLICT DO NOTHING" in sql
    # Targeting season_id alone would abort on a natural-key duplicate.
    assert "ON CONFLICT (season_id)" not in sql
