"""The ORM-level identity of ``kbo_seasons``.

The migration chain carries the same constraint for deployed databases; this
pins the model so ``create_all`` (tests, ephemeral databases, ``init_db``) cannot
recreate the duplicate rows the 2026-12-17 dedupe removed.
"""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from src.models.season import KboSeason


def test_two_rows_for_one_season_are_rejected() -> None:
    engine = create_engine("sqlite:///:memory:")
    KboSeason.__table__.create(engine)

    with Session(engine) as session:
        session.add(KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
        session.flush()

        session.add(KboSeason(season_id=198200, season_year=1982, league_type_code=0, league_type_name="정규시즌"))
        with pytest.raises(IntegrityError):
            session.flush()


def test_the_same_year_with_another_code_is_allowed() -> None:
    engine = create_engine("sqlite:///:memory:")
    KboSeason.__table__.create(engine)

    with Session(engine) as session:
        session.add_all(
            [
                KboSeason(season_id=19820, season_year=1982, league_type_code=0, league_type_name="정규시즌"),
                KboSeason(season_id=19821, season_year=1982, league_type_code=1, league_type_name="시범경기"),
            ],
        )
        session.flush()

        assert session.get(KboSeason, 19820).season_year == 1982
