"""``fix_null_seasons`` reports what it actually created.

The script runs ``INSERT ... ON CONFLICT DO NOTHING``: when the row appears
between the diagnosis and the insert, nothing is written, so counting the attempt
as a creation would report work that did not happen.
"""

from __future__ import annotations

from datetime import date

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from scripts.maintenance.diagnose_seasons import fix_null_seasons, fix_orphan_games
from src.models.game import Game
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


def _factory_with_game() -> sessionmaker:
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    KboSeason.__table__.create(engine)
    Game.__table__.create(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


def test_an_orphan_game_is_repointed_to_the_existing_season_row() -> None:
    """1995 regular is ``19950``; ``year * 100`` would point at nothing."""
    factory = _factory_with_game()
    with factory() as session:
        session.add(KboSeason(season_id=19950, season_year=1995, league_type_code=0, league_type_name="정규시즌"))
        session.add(
            Game(
                game_id="19950620OBHT0", game_date=date(1995, 6, 20), season_id=999999, home_team="OB", away_team="HT"
            ),
        )
        session.commit()

    assert fix_orphan_games(dry_run=False, session_factory=factory) == 1

    with factory() as session:
        assert session.query(Game).filter_by(game_id="19950620OBHT0").one().season_id == 19950
        assert session.get(KboSeason, 199500) is None


def test_orphan_dry_run_writes_nothing() -> None:
    factory = _factory_with_game()
    with factory() as session:
        session.add(
            Game(
                game_id="19960620OBHT0", game_date=date(1996, 6, 20), season_id=999999, home_team="OB", away_team="HT"
            ),
        )
        session.commit()

    assert fix_orphan_games(dry_run=True, session_factory=factory) == 1

    with factory() as session:
        assert session.query(Game).filter_by(game_id="19960620OBHT0").one().season_id == 999999
        # The resolved row was created inside the dry run and rolled back with it.
        assert session.scalar(select(func.count()).select_from(KboSeason)) == 0
