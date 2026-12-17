from __future__ import annotations

from datetime import date

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import src.repositories.game_repository as game_repository
import src.repositories.game_save as game_save_module
from src.models.game import Game, GameIdAlias
from src.models.season import KboSeason


from contextlib import contextmanager


def _build_session_factory():
    engine = create_engine("sqlite:///:memory:")
    Game.__table__.create(bind=engine)
    GameIdAlias.__table__.create(bind=engine)
    KboSeason.__table__.create(bind=engine)
    return sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)


def _mock_get_db_session(SessionLocal):
    @contextmanager
    def _gen():
        session = SessionLocal()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    return _gen


def test_save_schedule_game_preserves_existing_season_id_when_mapping_missing(monkeypatch):
    SessionLocal = _build_session_factory()
    monkeypatch.setattr(game_save_module, "get_db_session", _mock_get_db_session(SessionLocal))

    with SessionLocal() as session:
        session.add(
            Game(
                game_id="20250401LGSS0",
                game_date=date(2025, 4, 1),
                season_id=225,
                home_team="SS",
                away_team="LG",
            ),
        )
        session.commit()

    saved = game_repository.save_schedule_game(
        {
            "game_id": "20250401LGSS0",
            "game_date": "20250401",
            "home_team_code": "SS",
            "away_team_code": "LG",
            "season_year": 2099,  # no kbo_seasons mapping
            "season_type": "regular",
        },
    )
    assert saved is True

    with SessionLocal() as session:
        game = session.query(Game).filter(Game.game_id == "20250401LGSS0").one()
        assert game.season_id == 225


def test_save_schedule_game_keeps_the_existing_season_row(monkeypatch):
    """A season is resolved by (year, code); the row's own id is kept, not re-minted.

    Until the 2026-12-17 dedupe this test seeded two rows for ``(2025, regular)``
    and asserted the smallest id won. The unique constraint makes that state
    impossible -- which is the point of the constraint -- so what remains worth
    pinning is that a non-conventional id is honoured instead of a ``202500`` row
    being created beside it.
    """
    SessionLocal = _build_session_factory()
    monkeypatch.setattr(game_save_module, "get_db_session", _mock_get_db_session(SessionLocal))

    with SessionLocal() as session:
        session.add(
            KboSeason(
                season_id=251,
                season_year=2025,
                league_type_code=0,
                league_type_name="정규시즌",
            ),
        )
        session.commit()

    saved = game_repository.save_schedule_game(
        {
            "game_id": "20250402LGSS0",
            "game_date": "20250402",
            "home_team_code": "SS",
            "away_team_code": "LG",
            "season_year": 2025,
            "season_type": "regular",
        },
    )
    assert saved is True

    with SessionLocal() as session:
        game = session.query(Game).filter(Game.game_id == "20250402LGSS0").one()
        assert game.season_id == 251
        assert session.query(KboSeason).count() == 1
