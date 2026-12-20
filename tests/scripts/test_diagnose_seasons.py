"""``fix_null_seasons`` reports what it actually created.

The script runs ``INSERT ... ON CONFLICT DO NOTHING``: when the row appears
between the diagnosis and the insert, nothing is written, so counting the attempt
as a creation would report work that did not happen.
"""

from __future__ import annotations

from datetime import date

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import scripts.maintenance.diagnose_seasons as diagnose_seasons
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
        # The dry run is read-only: the missing regular-season row was never created.
        assert session.scalar(select(func.count()).select_from(KboSeason)) == 0


def test_a_conventional_id_taken_by_another_season_is_a_conflict_not_already_exists(caplog) -> None:
    """season_id 198200 is held by (1982, 시범경기); (1982, 정규시즌) cannot be created."""
    factory = _factory()
    with factory() as session:
        session.add(KboSeason(season_id=198200, season_year=1982, league_type_code=1, league_type_name="시범경기"))
        session.commit()

    with caplog.at_level("INFO", logger=diagnose_seasons.logger.name):
        created = fix_null_seasons(dry_run=False, session_factory=factory)

    # Missing: 1982 regular + all other pairs except 1982 preseason. Only 1982 regular fails.
    assert created == ALL_CORE_ROWS - 2
    messages = [r.getMessage() for r in caplog.records]
    assert not any("already exists" in m and "year=1982 code=0" in m for m in messages)
    assert any(
        r.levelname == "ERROR" and "CONFLICT" in r.getMessage() and "year=1982 code=0" in r.getMessage()
        for r in caplog.records
    )

    with factory() as session:
        holder = session.get(KboSeason, 198200)
        assert holder is not None and (holder.season_year, holder.league_type_code) == (1982, 1)
        assert (
            session.scalar(
                select(func.count())
                .select_from(KboSeason)
                .where(KboSeason.season_year == 1982, KboSeason.league_type_code == 0),
            )
            == 0
        )
    # The conflict did not stop the other entries from being committed.
    assert _count(factory) == ALL_CORE_ROWS - 1


def test_fix_null_seasons_resolves_through_get_or_create_season(monkeypatch) -> None:
    factory = _factory()
    calls: list[tuple[int, int]] = []
    real = diagnose_seasons.get_or_create_season

    def spy(session, year, code, **kwargs):
        calls.append((year, code))
        return real(session, year, code, **kwargs)

    monkeypatch.setattr(diagnose_seasons, "get_or_create_season", spy)
    assert fix_null_seasons(dry_run=False, session_factory=factory) == ALL_CORE_ROWS
    assert len(calls) == ALL_CORE_ROWS


def test_a_pair_that_appeared_after_diagnosis_is_skipped_as_already_exists(monkeypatch, caplog) -> None:
    factory = _factory()
    fix_null_seasons(dry_run=False, session_factory=factory)
    with factory() as session:
        session.execute(
            KboSeason.__table__.delete().where(KboSeason.season_year == 2000, KboSeason.league_type_code == 0),
        )
        session.commit()

    def stale_diagnosis(session_factory=None):
        return {"missing": [{"year": 2000, "code": 0, "name": "정규시즌"}], "count": 1}

    monkeypatch.setattr(diagnose_seasons, "diagnose_missing_core_types", stale_diagnosis)
    # Put the row back "after" the (stale) diagnosis, before the fix loop runs.
    with factory() as session:
        session.add(KboSeason(season_id=200000, season_year=2000, league_type_code=0, league_type_name="정규시즌"))
        session.commit()

    with caplog.at_level("INFO", logger=diagnose_seasons.logger.name):
        assert fix_null_seasons(dry_run=False, session_factory=factory) == 0
    assert any("SKIPPED (already exists): year=2000 code=0" in r.getMessage() for r in caplog.records)
    assert _count(factory) == ALL_CORE_ROWS


def test_orphan_dry_run_only_queries_and_never_creates_the_season(monkeypatch) -> None:
    factory = _factory_with_game()
    with factory() as session:
        session.add(
            Game(
                game_id="19970620OBHT0", game_date=date(1997, 6, 20), season_id=999999, home_team="OB", away_team="HT"
            ),
        )
        session.commit()

    def must_not_create(*args, **kwargs):
        raise AssertionError("dry-run must not call get_or_create_season")

    monkeypatch.setattr(diagnose_seasons, "get_or_create_season", must_not_create)
    queried: list[tuple[int, int]] = []
    real_query = diagnose_seasons.query_season_id

    def spy_query(session, year, code):
        queried.append((year, code))
        return real_query(session, year, code)

    monkeypatch.setattr(diagnose_seasons, "query_season_id", spy_query)

    statements: list[str] = []
    flushes: list[object] = []
    engine = factory.kw["bind"]

    @event.listens_for(engine, "before_cursor_execute")
    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    @event.listens_for(Session, "before_flush")
    def record_flush(session, flush_context, instances):
        flushes.append(session)

    try:
        assert fix_orphan_games(dry_run=True, session_factory=factory) == 1
    finally:
        event.remove(engine, "before_cursor_execute", record)
        event.remove(Session, "before_flush", record_flush)

    assert queried == [(1997, 0)]
    assert flushes == []
    assert not any(s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) for s in statements)
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(KboSeason)) == 0
        assert session.query(Game).filter_by(game_id="19970620OBHT0").one().season_id == 999999
