"""PostgreSQL fault-injection tests for transaction aborts, SAVEPOINT recovery, and connection drops."""

from __future__ import annotations

import os
from datetime import date
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, event, select, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from src.crawlers.failure_taxonomy import FailureCode
from src.db import engine as db_engine
from src.models.base import Base
from src.models.game import Game, GameBattingStat, GameEvent
from src.services.game_collection_service import (
    DetailProcessingContext,
    GameCollectionConfig,
    GameCollectionItemResult,
    GameCollectionResult,
    GameCollectionTarget,
    _derive_sh_sf_for_results,
    _save_detail_payload,
)
from src.services.game_write_contract import GameWriteContract, GameWriteSource
from src.services.pbp_sh_sf_derivation import apply_sh_sf_to_batting_stats

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine


class _PostgresAbortedTxSimulator:
    """Attach PostgreSQL 25P02 aborted-transaction semantics to a SQLite engine.

    PostgreSQL marks the entire active transaction block as aborted after any SQL
    statement error until either ``ROLLBACK`` or ``ROLLBACK TO SAVEPOINT`` runs.
    SQLite does not enforce that rule on its own, so attaching this listener to a
    SQLite test engine reproduces real PostgreSQL failure cascades deterministically.
    """

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self._aborted = False
        self._savepoints: list[str] = []
        self._install()

    def _install(self) -> None:
        @event.listens_for(self.engine, "before_cursor_execute")
        def _before_execute(
            _conn: Any,
            _cursor: Any,
            statement: str,
            _parameters: Any,
            _context: Any,
            _executemany: bool,
        ) -> None:
            upper = statement.strip().upper()
            if upper.startswith("SAVEPOINT "):
                sp_name = upper.split()[1].rstrip(";")
                if not self._aborted:
                    self._savepoints.append(sp_name)
                return
            if upper.startswith("ROLLBACK TO SAVEPOINT "):
                sp_name = upper.split()[3].rstrip(";")
                if sp_name in self._savepoints:
                    idx = self._savepoints.index(sp_name)
                    self._savepoints = self._savepoints[:idx]
                    self._aborted = False
                return
            if upper.startswith("RELEASE SAVEPOINT "):
                sp_name = upper.split()[2].rstrip(";")
                if self._aborted:
                    raise OperationalError(
                        statement,
                        {},
                        RuntimeError("current transaction is aborted, commands ignored until end of transaction block"),
                    )
                if sp_name in self._savepoints:
                    idx = self._savepoints.index(sp_name)
                    self._savepoints = self._savepoints[:idx]
                return
            if upper.startswith(("ROLLBACK", "COMMIT")):
                self._aborted = False
                self._savepoints.clear()
                return
            if self._aborted:
                raise OperationalError(
                    statement,
                    {},
                    RuntimeError("current transaction is aborted, commands ignored until end of transaction block"),
                )

        @event.listens_for(self.engine, "handle_error")
        def _on_error(_exception_context: Any) -> None:
            self._aborted = True

        @event.listens_for(self.engine, "rollback")
        def _on_rollback(_conn: Any) -> None:
            self._aborted = False
            self._savepoints.clear()

        @event.listens_for(self.engine, "commit")
        def _on_commit(_conn: Any) -> None:
            self._aborted = False
            self._savepoints.clear()


def _create_sh_sf_fixture_engine() -> tuple[Engine, sessionmaker]:
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(
        engine,
        tables=[Game.__table__, GameBattingStat.__table__, GameEvent.__table__],
    )
    _PostgresAbortedTxSimulator(engine)
    return engine, sessionmaker(bind=engine, autoflush=False, autocommit=False)


def _seed_sac_fly_game(session: Any, game_id: str, player_name: str = "홍길동") -> None:
    session.add(
        Game(
            game_id=game_id,
            game_date=date(2025, 5, 1),
            home_team="LG",
            away_team="OB",
            home_score=3,
            away_score=1,
            game_status="COMPLETED",
        )
    )
    session.add(
        GameBattingStat(
            game_id=game_id,
            team_side="home",
            team_code="LG",
            player_name=player_name,
            plate_appearances=4,
            at_bats=3,
            runs=0,
            hits=1,
            rbi=1,
            walks=0,
            strikeouts=0,
            batting_order=3,
            appearance_seq=1,
            sacrifice_hits=0,
            sacrifice_flies=0,
        )
    )
    session.add(
        GameEvent(
            game_id=game_id,
            event_seq=1,
            inning=1,
            inning_half="bottom",
            batter_name=player_name,
            description=f"{player_name} : 중견수 희생플라이 아웃",
            event_type="out",
            result_code="SF",
        )
    )


def test_aborted_tx_simulator_poisons_transaction_without_savepoint() -> None:
    """Confirm the simulator enforces PostgreSQL 25P02 aborted-transaction semantics."""
    engine, session_factory = _create_sh_sf_fixture_engine()
    try:
        with session_factory() as session:
            with pytest.raises(SQLAlchemyError):
                session.execute(text("SELECT * FROM nonexistent_pg_fault_table"))

            with pytest.raises(OperationalError, match="current transaction is aborted"):
                session.execute(text("SELECT 1"))

            session.rollback()
            assert session.execute(text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()


def test_derive_sh_sf_survives_pg_aborted_transaction_via_savepoint() -> None:
    """A SQL error in one game must roll back only its SAVEPOINT under PostgreSQL semantics."""
    engine, session_factory = _create_sh_sf_fixture_engine()
    try:
        with session_factory() as seed:
            _seed_sac_fly_game(seed, "20250501OBLG0", "김타자")
            _seed_sac_fly_game(seed, "20250501SSHT0", "이타자")
            seed.commit()

        result = GameCollectionResult(
            items={
                "20250501OBLG0": GameCollectionItemResult("20250501OBLG0", "20250501", detail_saved=True),
                "20250501SSHT0": GameCollectionItemResult("20250501SSHT0", "20250501", detail_saved=True),
            }
        )

        def _fault_injected_apply(session: Any, game_id: str) -> int:
            if game_id == "20250501OBLG0":
                session.execute(text("UPDATE nonexistent_pg_fault_table SET x = 1"))
            return apply_sh_sf_to_batting_stats(session, game_id)

        logs: list[str] = []
        with (
            patch("src.services.game_collection_service.SessionLocal", session_factory),
            patch(
                "src.services.game_collection_service.apply_sh_sf_to_batting_stats",
                side_effect=_fault_injected_apply,
            ),
        ):
            _derive_sh_sf_for_results(result, log=logs.append)

        with session_factory() as verify:
            failed_row = verify.scalar(select(GameBattingStat).where(GameBattingStat.game_id == "20250501OBLG0"))
            succeeded_row = verify.scalar(select(GameBattingStat).where(GameBattingStat.game_id == "20250501SSHT0"))
            assert failed_row is not None and failed_row.sacrifice_flies == 0
            assert succeeded_row is not None and succeeded_row.sacrifice_flies == 1
    finally:
        engine.dispose()


def test_apply_sh_sf_keeps_game_batting_update_when_optional_mirror_table_missing() -> None:
    """Missing player_game_batting must not abort the outer PostgreSQL transaction."""
    engine, session_factory = _create_sh_sf_fixture_engine()
    try:
        with session_factory() as session:
            _seed_sac_fly_game(session, "20250501KTLG0", "박타자")
            session.commit()

        with session_factory() as session:
            updated = apply_sh_sf_to_batting_stats(session, "20250501KTLG0")
            assert updated == 1
            # Without an inner SAVEPOINT around player_game_batting, this SELECT would raise 25P02.
            assert session.execute(text("SELECT 1")).scalar() == 1
            session.commit()

        with session_factory() as verify:
            row = verify.scalar(select(GameBattingStat).where(GameBattingStat.game_id == "20250501KTLG0"))
            assert row is not None and row.sacrifice_flies == 1
    finally:
        engine.dispose()


def test_get_db_session_rolls_back_and_closes_on_connection_drop() -> None:
    """Mid-transaction OperationalError must trigger rollback and close cleanly."""
    mock_session = MagicMock()
    with (
        patch.object(db_engine, "SessionLocal", return_value=mock_session),
        pytest.raises(OperationalError, match="server closed the connection"),
    ):
        with db_engine.get_db_session():
            raise OperationalError("SELECT 1", {}, RuntimeError("server closed the connection unexpectedly"))

    mock_session.rollback.assert_called_once()
    mock_session.commit.assert_not_called()
    mock_session.close.assert_called_once()


@pytest.mark.parametrize(
    ("exc_message", "expected_code"),
    [
        ("canceling statement due to statement timeout", FailureCode.PERSIST_TIMEOUT.value),
        ("server closed the connection unexpectedly", FailureCode.PERSIST_CONNECTION.value),
    ],
)
def test_save_detail_payload_rolls_back_and_classifies_pg_faults(
    exc_message: str,
    expected_code: str,
) -> None:
    """Detail persistence faults must roll back and surface explicit PERSIST_* taxonomy codes."""
    mock_session = MagicMock()
    mock_cm = MagicMock()
    mock_cm.__enter__.return_value = mock_session
    mock_cm.__exit__.return_value = False

    target = GameCollectionTarget(game_id="20250501OBLG0", game_date="20250501")
    result = GameCollectionResult(
        items={"20250501OBLG0": GameCollectionItemResult(game_id="20250501OBLG0", game_date="20250501")}
    )
    ctx = DetailProcessingContext(
        detail_crawler=MagicMock(),
        contract=GameWriteContract(run_label="pg_fault_test"),
        detail_source=GameWriteSource("detail", "TestCrawler", "test"),
        cfg=GameCollectionConfig(),
        result=result,
        detail_ready=set(),
    )
    payload = {
        "game_id": "20250501OBLG0",
        "hitters": {"away": [{"player_name": "A"}], "home": [{"player_name": "B"}]},
        "pitchers": {"away": [{"player_name": "P1"}], "home": [{"player_name": "P2"}]},
    }
    fault = OperationalError("INSERT INTO game ...", {}, RuntimeError(exc_message))

    with (
        patch("src.services.game_collection_service.SessionLocal", return_value=mock_cm),
        patch("src.services.game_collection_service.save_game_detail", side_effect=fault),
    ):
        saved, persist_cause = _save_detail_payload(target, payload, ctx)

    assert saved is False
    assert persist_cause is not None
    assert persist_cause[0] == expected_code
    mock_session.rollback.assert_called_once()
    mock_session.commit.assert_not_called()


def test_database_reachable_fails_fast_on_connection_error() -> None:
    """database_reachable must return False rather than raising when PostgreSQL is unreachable."""
    with patch("src.monitoring.db_availability.probe_engine", return_value=(False, 0.01)):
        assert db_engine.database_reachable(urls=("sqlite:///:memory:",)) is False


def _live_postgres_url() -> str | None:
    url = (os.getenv("KBO_E2E_DATABASE_URL") or os.getenv("DATABASE_URL") or "").strip()
    if url.startswith(("postgresql", "postgres")):
        return url
    return None


@pytest.mark.integration
def test_live_postgres_savepoint_recovers_after_25p02_sql_error() -> None:
    """Exercise genuine PostgreSQL SAVEPOINT recovery when DATABASE_URL targets PostgreSQL."""
    pg_url = _live_postgres_url()
    if not pg_url:
        pytest.skip("PostgreSQL DATABASE_URL not configured")

    engine = create_engine(pg_url, pool_pre_ping=True)
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    try:
        with session_factory() as session:
            with pytest.raises(SQLAlchemyError):
                with session.begin_nested():
                    session.execute(text("SELECT 1 / 0"))
            # Outer transaction remains usable after SAVEPOINT rollback on real PostgreSQL.
            assert session.execute(text("SELECT 1")).scalar() == 1
            session.rollback()
    finally:
        engine.dispose()


@pytest.mark.integration
def test_live_postgres_advisory_lock_multiprocess_and_disconnect_release(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify PostgreSQL advisory lock blocks another process and frees immediately on abrupt kill."""
    import subprocess
    import sys
    import time

    from src.utils.lock import ProcessLock

    pg_url = _live_postgres_url()
    if not pg_url:
        pytest.skip("PostgreSQL DATABASE_URL not configured")

    monkeypatch.setenv("DATABASE_URL", pg_url)
    env = {**os.environ, "DATABASE_URL": pg_url, "ENVIRONMENT": "production"}

    # 1. Parent holds advisory lock -> separate OS process must be rejected (no fallback).
    lock = ProcessLock("pg_cert_mp_lock", lock_dir=str(tmp_path), blocking=False)
    assert lock.acquire() is True
    try:
        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import sys; from src.utils.lock import ProcessLock; "
                    f"l = ProcessLock('pg_cert_mp_lock', lock_dir={str(tmp_path)!r}, blocking=False); "
                    "sys.exit(0 if not l.acquire() else 99)"
                ),
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )
        assert probe.returncode == 0, f"second process unexpectedly acquired lock: {probe.stderr}"
    finally:
        lock.release()

    # 2. Child holds lock and is SIGKILLed -> PostgreSQL drops session and frees advisory lock.
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import sys, time; from src.utils.lock import ProcessLock; "
                f"l = ProcessLock('pg_cert_kill_lock', lock_dir={str(tmp_path)!r}, blocking=False); "
                "assert l.acquire(); print('READY', flush=True); time.sleep(60)"
            ),
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        ready_line = holder.stdout.readline().strip()
        assert ready_line == "READY"
        contender = ProcessLock("pg_cert_kill_lock", lock_dir=str(tmp_path), blocking=False)
        assert contender.acquire() is False
        holder.kill()
        holder.wait(timeout=10)
        acquired = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if contender.acquire():
                acquired = True
                break
            time.sleep(0.1)
        assert acquired is True, "advisory lock was not freed after holder process termination"
        contender.release()
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait(timeout=5)


@pytest.mark.integration
def test_live_postgres_concurrent_game_upsert_and_purged_rag_guard() -> None:
    """Verify concurrent PG game upserts and atomic PURGED non-resurrection on real PostgreSQL."""
    from concurrent.futures import ThreadPoolExecutor

    from sqlalchemy.dialects.postgresql import insert as pg_insert

    from src.models.rag_chunk import RagChunk
    from src.repositories.rag_chunk_repository import RagChunkRepository
    from src.services.rag_index_propagation import _bulk_upsert_sparse

    pg_url = _live_postgres_url()
    if not pg_url:
        pytest.skip("PostgreSQL DATABASE_URL not configured")

    engine = create_engine(pg_url, pool_pre_ping=True)
    session_factory = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    test_game_id = "20990101LGTG0"
    test_row_id = "pg_cert_purged_guard_row"
    try:
        # 1. Concurrent UPSERTs simulating LIVE_LOCK vs DAILY_LOCK writers on the same game row.
        def _upsert_game(score: int) -> None:
            with session_factory() as s:
                stmt = pg_insert(Game).values(
                    game_id=test_game_id,
                    game_date=date(2099, 1, 1),
                    home_team="LG",
                    away_team="KT",
                    home_score=score,
                    away_score=1,
                    game_status="COMPLETED",
                )
                s.execute(
                    stmt.on_conflict_do_update(
                        index_elements=[Game.game_id],
                        set_={"home_score": stmt.excluded.home_score, "game_status": stmt.excluded.game_status},
                    )
                )
                s.commit()

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(_upsert_game, score) for score in range(2, 12)]
            for fut in futures:
                fut.result()

        with session_factory() as verify:
            game_row = verify.scalar(select(Game).where(Game.game_id == test_game_id))
            assert game_row is not None
            assert game_row.game_status == "COMPLETED"

        # 2. PURGED non-resurrection via both ORM FOR UPDATE and bulk ON CONFLICT WHERE guard.
        with session_factory() as s:
            s.execute(
                text("DELETE FROM rag_chunks WHERE source_table = 'game' AND source_row_id = :rid"),
                {"rid": test_row_id},
            )
            s.add(
                RagChunk(
                    source_table="game",
                    source_row_id=test_row_id,
                    title="Purged",
                    content="Purged content",
                    index_status="PURGED",
                )
            )
            s.commit()

        with session_factory() as s:
            repo = RagChunkRepository()
            with pytest.raises(ValueError, match="Cannot mutate purged RAG index row"):
                repo.upsert_chunks(
                    s,
                    [{"source_table": "game", "source_row_id": test_row_id, "title": "Revived", "content": "Bad"}],
                )
            s.rollback()

            # Direct bulk upsert without pre-check must STILL leave PURGED untouched via SQL WHERE guard.
            _bulk_upsert_sparse(
                s,
                [{"source_table": "game", "source_row_id": test_row_id, "title": "Revived", "content": "Bad"}],
                "ACTIVE",
            )
            s.commit()

        with session_factory() as verify:
            status = verify.execute(
                text("SELECT index_status FROM rag_chunks WHERE source_table = 'game' AND source_row_id = :rid"),
                {"rid": test_row_id},
            ).scalar()
            assert status == "PURGED"
    finally:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM game WHERE game_id = :gid"), {"gid": test_game_id})
            conn.execute(
                text("DELETE FROM rag_chunks WHERE source_table = 'game' AND source_row_id = :rid"),
                {"rid": test_row_id},
            )
        engine.dispose()
