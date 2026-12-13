"""Contracts for the guarded, season-scoped boxscore repair batch."""

from __future__ import annotations

import asyncio
import json
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from src.models.base import Base
from src.models.broadcast import GameBroadcast
from src.models.game import (
    Game,
    GameBattingStat,
    GameIdAlias,
    GameInningScore,
    GameLineup,
    GamePitchingStat,
    GamePlayByPlay,
)
from src.models.game_mvp import GameMvp
from src.services.boxscore_repair_service import RepairCandidate, RepairOutcome
from scripts.maintenance import repair_season_batch as batch

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


@pytest.fixture
def session_factory(tmp_path: Path):
    engine = create_engine(f"sqlite:///{tmp_path / 'repair.db'}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    try:
        yield factory
    finally:
        engine.dispose()


def _game(game_id: str, *, away_score: int = 1, home_score: int = 0) -> Game:
    return Game(
        game_id=game_id,
        game_date=date(int(game_id[:4]), int(game_id[4:6]), int(game_id[6:8])),
        away_team="SS",
        home_team="LG",
        away_score=away_score,
        home_score=home_score,
        game_status="COMPLETED",
        season_id=int(game_id[:4]) * 100,
    )


def test_scans_all_completed_games_in_the_requested_calendar_year(session_factory) -> None:
    with session_factory() as session:
        session.add_all(
            [
                _game("20260505SSLG0", away_score=2),
                _game("20260506SSLG0", away_score=1),
                _game("20270505SSLG0", away_score=2),
            ],
        )
        session.add(
            GameBattingStat(
                game_id="20260505SSLG0",
                team_side="away",
                player_id=1,
                player_name="A",
                appearance_seq=1,
                runs=1,
            ),
        )
        session.add(
            GameBattingStat(
                game_id="20260506SSLG0",
                team_side="away",
                player_id=2,
                player_name="B",
                appearance_seq=1,
                runs=1,
            ),
        )
        session.commit()

        games, candidates = batch.scan_season_candidates(session, 2026)

    assert len(games) == 2
    assert [candidate.game_id for candidate in candidates] == ["20260505SSLG0"]


def test_alias_merge_moves_nonconflicting_children_and_merges_parent_values(session_factory) -> None:
    with session_factory() as session:
        canonical = _game("20180801NXSK0", away_score=8, home_score=14)
        alias = _game("20180801WOSK0", away_score=8, home_score=14)
        alias.winning_score = 14
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(
                    alias_game_id=alias.game_id,
                    canonical_game_id=canonical.game_id,
                    source="test",
                    reason="same game id alias",
                ),
                GamePlayByPlay(
                    game_id=alias.game_id,
                    inning=1,
                    inning_half="초",
                    play_description="alias event",
                ),
                GameBroadcast(game_id=alias.game_id, broadcaster="KBS"),
                GameMvp(game_id=alias.game_id, player_name="Alias MVP"),
                GameInningScore(game_id=alias.game_id, team_side="away", inning=1, runs=1),
                GameLineup(
                    game_id=alias.game_id,
                    team_side="away",
                    player_name="Alias lineup player",
                    appearance_seq=1,
                ),
                GamePitchingStat(
                    game_id=alias.game_id,
                    team_side="away",
                    player_name="Alias pitcher",
                    appearance_seq=1,
                    innings_outs=3,
                ),
                GameBattingStat(
                    game_id=alias.game_id,
                    team_side="away",
                    player_id=101,
                    player_name="Alias hitter",
                    appearance_seq=1,
                ),
                GameBattingStat(
                    game_id=canonical.game_id,
                    team_side="home",
                    player_id=102,
                    player_name="Canonical hitter",
                    appearance_seq=1,
                ),
            ],
        )
        session.commit()

        pair = batch.AliasMergePlan(alias.game_id, canonical.game_id, date(2018, 8, 1))
        moved = batch.merge_alias_snapshot(session, pair)
        session.commit()

        assert moved["game_play_by_play"] == 1
        assert moved["game_batting_stats"] == 1
        assert moved["game_broadcasts"] == 1
        assert moved["game_mvps"] == 1
        assert moved["game_inning_scores"] == 1
        assert moved["game_lineups"] == 1
        assert moved["game_pitching_stats"] == 1
        assert session.query(Game).filter_by(game_id=alias.game_id).one_or_none() is None
        assert session.query(Game).filter_by(game_id=canonical.game_id).one().winning_score == 14
        assert session.query(GamePlayByPlay).filter_by(game_id=canonical.game_id).count() == 1
        assert session.query(GameBroadcast).filter_by(game_id=canonical.game_id).one().broadcaster == "KBS"
        assert session.query(GameMvp).filter_by(game_id=canonical.game_id).one().player_name == "Alias MVP"
        assert session.query(GameInningScore).filter_by(game_id=canonical.game_id).count() == 1
        assert session.query(GameLineup).filter_by(game_id=canonical.game_id).one().player_name == "Alias lineup player"
        assert session.query(GamePitchingStat).filter_by(game_id=canonical.game_id).one().player_name == "Alias pitcher"
        assert session.query(GameBattingStat).filter_by(game_id=canonical.game_id).count() == 2
        assert session.get(GameIdAlias, alias.game_id).canonical_game_id == canonical.game_id


def test_alias_merge_refuses_conflicting_unique_rows_without_deleting_source(session_factory) -> None:
    with session_factory() as session:
        canonical = _game("20180801NXSK0", away_score=8, home_score=14)
        alias = _game("20180801WOSK0", away_score=8, home_score=14)
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(alias_game_id=alias.game_id, canonical_game_id=canonical.game_id),
                GameBattingStat(
                    game_id=canonical.game_id,
                    team_side="away",
                    player_id=101,
                    player_name="Hitter",
                    appearance_seq=1,
                    runs=1,
                ),
                GameBattingStat(
                    game_id=alias.game_id,
                    team_side="away",
                    player_id=101,
                    player_name="Hitter",
                    appearance_seq=1,
                    runs=2,
                ),
            ],
        )
        session.commit()

        pair = batch.AliasMergePlan(alias.game_id, canonical.game_id, date(2018, 8, 1))
        with pytest.raises(ValueError, match="conflicting unique row"):
            batch.merge_alias_snapshot(session, pair)
        session.rollback()

        assert session.query(Game).filter_by(game_id=alias.game_id).one_or_none() is not None
        assert session.query(GameBattingStat).filter_by(game_id=alias.game_id).one().runs == 2


def test_snapshot_contains_parent_alias_and_all_game_linked_rows(session_factory, tmp_path: Path) -> None:
    with session_factory() as session:
        canonical = _game("20180801NXSK0")
        alias = _game("20180801WOSK0")
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(alias_game_id=alias.game_id, canonical_game_id=canonical.game_id),
                GamePlayByPlay(game_id=alias.game_id, inning=1, inning_half="초"),
            ],
        )
        session.commit()

        payload = batch.capture_game_snapshot(session, [canonical.game_id, alias.game_id])
        backup = batch.write_snapshot(payload, year=2018, backup_dir=tmp_path)

    saved = json.loads(backup.read_text(encoding="utf-8"))
    assert len(saved["tables"]["game"]) == 2
    assert len(saved["tables"]["game_id_aliases"]) == 1
    assert len(saved["tables"]["game_play_by_play"]) == 1
    assert backup.parent == tmp_path
    with pytest.raises(FileExistsError):
        batch.write_snapshot(payload, year=2018, backup_dir=tmp_path, filename=backup.name)


def test_async_repairs_run_in_bounded_parallelism() -> None:
    active = 0
    peak = 0

    async def repair_one(candidate: RepairCandidate) -> RepairOutcome:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1
        return RepairOutcome(candidate.game_id, candidate.game_date, "repaired", persisted=True)

    candidates = [RepairCandidate(f"2026050{i}SSLG0", f"2026-05-0{i}", "integrity_checker") for i in range(1, 6)]
    report = asyncio.run(batch.repair_candidates_async(candidates, max_concurrency=2, repair_one=repair_one))

    assert peak == 2
    assert report.repaired == len(candidates)
    assert report.failed == 0


def test_batch_writes_snapshot_merges_alias_repairs_and_post_validates(
    session_factory,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(batch.ENV_GATE, "1")
    with session_factory() as session:
        canonical = _game("20180801NXSK0", away_score=2, home_score=0)
        alias = _game("20180801WOSK0", away_score=2, home_score=0)
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(alias_game_id=alias.game_id, canonical_game_id=canonical.game_id),
                GamePlayByPlay(game_id=alias.game_id, inning=1, inning_half="초", play_description="saved event"),
            ],
        )
        session.commit()

    async def repair_one(candidate: RepairCandidate) -> RepairOutcome:
        with session_factory() as session:
            session.add_all(
                [
                    GameBattingStat(
                        game_id=candidate.game_id,
                        team_side="away",
                        player_id=201,
                        player_name="Away hitter",
                        appearance_seq=1,
                        runs=2,
                    ),
                    GameBattingStat(
                        game_id=candidate.game_id,
                        team_side="home",
                        player_id=202,
                        player_name="Home hitter",
                        appearance_seq=1,
                        runs=0,
                    ),
                ],
            )
            session.commit()
        return RepairOutcome(candidate.game_id, candidate.game_date, "repaired", persisted=True)

    report = batch.run_season_batch(
        2018,
        apply=True,
        max_concurrency=2,
        session_factory=session_factory,
        backup_dir=tmp_path,
        repair_one=repair_one,
    )

    assert report.aliases_detected == 1
    assert report.aliases_merged == 1
    assert report.repaired == 1
    assert report.post_validation_passed is True
    assert report.remaining_candidates == []
    assert report.backup_path is not None
    saved = json.loads(Path(report.backup_path).read_text(encoding="utf-8"))
    assert {row["game_id"] for row in saved["tables"]["game"]} == {"20180801NXSK0", "20180801WOSK0"}
    assert len(saved["tables"]["game_play_by_play"]) == 1
    with session_factory() as session:
        assert session.query(Game).filter_by(game_id="20180801WOSK0").one_or_none() is None
        assert session.query(GameBattingStat).filter_by(game_id="20180801NXSK0").count() == 2


def test_batch_dry_run_does_not_write_or_merge(session_factory, tmp_path: Path) -> None:
    with session_factory() as session:
        canonical = _game("20180801NXSK0")
        alias = _game("20180801WOSK0")
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(alias_game_id=alias.game_id, canonical_game_id=canonical.game_id),
            ],
        )
        session.commit()

    report = batch.run_season_batch(2018, session_factory=session_factory, backup_dir=tmp_path)

    assert report.dry_run is True
    assert report.aliases_detected == 1
    assert report.backup_path is None
    assert list(tmp_path.glob("repair_season_batch_*.json")) == []
    with session_factory() as session:
        assert session.query(Game).filter_by(game_id="20180801WOSK0").one_or_none() is not None


def test_apply_requires_explicit_environment_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(batch.ENV_GATE, raising=False)
    assert batch.main(["--year", "2026", "--apply"]) == 3
    with pytest.raises(PermissionError, match=batch.ENV_GATE):
        batch.run_season_batch(2026, apply=True)


def test_cli_preserves_remote_season_and_concurrency_option_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = []

    def run_season_batch(year: int, *, apply: bool, max_concurrency: int, **kwargs):
        calls.append((year, apply, max_concurrency))
        return batch.SeasonBatchReport(year=year, dry_run=not apply)

    monkeypatch.setattr(batch, "run_season_batch", run_season_batch)

    assert batch.main(["--season", "2026", "--concurrency", "2"]) == 0
    assert calls == [(2026, False, 2)]


def test_batch_rolls_back_and_records_alias_error_on_merge_value_error(
    session_factory,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(batch.ENV_GATE, "1")
    with session_factory() as session:
        canonical_ok = _game("20180801NXSK0", away_score=2, home_score=0)
        alias_ok = _game("20180801WOSK0", away_score=2, home_score=0)
        canonical_conflict = _game("20180802NXSK0", away_score=8, home_score=14)
        alias_conflict = _game("20180802WOSK0", away_score=8, home_score=14)
        session.add_all(
            [
                canonical_ok,
                alias_ok,
                GameIdAlias(alias_game_id=alias_ok.game_id, canonical_game_id=canonical_ok.game_id),
                GamePlayByPlay(game_id=alias_ok.game_id, inning=1, inning_half="초", play_description="ok event"),
                canonical_conflict,
                alias_conflict,
                GameIdAlias(alias_game_id=alias_conflict.game_id, canonical_game_id=canonical_conflict.game_id),
                GameBattingStat(
                    game_id=canonical_conflict.game_id,
                    team_side="away",
                    player_id=101,
                    player_name="Hitter",
                    appearance_seq=1,
                    runs=1,
                ),
                GameBattingStat(
                    game_id=alias_conflict.game_id,
                    team_side="away",
                    player_id=101,
                    player_name="Hitter",
                    appearance_seq=1,
                    runs=2,
                ),
            ],
        )
        session.commit()

    report = batch.run_season_batch(
        2018,
        apply=True,
        session_factory=session_factory,
        backup_dir=tmp_path,
    )

    assert report.aliases_merged == 0
    assert len(report.alias_errors) == 1
    assert "conflicting unique row" in report.alias_errors[0]
    with session_factory() as session:
        assert session.query(Game).filter_by(game_id="20180801WOSK0").one_or_none() is not None
        assert session.query(GamePlayByPlay).filter_by(game_id="20180801WOSK0").count() == 1
        assert session.query(Game).filter_by(game_id="20180802WOSK0").one_or_none() is not None
        assert session.query(GameBattingStat).filter_by(game_id="20180802WOSK0").one().runs == 2


def test_batch_rolls_back_and_records_alias_error_on_commit_sqlalchemy_error(
    session_factory,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(batch.ENV_GATE, "1")
    with session_factory() as session:
        canonical = _game("20180801NXSK0", away_score=2, home_score=0)
        alias = _game("20180801WOSK0", away_score=2, home_score=0)
        session.add_all(
            [
                canonical,
                alias,
                GameIdAlias(alias_game_id=alias.game_id, canonical_game_id=canonical.game_id),
                GamePlayByPlay(game_id=alias.game_id, inning=1, inning_half="초", play_description="saved event"),
            ],
        )
        session.commit()

    def failing_session_factory() -> Session:
        session = session_factory()

        def fail_commit() -> None:
            raise OperationalError("commit failed", None, RuntimeError("boom"))

        monkeypatch.setattr(session, "commit", fail_commit)
        return session

    report = batch.run_season_batch(
        2018,
        apply=True,
        session_factory=failing_session_factory,
        backup_dir=tmp_path,
    )

    assert report.aliases_merged == 0
    assert len(report.alias_errors) == 1
    assert "commit failed" in report.alias_errors[0]
    with session_factory() as session:
        assert session.query(Game).filter_by(game_id="20180801WOSK0").one_or_none() is not None
        assert session.query(GamePlayByPlay).filter_by(game_id="20180801WOSK0").count() == 1
