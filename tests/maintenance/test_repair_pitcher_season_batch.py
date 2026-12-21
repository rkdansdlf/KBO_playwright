"""Contracts for the guarded batch pitcher season repair."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from scripts.maintenance.repair_pitcher_season_batch import (
    _apply_one,
    _apply_plans,
    _summarize,
    _write_backup,
    plan_batch,
)

CURRENT = {
    "id": 1,
    "player_id": 10,
    "season": 2020,
    "league": "REGULAR",
    "level": "KBO1",
    "team_code": "KIA",
    "canonical_team_code": "KIA",
    "franchise_id": 5,
    "source": "MANUAL_RECALC",
    "games": 29,
    "earned_runs": 85,
    "strikeouts": 149,
}
PAYLOAD = {
    "player_id": 10,
    "team_code": "KIA",
    "canonical_team_code": "HT",
    "franchise_id": 99,
    "source": "AGGREGATED",
    "games": 31,
    "earned_runs": 90,
    "strikeouts": 0,
}


def test_plan_skips_downgrades_and_preserves_meta() -> None:
    outcome = plan_batch([CURRENT], [PAYLOAD])
    assert outcome.unmatched == []
    row, updates, diff = outcome.plans[0]
    assert row["id"] == 1
    assert updates == {"earned_runs": 90, "games": 31}
    actions = {column: action for column, _stored, _candidate, action in diff}
    assert actions["strikeouts"] == "skip_downgrade"
    assert actions["source"] == "preserve_meta"
    assert actions["canonical_team_code"] == "preserve_meta"
    assert actions["franchise_id"] == "preserve_meta"


def test_opt_ins_allow_downgrade_and_source() -> None:
    outcome = plan_batch([CURRENT], [PAYLOAD], allow_downgrade=True, update_source=True)
    _row, updates, _diff = outcome.plans[0]
    assert updates["strikeouts"] == 0
    assert updates["source"] == "AGGREGATED"


def test_column_allowlist_and_unmatched_payload() -> None:
    outcome = plan_batch([CURRENT], [PAYLOAD], only_columns={"games"})
    assert outcome.plans[0][1] == {"games": 31}
    assert plan_batch([CURRENT], [{**PAYLOAD, "player_id": 99}]).unmatched == ["99:KIA"]


def test_summary_counts_actions() -> None:
    summary = _summarize(plan_batch([CURRENT], [PAYLOAD]))
    assert summary["rows_with_updates"] == 1
    assert summary["columns_to_update"] == 2
    assert summary["downgrades_skipped"] == 1
    assert summary["meta_columns_preserved"] == 3


def test_backup_records_preimage_and_planned_updates(tmp_path: Path) -> None:
    outcome = plan_batch([CURRENT], [PAYLOAD])
    path = tmp_path / "batch.json"
    _write_backup(
        path, season=2020, plans=outcome.plans, team_rows=[{"id": 7, "team_id": "KIA"}], summary=_summarize(outcome)
    )
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["player_season_pitching_preimage"][0]["games"] == 29
    assert record["planned_updates"]["1"] == {"earned_runs": 90, "games": 31}
    assert record["team_season_pitching_preimage"] == [{"id": 7, "team_id": "KIA"}]


def _sqlite_engine(tmp_path: Path):
    engine = create_engine(f"sqlite:///{tmp_path / 'batch.db'}")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE player_season_pitching (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, "
                "league TEXT, level TEXT, team_code TEXT, source TEXT, games INTEGER, earned_runs INTEGER, updated_at TEXT)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO player_season_pitching VALUES "
                "(1, 10, 2020, 'REGULAR', 'KBO1', 'KIA', 'MANUAL_RECALC', 29, 85, '2020-01-01'), "
                "(2, 11, 2020, 'REGULAR', 'KBO1', 'KIA', 'MANUAL_RECALC', 20, 70, '2020-01-01')"
            )
        )
    return engine


def test_apply_one_updates_the_matching_pre_image(tmp_path: Path) -> None:
    engine = _sqlite_engine(tmp_path)
    with Session(engine) as session:
        row = dict(session.execute(text("SELECT * FROM player_season_pitching WHERE id=1")).mappings().one())
        _apply_one(session, row, {"games": 31, "earned_runs": 90})
        session.commit()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT games, earned_runs FROM player_season_pitching WHERE id=1")).one() == (31, 90)


def test_apply_one_refuses_a_changed_pre_image(tmp_path: Path) -> None:
    engine = _sqlite_engine(tmp_path)
    with Session(engine) as session:
        row = dict(session.execute(text("SELECT * FROM player_season_pitching WHERE id=1")).mappings().one())
        with engine.begin() as other:
            other.execute(text("UPDATE player_season_pitching SET games=30 WHERE id=1"))
        with pytest.raises(RuntimeError, match="pre-image changed"):
            _apply_one(session, row, {"games": 31})


def test_apply_plans_rolls_back_the_whole_batch_on_a_guard_miss(tmp_path: Path) -> None:
    engine = _sqlite_engine(tmp_path)
    with Session(engine) as session:
        rows = [
            dict(row) for row in session.execute(text("SELECT * FROM player_season_pitching ORDER BY id")).mappings()
        ]
    with engine.begin() as other:
        other.execute(text("UPDATE player_season_pitching SET games=99 WHERE id=2"))
    plans = [(rows[0], {"games": 31}, []), (rows[1], {"games": 21}, [])]
    with Session(engine) as session, pytest.raises(RuntimeError, match="whole batch is rolled back"):
        _apply_plans(session, plans)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT games FROM player_season_pitching WHERE id=1")).scalar_one() == 29
