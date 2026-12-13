"""Tests for the guarded pitching-decision repair (Track A apply)."""

from __future__ import annotations

import csv
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from scripts.maintenance.repair_pitching_decision_rows import GUARD_ENV, main, plan_repairs


def _create_schema(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE kbo_seasons (season_id INTEGER PRIMARY KEY, season_year INTEGER, league_type_name TEXT)",
            ),
        )
        conn.execute(text("CREATE TABLE game (game_id TEXT PRIMARY KEY, season_id INTEGER)"))
        conn.execute(
            text(
                """
                CREATE TABLE game_pitching_stats (
                    game_id TEXT, player_id INTEGER, team_code TEXT, decision TEXT, is_starting INTEGER,
                    wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER
                )
                """,
            ),
        )
        conn.execute(
            text(
                """
                CREATE TABLE player_season_pitching (
                    id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, source TEXT,
                    team_code TEXT, canonical_team_code TEXT, games INTEGER, games_started INTEGER,
                    wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER
                )
                """,
            ),
        )
        conn.execute(text("INSERT INTO kbo_seasons VALUES (202500, 2025, '정규시즌')"))
        # Three appearances, decisions W, S and none; snapshots agree with decisions.
        for index, (decision, wins, saves) in enumerate((("W", 1, 0), ("S", 1, 1), (None, 1, 1))):
            game_id = f"2025040{index}KTXX0"
            conn.execute(text("INSERT INTO game VALUES (:g, 202500)"), {"g": game_id})
            conn.execute(
                text(
                    """
                    INSERT INTO game_pitching_stats
                        (game_id, player_id, team_code, decision, is_starting, wins, losses, saves, holds)
                    VALUES (:g, 30001, 'KT', :d, 0, :w, 0, :s, 0)
                    """,
                ),
                {"g": game_id, "d": decision, "w": wins, "s": saves},
            )
        # Stored row: a snapshot-sum shape -- 7 wins, 9 saves in 1 appearance.
        conn.execute(
            text(
                """
                INSERT INTO player_season_pitching
                    (id, player_id, season, league, source, team_code, canonical_team_code,
                     games, games_started, wins, losses, saves, holds)
                VALUES (1, 30001, 2025, 'REGULAR', 'AGGREGATED', 'KT', 'KT', 1, 0, 7, 0, 9, 0)
                """,
            ),
        )


def _url(tmp_path: Path) -> str:
    return f"sqlite:///{tmp_path / 'repair.db'}"


def _stored(engine: Engine) -> tuple[int, int, int, int, int]:
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT games, games_started, wins, losses, saves FROM player_season_pitching WHERE id = 1"),
        ).one()
    return tuple(row)  # type: ignore[return-value]


def test_apply_without_the_guard_refuses_and_writes_nothing(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv(GUARD_ENV, raising=False)
    engine = create_engine(_url(tmp_path))
    _create_schema(engine)

    assert main(["--database-url", _url(tmp_path), "--apply", "--backup-dir", str(tmp_path / "backups")]) == 3
    assert _stored(engine) == (1, 0, 7, 0, 9)
    assert not (tmp_path / "backups").exists()


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    engine = create_engine(_url(tmp_path))
    _create_schema(engine)

    assert main(["--database-url", _url(tmp_path)]) == 0
    assert _stored(engine) == (1, 0, 7, 0, 9)


def test_apply_replaces_decisions_raises_games_and_is_idempotent(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv(GUARD_ENV, "1")
    engine = create_engine(_url(tmp_path))
    _create_schema(engine)
    backup_dir = tmp_path / "backups"

    assert main(["--database-url", _url(tmp_path), "--apply", "--backup-dir", str(backup_dir)]) == 0

    # Decisions come from the decision column; games is raised to the measured
    # three appearances because the repaired decisions (3) no longer fit in 1.
    assert _stored(engine) == (3, 0, 1, 0, 1)
    backups = list(backup_dir.glob("pitching_decision_repair_*.csv"))
    assert len(backups) == 1
    with backups[0].open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert {(row["column"], row["old_value"], row["new_value"]) for row in rows} >= {
        ("wins", "7", "1"),
        ("saves", "9", "1"),
        ("games", "1", "3"),
    }

    # A second run has nothing left to repair: the row no longer violates the
    # invariant the audit selects on.
    assert main(["--database-url", _url(tmp_path), "--apply", "--backup-dir", str(backup_dir)]) == 0
    assert _stored(engine) == (3, 0, 1, 0, 1)
    assert len(list(backup_dir.glob("pitching_decision_repair_*.csv"))) == 1


def test_apply_repairs_every_season_of_one_player(tmp_path: Path, monkeypatch) -> None:
    """A player with repaired rows in two seasons gets both rows written.

    The row id used to be keyed by player alone, so each season resolved to the
    same (last) row: the earlier season was silently left untouched while the
    run reported it as written.
    """
    monkeypatch.setenv(GUARD_ENV, "1")
    engine = create_engine(_url(tmp_path))
    _create_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO kbo_seasons VALUES (202400, 2024, '정규시즌')"))
        for index, (decision, wins, losses) in enumerate((("W", 1, 0), ("L", 1, 1))):
            game_id = f"2024050{index}KTXX0"
            conn.execute(text("INSERT INTO game VALUES (:g, 202400)"), {"g": game_id})
            conn.execute(
                text(
                    """
                    INSERT INTO game_pitching_stats
                        (game_id, player_id, team_code, decision, is_starting, wins, losses, saves, holds)
                    VALUES (:g, 30001, 'KT', :d, 0, :w, :l, 0, 0)
                    """,
                ),
                {"g": game_id, "d": decision, "w": wins, "l": losses},
            )
        conn.execute(
            text(
                """
                INSERT INTO player_season_pitching
                    (id, player_id, season, league, source, team_code, canonical_team_code,
                     games, games_started, wins, losses, saves, holds)
                VALUES (2, 30001, 2024, 'REGULAR', 'AGGREGATED', 'KT', 'KT', 2, 0, 50, 40, 0, 0)
                """,
            ),
        )

    assert main(["--database-url", _url(tmp_path), "--apply", "--backup-dir", str(tmp_path / "backups")]) == 0

    with engine.connect() as conn:
        got = dict(
            conn.execute(
                text("SELECT season, wins FROM player_season_pitching WHERE player_id = 30001 ORDER BY season"),
            ).all(),
        )
    assert got == {2024: 1, 2025: 1}


def _review_row(**overrides):
    row = {
        "player_id": 7,
        "season": 2003,
        "league": "REGULAR",
        "source": "FINAL_VERIFICATION",
        "team_code": "LG",
        "classification": "RECOMPUTABLE_DECISION_REVIEW",
        "game_rows": 8,
        "stored_games": 5,
        "stored_games_started": 0,
        "stored_wins": 50,
        "stored_losses": 40,
        "stored_saves": 30,
        "stored_holds": 0,
        "proposed_wins": 3,
        "proposed_losses": 2,
        "proposed_saves": 1,
        "proposed_holds": 0,
        "snap_wins": 5,
        "snap_losses": 4,
        "snap_saves": 2,
        "snap_holds": 0,
        "snapshot_monotonic": True,
        "evidence_games_started": 0,
    }
    row.update(overrides)
    return row


def test_review_rows_take_the_tighter_of_two_lower_bounds() -> None:
    """Neither source is complete, so the element-wise maximum is the bound to keep."""
    planned = plan_repairs([_review_row()], "RECOMPUTABLE_DECISION_REVIEW")
    assert len(planned) == 1
    changes = planned[0]["changes"]
    assert changes["wins"] == (50, 5)
    assert changes["losses"] == (40, 4)
    assert changes["saves"] == (30, 2)
    # one decision needs one appearance; 11 decisions do not fit in 5 games
    assert changes["games"] == (5, 11)


def test_review_rows_with_a_non_monotonic_snapshot_are_left_alone() -> None:
    planned = plan_repairs([_review_row(snapshot_monotonic=False)], "RECOMPUTABLE_DECISION_REVIEW")
    assert planned == []


def test_review_rows_whose_snapshot_is_implausible_are_left_alone() -> None:
    planned = plan_repairs([_review_row(snap_wins=90)], "RECOMPUTABLE_DECISION_REVIEW")
    assert planned == []


def test_plan_skips_rows_whose_values_already_match() -> None:
    report = [
        {
            "player_id": 1,
            "season": 2025,
            "league": "REGULAR",
            "source": "AGGREGATED",
            "team_code": "KT",
            "classification": "RECOMPUTABLE_DECISION",
            "game_rows": 10,
            "stored_games": 10,
            "stored_games_started": 0,
            "stored_wins": 2,
            "stored_losses": 1,
            "stored_saves": 3,
            "stored_holds": 0,
            "proposed_wins": 2,
            "proposed_losses": 1,
            "proposed_saves": 3,
            "proposed_holds": 0,
            "snap_wins": 2,
            "snap_losses": 1,
            "snap_saves": 3,
            "snap_holds": 0,
            "evidence_games_started": 0,
        },
    ]
    assert plan_repairs(report) == []
