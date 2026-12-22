"""Contracts for the guarded lower-bound backfill of season totals from game rows."""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import create_engine

from scripts.maintenance.backfill_season_totals_from_game_rows import (
    CREATE_GUARD_ENV,
    GUARD_ENV,
    apply_updates,
    build_plan,
    main,
    outs_to_innings_pitched,
)

SCHEMA = """
CREATE TABLE kbo_seasons (
    season_id INTEGER PRIMARY KEY,
    season_year INTEGER NOT NULL,
    league_type_name TEXT
);
CREATE TABLE game (
    game_id TEXT PRIMARY KEY,
    season_id INTEGER,
    game_status TEXT
);
CREATE TABLE player_season_pitching (
    id INTEGER PRIMARY KEY,
    player_id INTEGER NOT NULL,
    season INTEGER NOT NULL,
    league TEXT NOT NULL,
    level TEXT NOT NULL,
    source TEXT,
    team_code TEXT,
    innings_outs INTEGER,
    innings_pitched REAL,
    updated_at TEXT
);
CREATE TABLE player_season_batting (
    id INTEGER PRIMARY KEY,
    player_id INTEGER NOT NULL,
    season INTEGER NOT NULL,
    league TEXT NOT NULL,
    level TEXT NOT NULL,
    source TEXT,
    team_code TEXT,
    plate_appearances INTEGER,
    at_bats INTEGER,
    walks INTEGER,
    hbp INTEGER,
    sacrifice_hits INTEGER,
    sacrifice_flies INTEGER,
    updated_at TEXT
);
CREATE TABLE game_pitching_stats (
    id INTEGER PRIMARY KEY,
    game_id TEXT,
    player_id INTEGER,
    innings_outs INTEGER,
    team_code TEXT,
    canonical_team_code TEXT
);
CREATE TABLE game_batting_stats (
    id INTEGER PRIMARY KEY,
    game_id TEXT,
    player_id INTEGER,
    plate_appearances INTEGER,
    at_bats INTEGER,
    walks INTEGER,
    hbp INTEGER,
    sacrifice_hits INTEGER,
    sacrifice_flies INTEGER,
    team_code TEXT,
    canonical_team_code TEXT
);
"""


def _init_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)
    conn.execute("INSERT INTO kbo_seasons VALUES (10, 2001, '정규시즌')")
    conn.execute("INSERT INTO kbo_seasons VALUES (11, 2001, '포스트시즌')")
    conn.execute("INSERT INTO kbo_seasons VALUES (20, 2026, '정규시즌')")
    conn.execute("INSERT INTO game VALUES ('20010405A', 10, 'COMPLETED')")
    conn.execute("INSERT INTO game VALUES ('20010406A', 10, 'COMPLETED')")
    conn.execute("INSERT INTO game VALUES ('20010407C', 10, 'CANCELLED')")
    conn.execute("INSERT INTO game VALUES ('20011020P', 11, 'COMPLETED')")
    conn.execute("INSERT INTO game VALUES ('20260405A', 20, 'COMPLETED')")
    conn.execute("INSERT INTO game VALUES ('20260406A', 20, 'COMPLETED')")
    conn.commit()
    return conn


def _url(db_path: Path) -> str:
    return f"sqlite:///{db_path}"


class TestPitchingPlanning:
    def test_single_row_undercount_updates_outs_and_syncs_innings_pitched(self, tmp_path: Path) -> None:
        db = tmp_path / "pitching.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 12, 4.0, NULL)",
        )
        # 2 regular games -> 10 + 9 = 19 outs (6.333 IP); cancelled + postseason must be ignored.
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 10)"
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (2, '20010406A', 100, 9)"
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (3, '20010407C', 100, 15)"
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (4, '20011020P', 100, 20)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert len(plan.updates) == 1
        upd = plan.updates[0]
        assert upd.row_id == 1
        assert upd.stored_value == 12
        assert upd.new_value == 19
        assert upd.new_innings_pitched == outs_to_innings_pitched(19) == 6.3
        assert plan.skipped == []

    def test_never_lowers_season_value(self, tmp_path: Path) -> None:
        db = tmp_path / "higher.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 30, 10.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 10)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert plan.updates == []
        assert plan.skipped == []

    def test_futures_row_does_not_create_false_multi_row_conflict(self, tmp_path: Path) -> None:
        db = tmp_path / "futures.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 5, 1.667, NULL)",
        )
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (2, 100, 2001, 'REGULAR', 'FUTURES', 'CRAWLER', 'LG', 30, 10.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 10)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert [u.row_id for u in plan.updates] == [1]
        assert plan.skipped == []

    def test_null_outs_and_pitched_are_filled_from_game_rows(self, tmp_path: Path) -> None:
        db = tmp_path / "nulls.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'PROFILE', 'LG', NULL, NULL, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 12)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert len(plan.updates) == 1
        assert plan.updates[0].stored_value is None
        assert plan.updates[0].new_value == 12
        assert plan.updates[0].new_innings_pitched == 4.0

    def test_skips_when_syncing_would_lower_stored_innings_pitched(self, tmp_path: Path) -> None:
        db = tmp_path / "lower_ip.db"
        conn = _init_db(db)
        # Stored IP implies 30 outs, but the game rows only sum to 10: raising
        # innings_outs to 10 would lower innings_pitched from 10.0 to 3.3.
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 5, 10.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 10)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert plan.updates == []
        assert [(s.player_id, s.reason) for s in plan.skipped] == [(100, "innings_pitched_exceeds_game_sum")]

    def test_multi_row_missing_row_and_duplicate_game_rows_are_skipped(self, tmp_path: Path) -> None:
        db = tmp_path / "skips.db"
        conn = _init_db(db)
        # Multi-row undercount (player 101)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 101, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 3, 1.0, NULL)",
        )
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (2, 101, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'OB', 4, 1.333, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 101, 12)"
        )
        # Missing season row (player 102)
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (2, '20010405A', 102, 9)"
        )
        # Duplicate game row for same (game_id, player_id) (player 103)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (3, 103, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'SS', 5, 1.667, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (3, '20010405A', 103, 6)"
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (4, '20010405A', 103, 6)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        assert plan.updates == []
        reasons = {(s.player_id, s.reason) for s in plan.skipped}
        assert reasons == {
            (101, "multi_season_rows"),
            (102, "missing_season_row"),
            (103, "duplicate_game_rows"),
        }


class TestBattingRegressionGuard:
    def test_fixes_under_reported_pa_when_components_match_game_sum(self, tmp_path: Path) -> None:
        db = tmp_path / "batting_ok.db"
        conn = _init_db(db)
        # Stored PA=6 < AB+BB+HBP+SH+SF = 8+1+0+1+0 = 10; game_sum = 10 -> reconciles cleanly!
        conn.execute(
            "INSERT INTO player_season_batting VALUES (1, 200, 2026, 'REGULAR', 'KBO1', 'ROLLUP', 'KT', 6, 8, 1, 0, 1, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats (id, game_id, player_id, plate_appearances) VALUES (1, '20260405A', 200, 5)"
        )
        conn.execute(
            "INSERT INTO game_batting_stats (id, game_id, player_id, plate_appearances) VALUES (2, '20260406A', 200, 5)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("batting",))

        assert len(plan.updates) == 1
        assert plan.updates[0].new_value == 10
        assert plan.updates[0].pa_diff_before == -4
        assert plan.updates[0].pa_diff_after == 0

    def test_skips_pa_update_that_would_newly_trigger_unaccounted_or_unreconciled_pa(self, tmp_path: Path) -> None:
        db = tmp_path / "batting_guard.db"
        conn = _init_db(db)
        # Player 201: clean row (PA=5, AB=5, SH=SF=0), game_sum=10 -> would newly trigger unaccounted_pa.
        conn.execute(
            "INSERT INTO player_season_batting VALUES (1, 201, 2026, 'REGULAR', 'KBO1', 'CRAWLER', 'KT', 5, 5, 0, 0, 0, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats (id, game_id, player_id, plate_appearances) VALUES (1, '20260405A', 201, 10)"
        )
        # Player 202: clean row with SH=1 (PA=5, AB=4, SH=1), game_sum=10 -> would newly trigger unreconciled_pa.
        conn.execute(
            "INSERT INTO player_season_batting VALUES (2, 202, 2026, 'REGULAR', 'KBO1', 'CRAWLER', 'KT', 5, 4, 0, 0, 1, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats (id, game_id, player_id, plate_appearances) VALUES (2, '20260405A', 202, 10)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            guarded = build_plan(sa_conn, domains=("batting",))
            relaxed = build_plan(sa_conn, domains=("batting",), allow_pa_regression=True)

        assert guarded.updates == []
        assert {(s.player_id, s.reason) for s in guarded.skipped} == {
            (201, "pa_regression_unaccounted"),
            (202, "pa_regression_unreconciled"),
        }
        assert len(relaxed.updates) == 2

    def test_raises_pa_and_components_together_when_the_game_sums_reconcile(self, tmp_path: Path) -> None:
        db = tmp_path / "batting_components.db"
        conn = _init_db(db)
        # The 70408 shape: the stored row is nearly empty, the game rows agree
        # that PA == AB, so PA alone would regress but PA + AB reconciles.
        conn.execute(
            "INSERT INTO player_season_batting VALUES (1, 200, 2026, 'REGULAR', 'KBO1', 'ROLLUP', 'KT', 1, 1, 0, 0, 0, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats "
            "(id, game_id, player_id, plate_appearances, at_bats) VALUES (1, '20260405A', 200, 10, 10)",
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("batting",))

        assert len(plan.updates) == 1
        upd = plan.updates[0]
        assert upd.new_value == 10
        assert upd.component_updates == {"at_bats": 10}
        assert upd.pa_diff_before == 0
        assert upd.pa_diff_after == 0
        assert plan.skipped == []

    def test_a_component_is_never_lowered(self, tmp_path: Path) -> None:
        db = tmp_path / "batting_no_lower.db"
        conn = _init_db(db)
        # Stored AB=20 is above the game AB sum of 10, so AB stays; the raised
        # walk total makes the post-state reconcile (20 + 10 == PA 30).
        conn.execute(
            "INSERT INTO player_season_batting VALUES (1, 200, 2026, 'REGULAR', 'KBO1', 'ROLLUP', 'KT', 10, 20, 0, 0, 0, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats "
            "(id, game_id, player_id, plate_appearances, at_bats, walks) VALUES (1, '20260405A', 200, 30, 10, 10)",
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("batting",))

        assert len(plan.updates) == 1
        assert plan.updates[0].component_updates == {"walks": 10}
        assert plan.updates[0].at_bats == 20

    def test_incoherent_component_sums_are_skipped(self, tmp_path: Path) -> None:
        db = tmp_path / "batting_incoherent.db"
        conn = _init_db(db)
        # The stored row is clean (PA == AB == 5). The game rows say PA 6 with
        # AB 7, so raising AB to 7 leaves PA short of the components: the
        # post-state would newly fail unreconciled_pa and must not be planned.
        conn.execute(
            "INSERT INTO player_season_batting VALUES (1, 200, 2026, 'REGULAR', 'KBO1', 'ROLLUP', 'KT', 5, 5, 0, 0, 0, 0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_batting_stats "
            "(id, game_id, player_id, plate_appearances, at_bats) VALUES (1, '20260405A', 200, 6, 7)",
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("batting",))

        assert plan.updates == []
        assert [(s.player_id, s.reason) for s in plan.skipped] == [(200, "pa_regression_unreconciled")]


class TestGuardAndApply:
    def test_apply_requires_env_guard(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        db = tmp_path / "guard.db"
        _init_db(db).close()
        monkeypatch.delenv(GUARD_ENV, raising=False)
        rc = main(["--database-url", _url(db), "--apply"])
        assert rc == 3

    def test_dry_run_writes_nothing_and_apply_writes_backup_and_updates(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        db = tmp_path / "apply.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 12, 4.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 16)"
        )
        conn.commit()
        conn.close()

        backup_dir = tmp_path / "backups"
        plan_csv = tmp_path / "plan.csv"

        # Dry run
        rc_dry = main(["--database-url", _url(db), "--output", str(plan_csv)])
        assert rc_dry == 0
        assert plan_csv.exists()
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT innings_outs, innings_pitched FROM player_season_pitching").fetchone() == (
                12,
                4.0,
            )

        # Guarded apply
        monkeypatch.setenv(GUARD_ENV, "1")
        rc_apply = main(["--database-url", _url(db), "--apply", "--backup-dir", str(backup_dir)])
        assert rc_apply == 0

        backups = list(backup_dir.glob("season_totals_backfill_*.csv"))
        assert len(backups) == 1
        with backups[0].open(encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        assert len(rows) == 1
        assert rows[0]["stored_value"] == "12"
        assert rows[0]["new_value"] == "16"

        with sqlite3.connect(db) as check:
            outs, ip, updated_at = check.execute(
                "SELECT innings_outs, innings_pitched, updated_at FROM player_season_pitching",
            ).fetchone()
        assert outs == 16
        assert ip == 5.3
        assert updated_at is not None

    def test_preimage_conflict_aborts_without_partial_write(self, tmp_path: Path) -> None:
        db = tmp_path / "race.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 12, 4.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs) VALUES (1, '20010405A', 100, 16)"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",))

        # Mutate the row between planning and apply.
        with sqlite3.connect(db) as race:
            race.execute("UPDATE player_season_pitching SET innings_outs = 14 WHERE id = 1")
            race.commit()

        with engine.connect() as sa_conn, pytest.raises(RuntimeError, match="changed after planning"):
            apply_updates(sa_conn, plan.updates)


class TestMissingRowCreation:
    def _add_game_rows(self, db_path: Path, player_id: int, team: str, rows: int = 2) -> None:
        conn = sqlite3.connect(db_path)
        for index in range(rows):
            conn.execute(
                "INSERT INTO game_pitching_stats (game_id, player_id, innings_outs, team_code) VALUES (?, ?, ?, ?)",
                ("20010405A" if index == 0 else "20010406A", player_id, 9 + index, team),
            )
        conn.commit()
        conn.close()

    def test_a_missing_row_with_one_team_is_created(self, tmp_path: Path) -> None:
        db = tmp_path / "create.db"
        _init_db(db).close()
        self._add_game_rows(db, 300, "LG")

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",), create_missing=True)

        assert len(plan.creations) == 1
        creation = plan.creations[0]
        assert (creation.player_id, creation.season, creation.team_code) == (300, 2001, "LG")
        assert creation.values == {"innings_outs": 19, "innings_pitched": 6.3}
        assert plan.skipped == []

    def test_two_teams_create_one_row_each_with_their_own_sums(self, tmp_path: Path) -> None:
        db = tmp_path / "create_multi.db"
        _init_db(db).close()
        self._add_game_rows(db, 301, "LG")
        self._add_game_rows(db, 301, "SSG")

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",), create_missing=True)

        assert [(c.team_code, c.values["innings_outs"]) for c in plan.creations] == [("LG", 19), ("SSG", 19)]
        assert plan.skipped == []

    def test_an_existing_season_row_is_not_created(self, tmp_path: Path) -> None:
        db = tmp_path / "create_existing.db"
        conn = _init_db(db)
        conn.execute(
            "INSERT INTO player_season_pitching VALUES (1, 100, 2001, 'REGULAR', 'KBO1', 'CRAWLER', 'LG', 12, 4.0, NULL)",
        )
        conn.execute(
            "INSERT INTO game_pitching_stats (id, game_id, player_id, innings_outs, team_code) VALUES (1, '20010405A', 100, 16, 'LG')"
        )
        conn.commit()
        conn.close()

        engine = create_engine(_url(db))
        with engine.connect() as sa_conn:
            plan = build_plan(sa_conn, domains=("pitching",), create_missing=True)

        assert plan.creations == []
        assert len(plan.updates) == 1

    def test_creation_apply_needs_the_second_guard(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        db = tmp_path / "create_guard.db"
        _init_db(db).close()
        self._add_game_rows(db, 300, "LG")
        monkeypatch.setenv(GUARD_ENV, "1")
        monkeypatch.delenv(CREATE_GUARD_ENV, raising=False)

        rc = main(["--database-url", _url(db), "--create-missing", "--apply"])

        assert rc == 3
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT COUNT(*) FROM player_season_pitching").fetchone() == (0,)

    def test_creation_apply_inserts_the_row_and_a_backup(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        db = tmp_path / "create_apply.db"
        _init_db(db).close()
        self._add_game_rows(db, 300, "LG")
        backup_dir = tmp_path / "backups"
        monkeypatch.setenv(GUARD_ENV, "1")
        monkeypatch.setenv(CREATE_GUARD_ENV, "1")

        rc = main(["--database-url", _url(db), "--create-missing", "--apply", "--backup-dir", str(backup_dir)])

        assert rc == 0
        with sqlite3.connect(db) as check:
            row = check.execute(
                "SELECT player_id, season, league, level, team_code, source, innings_outs, innings_pitched "
                "FROM player_season_pitching",
            ).fetchone()
        assert row == (300, 2001, "REGULAR", "KBO1", "LG", "ROLLUP", 19, 6.3)
        backup = next(backup_dir.glob("season_row_create_*.csv"))
        lines = backup.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "domain,table,player_id,season,team_code,column,value"
        assert "pitching,player_season_pitching,300,2001,LG,innings_outs,19" in lines
