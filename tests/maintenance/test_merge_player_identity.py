"""Contracts for the reviewed single-pair player identity merge (2026-12-14).

The batch merge tool refuses collision pairs whole; this tool is the reviewed
path for one pair whose identity is proven and whose colliding rows must have
their values preserved instead of dropped.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance.merge_player_identity import choose_collision_value, choose_decision_pair
from scripts.maintenance.merge_player_identity import main as merge_main


def _merge_db(tmp_path: Path, extra_sql: tuple[str, ...] = ()) -> str:
    path = tmp_path / "identity.db"
    url = f"sqlite:///{path}"
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE player_basic (player_id INTEGER PRIMARY KEY, name TEXT, birth_date TEXT, "
                "position TEXT, team TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE players (id INTEGER PRIMARY KEY, kbo_person_id TEXT, player_basic_id INTEGER, status TEXT, photo_url TEXT)"
            )
        )
        conn.execute(text("CREATE TABLE player_identities (id INTEGER PRIMARY KEY, player_id INTEGER, name_kor TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE matchup_pitcher_team_split (id INTEGER PRIMARY KEY, season_year INTEGER, "
                "league_type_code INTEGER, player_id INTEGER, team_code TEXT, opponent_team_code TEXT, games INTEGER)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE game_batting_stats (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, appearance_seq INTEGER)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE game_pitching_stats (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, "
                "appearance_seq INTEGER, innings_outs INTEGER, hits_allowed INTEGER, runs_allowed INTEGER, "
                "earned_runs INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, strikeouts INTEGER, "
                "hit_batters INTEGER, batters_faced INTEGER, wins INTEGER, losses INTEGER)"
            )
        )
        conn.execute(text("CREATE TABLE player_game_batting (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE player_game_pitching (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, "
                "innings_outs INTEGER, hits_allowed INTEGER, runs_allowed INTEGER, earned_runs INTEGER, "
                "home_runs_allowed INTEGER, walks_allowed INTEGER, strikeouts INTEGER, hit_batters INTEGER, "
                "batters_faced INTEGER, wins INTEGER, losses INTEGER, saves INTEGER, holds INTEGER, decision TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_season_batting (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, "
                "league TEXT, level TEXT, team_code TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_season_pitching (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, "
                "league TEXT, level TEXT, team_code TEXT, source TEXT, games INTEGER, innings_outs INTEGER, hits_allowed INTEGER, "
                "runs_allowed INTEGER, earned_runs INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, "
                "strikeouts INTEGER, hit_batters INTEGER, tbf INTEGER, wins INTEGER, losses INTEGER, "
                "saves INTEGER, holds INTEGER)"
            )
        )
        conn.execute(text("CREATE TABLE game_lineups (id INTEGER PRIMARY KEY, player_id INTEGER)"))
        conn.execute(
            text(
                "CREATE TABLE external_season_stats (id INTEGER PRIMARY KEY, player_id INTEGER, "
                "source_record_key TEXT, season INTEGER, stat_type TEXT)"
            )
        )
        conn.execute(text("CREATE TABLE game_play_by_play (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE game_summary (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, "
                "summary_type TEXT, detail_text TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_movements (id INTEGER PRIMARY KEY, player_basic_id INTEGER, "
                "movement_date TEXT, team_code TEXT, player_name TEXT, section TEXT)"
            )
        )
        conn.execute(text("CREATE TABLE game_events (id INTEGER PRIMARY KEY, pitcher_id INTEGER)"))
        conn.execute(
            text(
                "CREATE TABLE matchup_batter_stadium_split (id INTEGER PRIMARY KEY, player_id INTEGER, "
                "season_year INTEGER, league_type_code INTEGER, team_code TEXT, stadium_name TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE matchup_batter_team_split (id INTEGER PRIMARY KEY, player_id INTEGER, "
                "season_year INTEGER, league_type_code INTEGER, team_code TEXT, opponent_team_code TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE matchup_batter_vs_starter (id INTEGER PRIMARY KEY, player_id INTEGER, "
                "season_year INTEGER, league_type_code INTEGER, pitcher_name TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_season_baserunning (id INTEGER PRIMARY KEY, player_id INTEGER, team_id TEXT, year INTEGER)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_season_fielding (id INTEGER PRIMARY KEY, player_id INTEGER, "
                "team_id TEXT, year INTEGER, position_id TEXT)"
            )
        )

        conn.execute(
            text(
                "INSERT INTO player_basic VALUES "
                "(1784, '박세웅', NULL, '투수', 'LT'), (64021, '박세웅', NULL, '포수', 'LT')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO players VALUES "
                "(1, '1784', 1784, 'RETIRED', 'NOT_FOUND'), (2, '64021', 64021, 'ACTIVE', 'https://img')"
            )
        )
        conn.execute(text("INSERT INTO player_identities VALUES (1, 1784, '박주환')"))
        conn.execute(text("INSERT INTO external_season_stats VALUES (1, 1784, 'rec-1', 2024, 'pitching')"))
        conn.execute(text("INSERT INTO game_play_by_play VALUES (1, 1784, '20240101LTHH0')"))
        conn.execute(text("INSERT INTO game_summary VALUES (1, 1784, '20240101LTHH0', '실책', 'x')"))
        conn.execute(text("INSERT INTO player_movements VALUES (1, 1784, '2024-01-01', 'LT', '박세웅', 'FA')"))
        conn.execute(text("INSERT INTO game_events VALUES (1, 1784)"))
        conn.execute(text("INSERT INTO matchup_batter_stadium_split VALUES (1, 1784, 2024, 0, 'LT', '사직')"))
        conn.execute(text("INSERT INTO matchup_batter_team_split VALUES (1, 1784, 2024, 0, 'LT', 'DB')"))
        conn.execute(text("INSERT INTO matchup_batter_vs_starter VALUES (1, 1784, 2024, 0, '선발')"))
        conn.execute(text("INSERT INTO player_season_baserunning VALUES (1, 1784, 'LT', 2024)"))
        conn.execute(text("INSERT INTO player_season_fielding VALUES (1, 1784, 'LT', 2024, 'P')"))
        # Non-colliding row (2024) and colliding rows (2025) on the unique key.
        conn.execute(
            text(
                "INSERT INTO matchup_pitcher_team_split VALUES "
                "(1, 2024, 0, 1784, 'LT', 'DB', 3), (2, 2025, 0, 1784, 'LT', 'HH', 2), (3, 2025, 0, 64021, 'LT', 'HH', 5)"
            )
        )
        # 14-style game collision: modern row lacks the decision, legacy has it.
        conn.execute(
            text(
                "INSERT INTO player_game_pitching "
                "(id, player_id, game_id, innings_outs, hits_allowed, earned_runs, home_runs_allowed, walks_allowed, "
                "strikeouts, hit_batters, batters_faced, wins, losses, saves, holds, decision) VALUES "
                "(10, 1784, '20250101LTHH0', 15, 8, 4, 0, 0, 6, 0, 22, 0, 1, 0, 0, 'L'), "
                "(11, 64021, '20250101LTHH0', 15, 8, 4, 3, 0, 6, 0, 22, 0, 1, 0, 0, NULL)"
            )
        )
        # Season collisions:
        # 2024: both plausible, game-level walks (40) match legacy -> legacy wins.
        # 2023: modern has zero decisions, legacy has 8 wins -> legacy wins.
        # 2022: legacy is a partial snapshot -> modern stays.
        conn.execute(
            text(
                "INSERT INTO player_game_pitching "
                "(id, player_id, game_id, innings_outs, hits_allowed, earned_runs, home_runs_allowed, walks_allowed, "
                "strikeouts, hit_batters, batters_faced) VALUES "
                "(12, 64021, '20240101LTHH0', 100, 0, 0, 0, 40, 0, 0, 0), "
                "(13, 64021, '20230101LTHH0', 100, 0, 0, 0, 0, 0, 0, 0), "
                "(14, 64021, '20220101LTHH0', 100, 0, 0, 0, 0, 0, 0, 0)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO player_season_pitching VALUES "
                "(20, 1784, 2024, 'REGULAR', 'KBO1', 'LT', 'PROFILE', 30, 100, 0, 0, 0, 0, 40, 0, 0, NULL, 6, 11, 0, 0), "
                "(21, 64021, 2024, 'REGULAR', 'KBO1', 'LT', 'AGGREGATED', 30, 100, 0, 0, 0, 0, 10, 0, 0, NULL, 0, 0, 0, 0), "
                "(22, 1784, 2023, 'REGULAR', 'KBO1', 'LT', 'PROFILE', 27, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 8, 5, 0, 0), "
                "(23, 64021, 2023, 'REGULAR', 'KBO1', 'LT', 'AGGREGATED', 28, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 0, 0, 0, 0), "
                "(24, 1784, 2022, 'REGULAR', 'KBO1', 'LT', 'PROFILE', 14, 50, 0, 0, 0, 0, 30, 0, 0, NULL, 3, 8, 0, 0), "
                "(25, 64021, 2022, 'REGULAR', 'KBO1', 'LT', 'AGGREGATED', 29, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 10, 11, 0, 0)"
            )
        )
        for statement in extra_sql:
            conn.execute(text(statement))
    return url


def _count(url: str, sql: str) -> int:
    engine = create_engine(url)
    with engine.connect() as conn:
        return int(conn.execute(text(sql)).scalar_one())


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    url = _merge_db(tmp_path)
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021"]) == 0
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1784") == 1
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1784") == 3


def test_apply_requires_env_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(tmp_path)
    monkeypatch.delenv("KBO_ALLOW_PLAYER_MERGE", raising=False)
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 3
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1784") == 1


def test_apply_merges_identity_and_preserves_values(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(tmp_path)
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    out = tmp_path / "backup"
    assert (
        merge_main(
            [
                "--database-url",
                url,
                "--legacy-id",
                "1784",
                "--modern-id",
                "64021",
                "--apply",
                "--output-dir",
                str(out),
                "--set-position",
                "투수",
            ]
        )
        == 0
    )

    # Identity: one survivor, position corrected, registry row deduplicated.
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=64021") == 1
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=64021 AND position='투수'") == 1
    assert _count(url, "SELECT count(*) FROM players WHERE player_basic_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM players WHERE player_basic_id=64021") == 1
    # player_identities.player_id references players.id, so the legacy identity row is untouched.
    assert _count(url, "SELECT count(*) FROM player_identities WHERE player_id=1784") == 1

    # Non-colliding reference re-pointed.
    assert _count(url, "SELECT count(*) FROM matchup_pitcher_team_split WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM matchup_pitcher_team_split WHERE player_id=64021") == 2
    # Every RESTRICT-referencing table is re-pointed, not just the original set.
    assert _count(url, "SELECT count(*) FROM external_season_stats WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM external_season_stats WHERE player_id=64021") == 1
    assert _count(url, "SELECT count(*) FROM game_play_by_play WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM game_play_by_play WHERE player_id=64021") == 1
    assert _count(url, "SELECT count(*) FROM game_summary WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM game_summary WHERE player_id=64021") == 1
    assert _count(url, "SELECT count(*) FROM player_movements WHERE player_basic_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM player_movements WHERE player_basic_id=64021") == 1
    for table, column in (
        ("game_events", "pitcher_id"),
        ("matchup_batter_stadium_split", "player_id"),
        ("matchup_batter_team_split", "player_id"),
        ("matchup_batter_vs_starter", "player_id"),
        ("player_season_baserunning", "player_id"),
        ("player_season_fielding", "player_id"),
    ):
        assert _count(url, f"SELECT count(*) FROM {table} WHERE {column}=1784") == 0
        assert _count(url, f"SELECT count(*) FROM {table} WHERE {column}=64021") == 1

    # Game collision: modern row kept, missing decision preserved, legacy row deleted.
    assert _count(url, "SELECT count(*) FROM player_game_pitching WHERE player_id=1784") == 0
    assert (
        _count(url, "SELECT count(*) FROM player_game_pitching WHERE player_id=64021 AND game_id='20250101LTHH0'") == 1
    )
    assert _count(url, "SELECT count(*) FROM player_game_pitching WHERE player_id=64021 AND decision='L'") == 1

    # Season collisions: legacy wins when it matches the game sum or modern has no decision,
    # modern stays when legacy is only a partial snapshot.
    assert _count(url, "SELECT walks_allowed FROM player_season_pitching WHERE player_id=64021 AND season=2024") == 40
    assert _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2023") == 8
    assert _count(url, "SELECT walks_allowed FROM player_season_pitching WHERE player_id=64021 AND season=2022") == 0
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=1784") == 0
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=64021") == 3

    # Rollback manifest: full legacy rows plus every modern before/after value.
    legacy = sorted(out.glob("*_legacy_rows.csv"))[0]
    with legacy.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert any(row["table"] == "player_basic" for row in rows)
    assert any(row["table"] == "player_season_pitching" for row in rows)
    updates = sorted(out.glob("*_modern_updates.csv"))[0]
    with updates.open(newline="", encoding="utf-8") as handle:
        changed = list(csv.DictReader(handle))
    assert any(row["column"] == "walks_allowed" and row["after"] == "40" for row in changed)
    basics = sorted(out.glob("*_basics.csv"))[0]
    assert "deleted" in basics.read_text(encoding="utf-8")


def test_set_team_corrects_the_surviving_row_and_is_manifested(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(tmp_path)
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    out = tmp_path / "backup"
    assert (
        merge_main(
            [
                "--database-url",
                url,
                "--legacy-id",
                "1784",
                "--modern-id",
                "64021",
                "--apply",
                "--output-dir",
                str(out),
                "--set-team",
                "KIA",
                "--set-position",
                "투수",
            ]
        )
        == 0
    )
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=64021 AND team='KIA'") == 1
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=64021 AND position='투수'") == 1
    updates = sorted(out.glob("*_modern_updates.csv"))[0]
    with updates.open(newline="", encoding="utf-8") as handle:
        changed = list(csv.DictReader(handle))
    assert any(
        row["table"] == "player_basic" and row["column"] == "team" and row["before"] == "LT" and row["after"] == "KIA"
        for row in changed
    )
    assert any(row["table"] == "player_basic" and row["column"] == "position" for row in changed)


def test_dry_run_reports_the_planned_team_change_without_writing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    url = _merge_db(tmp_path)
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--set-team", "KIA"]) == 0
    assert _count(url, "SELECT count(*) FROM player_basic WHERE player_id=64021 AND team='LT'") == 1
    output = capsys.readouterr().out
    assert '"team": [' in output
    assert "KIA" in output


def test_team_code_keeps_the_all_star_row_out_of_the_collision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            """
            INSERT INTO player_season_pitching VALUES
            (30, 1784, 2010, 'REGULAR', 'KBO1', 'KIA', 'PROFILE', 30, NULL, 0, 0, 0, 0, 20, 0, 0, NULL, 16, 8, 0, 0),
            (31, 64021, 2010, 'REGULAR', 'KBO1', 'KIA', 'AGGREGATED', 29, 498, 0, 0, 0, 0, 60, 0, 0, NULL, 0, 0, 0, 0),
            (32, 64021, 2010, 'REGULAR', 'KBO1', 'WE', 'FINAL_VERIFICATION', 29, 498, 0, 0, 0, 0, 60, 0, 0, NULL, 0, 0, 0, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert (
        _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2010 AND team_code='KIA'")
        == 16
    )
    assert (
        _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2010 AND team_code='WE'")
        == 0
    )
    assert _count(url, "SELECT count(*) FROM player_season_pitching WHERE player_id=64021 AND season=2010") == 2


def test_a_cumulative_modern_row_does_not_survive_on_the_partial_rule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            """
            INSERT INTO player_season_pitching VALUES
            (33, 1784, 2010, 'REGULAR', 'KBO1', 'KIA', 'PROFILE', 30, 100, 50, 40, 30, 5, 20, 40, 2, 300, 10, 5, 0, 0),
            (34, 64021, 2010, 'REGULAR', 'KBO1', 'KIA', 'AGGREGATED', 30, 2000, 200, 150, 140, 20, 80, 160, 5, 3000, 99, 9, 0, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert _count(url, "SELECT innings_outs FROM player_season_pitching WHERE player_id=64021 AND season=2010") == 100
    assert _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2010") == 10
    assert _count(url, "SELECT losses FROM player_season_pitching WHERE player_id=64021 AND season=2010") == 5


def test_modern_innings_are_kept_while_official_decisions_are_restored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            """
            INSERT INTO player_game_pitching
            (id, player_id, game_id, innings_outs, hits_allowed, runs_allowed, earned_runs, home_runs_allowed,
             walks_allowed, strikeouts, hit_batters, batters_faced, wins, losses) VALUES
            (15, 64021, '20080101KIA0', 226, 77, 49, 49, 4, 33, 56, 1, 340, 0, 2),
            (16, 64021, '20090101KIA0', 444, 133, 55, 52, 11, 48, 139, 2, 627, 1, 2)
            """,
            """
            INSERT INTO game_pitching_stats
            (id, player_id, game_id, appearance_seq, innings_outs, hits_allowed, runs_allowed, earned_runs,
             home_runs_allowed, walks_allowed, strikeouts, hit_batters, batters_faced, wins, losses) VALUES
            (15, 64021, '20080101KIA0', 1, 226, 77, 49, 49, 4, 33, 56, 1, 340, 0, 2),
            (16, 64021, '20090101KIA0', 1, 444, 133, 55, 52, 11, 48, 139, 2, 627, 1, 2)
            """,
            """
            INSERT INTO player_season_pitching VALUES
            (35, 1784, 2008, 'REGULAR', 'KBO1', 'KIA', 'PROFILE', 48, NULL, 77, 49, 49, 4, 48, 56, 1, NULL, 0, 5, 0, 0),
            (36, 64021, 2008, 'REGULAR', 'KBO1', 'KIA', 'AGGREGATED', 48, 226, 77, 49, 49, 4, 33, 56, 1, 340, 0, 2, 0, 0),
            (37, 1784, 2009, 'REGULAR', 'KBO1', 'KIA', 'PROFILE', 29, NULL, 133, 55, 52, 14, 58, 139, 2, NULL, 12, 5, 0, 0),
            (38, 64021, 2009, 'REGULAR', 'KBO1', 'KIA', 'MANUAL_RECALC', 29, 444, 133, 55, 52, 11, 48, 139, 2, 627, 1, 2, 0, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert _count(url, "SELECT innings_outs FROM player_season_pitching WHERE player_id=64021 AND season=2008") == 226
    assert _count(url, "SELECT losses FROM player_season_pitching WHERE player_id=64021 AND season=2008") == 5
    assert _count(url, "SELECT innings_outs FROM player_season_pitching WHERE player_id=64021 AND season=2009") == 444
    assert _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2009") == 12
    assert _count(url, "SELECT losses FROM player_season_pitching WHERE player_id=64021 AND season=2009") == 5
    # The 2024 pair keeps its modern innings and inherits the official decision line.
    assert _count(url, "SELECT innings_outs FROM player_season_pitching WHERE player_id=64021 AND season=2024") == 100
    assert _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2024") == 6
    assert _count(url, "SELECT losses FROM player_season_pitching WHERE player_id=64021 AND season=2024") == 11


def test_official_win_loss_survives_a_nonzero_modern_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            """
            INSERT INTO player_season_pitching VALUES
            (39, 1784, 2017, 'REGULAR', 'KBO1', 'KIA', 'PROFILE', 31, NULL, 209, 88, 74, 17, 45, 158, 0, NULL, 20, 6, 0, 0),
            (40, 64021, 2017, 'REGULAR', 'KBO1', 'KIA', 'MANUAL_RECALC', 34, 613, 215, 90, 76, 2, 5, 171, 0, 852, 17, 7, 1, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert _count(url, "SELECT wins FROM player_season_pitching WHERE player_id=64021 AND season=2017") == 20
    assert _count(url, "SELECT losses FROM player_season_pitching WHERE player_id=64021 AND season=2017") == 6


def test_a_full_legacy_profile_beats_a_modern_fragment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            (
                "INSERT INTO player_game_pitching (id, player_id, game_id, innings_outs) "
                "VALUES (20, 64021, '20110101LTHH0', 12)"
            ),
            """
            INSERT INTO player_season_pitching VALUES
            (41, 1784, 2011, 'REGULAR', 'KBO1', 'LT', 'PROFILE', 24, 173, 0, 0, 0, 0, 0, 0, 0, NULL, 1, 4, 0, 0),
            (42, 64021, 2011, 'REGULAR', 'KBO1', 'LT', 'AGGREGATED', 2, 12, 0, 0, 0, 0, 0, 0, 0, NULL, 1, 4, 0, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert _count(url, "SELECT innings_outs FROM player_season_pitching WHERE player_id=64021 AND season=2011") == 173


def test_a_game_row_decision_snapshot_is_not_copied(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(
        tmp_path,
        extra_sql=(
            """
            INSERT INTO player_game_pitching
            (id, player_id, game_id, innings_outs, wins, losses) VALUES
            (17, 1784, '20250102LTHH0', 10, 9, 6),
            (18, 64021, '20250102LTHH0', 10, 0, 0)
            """,
        ),
    )
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    assert merge_main(["--database-url", url, "--legacy-id", "1784", "--modern-id", "64021", "--apply"]) == 0
    assert _count(url, "SELECT wins FROM player_game_pitching WHERE player_id=64021 AND game_id='20250102LTHH0'") == 0
    assert _count(url, "SELECT losses FROM player_game_pitching WHERE player_id=64021 AND game_id='20250102LTHH0'") == 0


def test_json_collision_values_are_bound_with_their_type(tmp_path: Path) -> None:
    from scripts.maintenance.merge_player_identity import TableSpec, _apply_collision

    url = _merge_db(tmp_path)
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE json_probe (id INTEGER PRIMARY KEY, extra_stats JSON, wins INTEGER)"))
        conn.execute(text("INSERT INTO json_probe VALUES (1, NULL, 0)"))
        _apply_collision(
            conn,
            TableSpec("json_probe", "player_id", ()),
            1,
            [("extra_stats", None, {"CG": "1"}), ("wins", 0, 16)],
        )
    with engine.connect() as conn:
        stored, wins = conn.execute(text("SELECT extra_stats, wins FROM json_probe WHERE id=1")).one()
    assert json.loads(stored) == {"CG": "1"}
    assert wins == 16


def test_apply_uses_the_same_plan_as_the_dry_run(tmp_path: Path) -> None:
    from scripts.maintenance.merge_player_identity import TABLE_SPECS, _execute

    url = _merge_db(
        tmp_path,
        extra_sql=(
            "UPDATE player_season_pitching SET walks_allowed=60 WHERE id=21",
            (
                "INSERT INTO player_game_pitching (id, player_id, game_id, walks_allowed) "
                "VALUES (19, 1784, '20240102LTHH0', 20)"
            ),
        ),
    )
    engine = create_engine(url)
    with engine.connect() as conn:
        dry = _execute(conn, TABLE_SPECS, 1784, 64021, apply=False, set_position=None, set_team=None)
    with engine.begin() as conn:
        applied = _execute(conn, TABLE_SPECS, 1784, 64021, apply=True, set_position=None, set_team=None)
    dry_season = [update for update in dry["modern_updates"] if update[0] == "player_season_pitching"]
    applied_season = [update for update in applied["modern_updates"] if update[0] == "player_season_pitching"]
    assert applied_season == dry_season
    assert (
        _count(url, "SELECT count(*) FROM player_game_pitching WHERE player_id=64021 AND game_id='20240102LTHH0'") == 1
    )


def test_second_apply_is_a_noop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = _merge_db(tmp_path)
    monkeypatch.setenv("KBO_ALLOW_PLAYER_MERGE", "1")
    args = [
        "--database-url",
        url,
        "--legacy-id",
        "1784",
        "--modern-id",
        "64021",
        "--apply",
        "--output-dir",
        str(tmp_path / "b"),
    ]
    assert merge_main(args) == 0
    assert merge_main(args) == 0
    assert _count(url, "SELECT count(*) FROM player_basic") == 1


def test_same_id_is_rejected(tmp_path: Path) -> None:
    url = _merge_db(tmp_path)
    with pytest.raises(SystemExit) as excinfo:
        merge_main(["--database-url", url, "--legacy-id", "64021", "--modern-id", "64021"])
    assert excinfo.value.code == 2


class TestChoicePolicy:
    """The per-column policy is the whole safety argument, so pin each branch."""

    def test_null_modern_takes_legacy(self) -> None:
        assert choose_collision_value("t", "c", 5, None, sums={}, legacy_partial=False) == 5

    def test_null_legacy_keeps_modern(self) -> None:
        assert choose_collision_value("t", "c", None, 5, sums={}, legacy_partial=False) == 5

    def test_zero_decision_takes_nonzero_legacy(self) -> None:
        assert choose_collision_value("t", "wins", 9, 0, sums={}, legacy_partial=False) == 9

    def test_nonzero_decision_keeps_modern(self) -> None:
        assert choose_collision_value("t", "wins", 9, 2, sums={}, legacy_partial=False) == 2

    def test_game_sum_match_wins_over_legacy(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching", "walks_allowed", 50, 20, sums={"walks_allowed": 20}, legacy_partial=False
            )
            == 20
        )

    def test_legacy_matching_game_sum_wins(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching", "walks_allowed", 20, 50, sums={"walks_allowed": 20}, legacy_partial=False
            )
            == 20
        )

    def test_partial_legacy_does_not_overwrite(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching", "walks_allowed", 30, 10, sums={"walks_allowed": 0}, legacy_partial=True
            )
            == 10
        )

    def test_default_prefers_legacy_for_full_snapshot(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching", "walks_allowed", 30, 10, sums={"walks_allowed": 0}, legacy_partial=False
            )
            == 30
        )

    def test_alternate_store_is_evidence_only_without_legacy_innings(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching",
                "walks_allowed",
                48,
                33,
                sums={"walks_allowed": 10},
                sums_alt={"walks_allowed": 33},
                legacy_partial=False,
                legacy_innings=None,
            )
            == 33
        )
        assert (
            choose_collision_value(
                "player_season_pitching",
                "walks_allowed",
                48,
                33,
                sums={"walks_allowed": 10},
                sums_alt={"walks_allowed": 33},
                legacy_partial=False,
                legacy_innings=100,
            )
            == 48
        )

    def test_a_cumulative_modern_row_yields_to_the_official_profile(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching", "wins", 10, 99, sums={}, legacy_partial=True, modern_suspect=True
            )
            == 10
        )

    def test_a_game_row_cannot_inherit_a_season_snapshot(self) -> None:
        assert choose_collision_value("player_game_pitching", "wins", 9, 0, sums={}, legacy_partial=False) == 0

    def test_an_incomplete_modern_decision_line_yields_to_the_official_one(self) -> None:
        assert choose_decision_pair(0, 5, 0, 2) == (0, 5)
        assert choose_decision_pair(12, 5, 1, 2) == (12, 5)
        assert choose_decision_pair(6, 11, 0, 0) == (6, 11)

    def test_the_official_profile_wins_even_when_modern_is_nonzero(self) -> None:
        assert choose_decision_pair(20, 6, 17, 7) == (20, 6)
        assert choose_decision_pair(16, 8, 16, 7) == (16, 8)
        assert choose_decision_pair(15, 6, 13, 6) == (15, 6)

    def test_a_partial_legacy_snapshot_does_not_overwrite_modern(self) -> None:
        assert choose_decision_pair(0, 0, 3, 6, legacy_partial=True) == (3, 6)
        assert choose_decision_pair(3, 8, 10, 11, legacy_partial=True) == (10, 11)

    def test_an_empty_legacy_line_keeps_modern(self) -> None:
        assert choose_decision_pair(0, 0, 5, 5) == (5, 5)

    def test_a_modern_match_is_not_credible_when_the_games_are_a_subset(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching",
                "innings_outs",
                173,
                12,
                sums={"innings_outs": 12},
                legacy_partial=False,
                legacy_innings=173,
            )
            == 173
        )
        assert (
            choose_collision_value(
                "player_season_pitching",
                "innings_outs",
                173,
                12,
                sums={"innings_outs": 12},
                legacy_partial=False,
                legacy_innings=None,
            )
            == 12
        )

    def test_impossible_season_saves_are_not_imported(self) -> None:
        assert choose_collision_value("player_season_pitching", "saves", 64, 0, sums={}, legacy_partial=False) == 0
        assert choose_collision_value("player_season_pitching", "saves", 40, 0, sums={}, legacy_partial=False) == 40
        assert choose_collision_value("player_season_pitching", "saves", 40, 64, sums={}, legacy_partial=False) == 40

    def test_games_matching_the_game_count_keeps_modern(self) -> None:
        assert (
            choose_collision_value(
                "player_season_pitching",
                "games",
                28,
                29,
                sums={"games": 29},
                sums_alt={"games": 29},
                legacy_partial=False,
                legacy_innings=None,
            )
            == 29
        )


def test_specs_do_not_touch_rag_chunks() -> None:
    from scripts.maintenance import merge_player_identity

    assert all(spec.table != "rag_chunks" for spec in merge_player_identity.TABLE_SPECS)
