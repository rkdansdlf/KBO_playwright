"""Contracts for the reviewed single-pair player identity merge (2026-12-14).

The batch merge tool refuses collision pairs whole; this tool is the reviewed
path for one pair whose identity is proven and whose colliding rows must have
their values preserved instead of dropped.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from scripts.maintenance.merge_player_identity import choose_collision_value
from scripts.maintenance.merge_player_identity import main as merge_main


def _merge_db(tmp_path: Path) -> str:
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
                "CREATE TABLE game_pitching_stats (id INTEGER PRIMARY KEY, player_id INTEGER, game_id TEXT, appearance_seq INTEGER)"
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
                "CREATE TABLE player_season_batting (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, league TEXT, level TEXT)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE player_season_pitching (id INTEGER PRIMARY KEY, player_id INTEGER, season INTEGER, "
                "league TEXT, level TEXT, source TEXT, games INTEGER, innings_outs INTEGER, hits_allowed INTEGER, "
                "runs_allowed INTEGER, earned_runs INTEGER, home_runs_allowed INTEGER, walks_allowed INTEGER, "
                "strikeouts INTEGER, hit_batters INTEGER, tbf INTEGER, wins INTEGER, losses INTEGER, "
                "saves INTEGER, holds INTEGER)"
            )
        )
        conn.execute(text("CREATE TABLE game_lineups (id INTEGER PRIMARY KEY, player_id INTEGER)"))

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
                "(20, 1784, 2024, 'REGULAR', 'KBO1', 'PROFILE', 30, 100, 0, 0, 0, 0, 40, 0, 0, NULL, 6, 11, 0, 0), "
                "(21, 64021, 2024, 'REGULAR', 'KBO1', 'AGGREGATED', 30, 100, 0, 0, 0, 0, 10, 0, 0, NULL, 0, 0, 0, 0), "
                "(22, 1784, 2023, 'REGULAR', 'KBO1', 'PROFILE', 27, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 8, 5, 0, 0), "
                "(23, 64021, 2023, 'REGULAR', 'KBO1', 'AGGREGATED', 28, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 0, 0, 0, 0), "
                "(24, 1784, 2022, 'REGULAR', 'KBO1', 'PROFILE', 14, 50, 0, 0, 0, 0, 30, 0, 0, NULL, 3, 8, 0, 0), "
                "(25, 64021, 2022, 'REGULAR', 'KBO1', 'AGGREGATED', 29, 100, 0, 0, 0, 0, 0, 0, 0, NULL, 10, 11, 0, 0)"
            )
        )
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


def test_specs_do_not_touch_rag_chunks() -> None:
    from scripts.maintenance import merge_player_identity

    assert all(spec.table != "rag_chunks" for spec in merge_player_identity.TABLE_SPECS)
