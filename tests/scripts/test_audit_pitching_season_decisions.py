"""Tests for the read-only pitching-decision audit (Track A dry run)."""

from __future__ import annotations

from sqlalchemy import create_engine, text

from scripts.maintenance.audit_pitching_season_decisions import (
    CLASS_DECISION,
    CLASS_DECISION_REVIEW,
    CLASS_SNAPSHOT_REVIEW,
    CLASS_UNVERIFIED,
    build_report,
    classify,
)


def _classify(**overrides):
    base = {
        "game_rows": 60,
        "decision_counts": (10, 2, 25, 0),
        "snapshot_maxima": (10, 2, 25, 0),
        "snapshot_monotonic": True,
        "season_decision_coverage": 0.35,
        "multiple_stored_rows": False,
    }
    base.update(overrides)
    return classify(**base)


def test_decision_counts_agreeing_with_snapshots_are_recomputable() -> None:
    classification, proposed, _ = _classify()
    assert classification == CLASS_DECISION
    assert proposed == (10, 2, 25, 0)


def test_decision_counts_disagreeing_with_snapshots_need_review() -> None:
    classification, proposed, _ = _classify(snapshot_maxima=(9, 2, 25, 0))
    assert classification == CLASS_DECISION_REVIEW
    assert proposed == (10, 2, 25, 0)


def test_multiple_stored_rows_need_review_even_when_derivations_agree() -> None:
    classification, _, _ = _classify(multiple_stored_rows=True)
    assert classification == CLASS_DECISION_REVIEW


def test_unpopulated_decision_season_falls_back_to_monotonic_snapshots() -> None:
    classification, proposed, _ = _classify(
        decision_counts=(0, 0, 0, 0),
        snapshot_maxima=(10, 2, 25, 0),
        season_decision_coverage=0.0,
    )
    assert classification == CLASS_SNAPSHOT_REVIEW
    assert proposed == (10, 2, 25, 0)


def test_unpopulated_decision_season_with_drifting_snapshots_is_unverified() -> None:
    classification, proposed, _ = _classify(
        decision_counts=(0, 0, 0, 0),
        snapshot_maxima=(10, 2, 25, 0),
        snapshot_monotonic=False,
        season_decision_coverage=0.0,
    )
    assert classification == CLASS_UNVERIFIED
    assert proposed is None


def test_no_game_rows_is_unverified() -> None:
    classification, proposed, _ = _classify(game_rows=0, decision_counts=None, snapshot_maxima=None)
    assert classification == CLASS_UNVERIFIED
    assert proposed is None


def _create_schema(conn) -> None:
    conn.execute(
        text(
            """
            CREATE TABLE kbo_seasons (
                season_id INTEGER PRIMARY KEY,
                season_year INTEGER,
                league_type_name TEXT
            )
            """,
        ),
    )
    conn.execute(text("CREATE TABLE game (game_id TEXT PRIMARY KEY, season_id INTEGER)"))
    conn.execute(
        text(
            """
            CREATE TABLE game_pitching_stats (
                game_id TEXT,
                player_id INTEGER,
                team_code TEXT,
                decision TEXT,
                is_starting INTEGER,
                wins INTEGER,
                losses INTEGER,
                saves INTEGER,
                holds INTEGER
            )
            """,
        ),
    )
    conn.execute(
        text(
            """
            CREATE TABLE player_season_pitching (
                id INTEGER PRIMARY KEY,
                player_id INTEGER,
                season INTEGER,
                league TEXT,
                source TEXT,
                team_code TEXT,
                canonical_team_code TEXT,
                games INTEGER,
                games_started INTEGER,
                wins INTEGER,
                losses INTEGER,
                saves INTEGER,
                holds INTEGER
            )
            """,
        ),
    )
    conn.execute(text("INSERT INTO kbo_seasons VALUES (202400, 2024, '정규시즌'), (202500, 2025, '정규시즌')"))


def _add_game(
    conn, game_id: str, season_id: int, pid: int, *, decision, wins, losses, saves, holds, starting=0
) -> None:
    conn.execute(text("INSERT INTO game VALUES (:g, :s)"), {"g": game_id, "s": season_id})
    conn.execute(
        text(
            """
            INSERT INTO game_pitching_stats
                (game_id, player_id, team_code, decision, is_starting, wins, losses, saves, holds)
            VALUES (:g, :p, 'KT', :d, :st, :w, :l, :sv, :h)
            """,
        ),
        {"g": game_id, "p": pid, "d": decision, "st": starting, "w": wins, "l": losses, "sv": saves, "h": holds},
    )


def test_build_report_classifies_stored_rows_and_skips_healthy_ones() -> None:
    """2024 row: decision column absent -> snapshot path. 2025 row: decision path. Healthy row: absent."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        _create_schema(conn)
        # 2024 closer (production shape): decisions never recorded, snapshots climb.
        _add_game(conn, "20240401KTXX0", 202400, 52060, decision=None, wins=0, losses=0, saves=0, holds=0)
        _add_game(conn, "20240402KTXX0", 202400, 52060, decision=None, wins=1, losses=0, saves=1, holds=0)
        _add_game(conn, "20240403KTXX0", 202400, 52060, decision=None, wins=1, losses=1, saves=1, holds=0)
        # 2025 reliever with decisions recorded and snapshots agreeing.
        _add_game(conn, "20250401KTXX0", 202500, 30001, decision="W", wins=1, losses=0, saves=0, holds=0)
        _add_game(conn, "20250402KTXX0", 202500, 30001, decision=None, wins=1, losses=0, saves=0, holds=0)
        _add_game(conn, "20250403KTXX0", 202500, 30001, decision="S", wins=1, losses=0, saves=1, holds=0)
        # 2025 filler so the season's decision coverage clears the floor.
        for index in range(3):
            _add_game(
                conn,
                f"2025041{index}KTXX0",
                202500,
                30002,
                decision="W" if index == 0 else None,
                wins=1,
                losses=0,
                saves=0,
                holds=0,
            )
        conn.execute(
            text(
                """
                INSERT INTO player_season_pitching
                    (id, player_id, season, league, source, team_code, canonical_team_code,
                     games, games_started, wins, losses, saves, holds)
                VALUES
                    (1, 52060, 2024, 'REGULAR', 'AGGREGATED', 'KT', 'KT', 66, 0, 377, 127, 761, 0),
                    (2, 30001, 2025, 'REGULAR', 'MANUAL_RECALC', 'KT', 'KT', 3, 0, 40, 1, 0, 1),
                    (3, 30002, 2025, 'REGULAR', 'CRAWLER', 'KT', 'KT', 3, 0, 1, 0, 0, 0)
                """,
            ),
        )

        report = build_report(conn)

    by_player = {row["player_id"]: row for row in report}
    assert set(by_player) == {52060, 30001}
    assert by_player[52060]["classification"] == CLASS_SNAPSHOT_REVIEW
    assert (
        by_player[52060]["proposed_wins"],
        by_player[52060]["proposed_losses"],
        by_player[52060]["proposed_saves"],
        by_player[52060]["proposed_holds"],
    ) == (1, 1, 1, 0)
    assert by_player[30001]["classification"] == CLASS_DECISION
    assert (
        by_player[30001]["proposed_wins"],
        by_player[30001]["proposed_losses"],
        by_player[30001]["proposed_saves"],
        by_player[30001]["proposed_holds"],
    ) == (1, 0, 1, 0)
