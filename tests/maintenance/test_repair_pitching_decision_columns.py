"""Contracts for the pitching decision snapshot repair."""

from __future__ import annotations

from scripts.maintenance.repair_pitching_decision_columns import (
    decision_values,
    plan_game_rows,
    plan_season_rows,
)


def test_decision_values_map_one_appearance() -> None:
    assert decision_values("W") == {"wins": 1, "losses": 0, "saves": 0, "holds": 0}
    assert decision_values("L") == {"wins": 0, "losses": 1, "saves": 0, "holds": 0}
    assert decision_values("S") == {"wins": 0, "losses": 0, "saves": 1, "holds": 0}
    assert decision_values("H") == {"wins": 0, "losses": 0, "saves": 0, "holds": 1}
    assert decision_values(None) == {"wins": None, "losses": None, "saves": None, "holds": None}


def test_plan_game_rows_replaces_the_snapshot() -> None:
    rows = [
        {"id": 1, "decision": "W", "wins": 9, "losses": 6, "saves": 0, "holds": 0},
        {"id": 2, "decision": None, "wins": 0, "losses": 1, "saves": 0, "holds": 0},
        {"id": 3, "decision": "H", "wins": 0, "losses": 0, "saves": 0, "holds": 0},
    ]
    plans = plan_game_rows(rows)
    assert dict(plans[0][1]) == {"wins": 1, "losses": 0}
    assert dict(plans[1][1]) == {"wins": None, "losses": None, "saves": None, "holds": None}
    assert dict(plans[2][1]) == {"holds": 1}


def test_plan_season_rows_counts_decisions_for_wins_and_losses() -> None:
    game_rows = [
        {"game_id": "20200501AAAA0", "decision": "W"},
        {"game_id": "20200502AAAA0", "decision": "W"},
        {"game_id": "20200503AAAA0", "decision": "L"},
        {"game_id": "20200504AAAA0", "decision": None},
        {"game_id": "20190501AAAA0", "decision": "S"},
    ]
    season_rows = [
        {"id": 1, "season": 2020, "wins": 2, "losses": 3, "saves": 5, "holds": 10},
        {"id": 2, "season": 2019, "wins": 0, "losses": 0, "saves": 0, "holds": 0},
    ]
    plans = {row["id"]: updates for row, updates in plan_season_rows(season_rows, game_rows)}
    assert plans[1] == {"losses": 1}
    assert 2 not in plans
