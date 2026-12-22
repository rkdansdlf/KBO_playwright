"""Contracts for the Stage B all-star cleanup tool (pure logic, no database)."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from scripts.maintenance.apply_allstar_stage_b import (
    HOLD,
    NOOP,
    SUBTRACT,
    build_row_plan,
    decide_column,
    load_plan,
    recalculate_ratios,
)

BATTING_ROW = {
    "id": 1,
    "player_id": 10,
    "season": 2020,
    "team_code": "LG",
    "games": 10,
    "plate_appearances": 40,
    "at_bats": 35,
    "runs": 5,
    "hits": 12,
    "doubles": 2,
    "triples": 0,
    "home_runs": 1,
    "rbi": 6,
    "walks": 4,
    "intentional_walks": 0,
    "hbp": 0,
    "strikeouts": 8,
    "stolen_bases": 0,
    "caught_stealing": 0,
    "sacrifice_hits": 0,
    "sacrifice_flies": 1,
    "gdp": 1,
    "avg": 0.343,
    "obp": 0.4,
    "slg": 0.486,
    "ops": 0.886,
    "iso": 0.143,
    "babip": 0.407,
}
BATTING_ASG = {
    "games": 1,
    "plate_appearances": 4,
    "at_bats": 4,
    "runs": 1,
    "hits": 2,
    "doubles": 1,
    "home_runs": 0,
    "rbi": 1,
    "walks": 0,
    "strikeouts": 1,
    "sacrifice_flies": 0,
    "gdp": 0,
}

PITCHING_ROW = {
    "id": 2,
    "player_id": 20,
    "season": 2021,
    "team_code": "SSG",
    "games": 20,
    "games_started": 10,
    "wins": 5,
    "losses": 3,
    "saves": 1,
    "holds": 2,
    "innings_outs": 180,
    "innings_pitched": 60.0,
    "hits_allowed": 50,
    "runs_allowed": 25,
    "earned_runs": 20,
    "home_runs_allowed": 4,
    "walks_allowed": 15,
    "hit_batters": 2,
    "wild_pitches": 1,
    "balks": 0,
    "tbf": 250,
    "strikeouts": 55,
    "era": 3.0,
    "whip": 1.08,
    "k_per_nine": 8.25,
    "bb_per_nine": 2.25,
    "kbb": 3.67,
    "fip": 3.2,
}
PITCHING_ASG = {
    "games": 1,
    "games_started": 0,
    "wins": 0,
    "losses": 0,
    "saves": 0,
    "holds": 0,
    "innings_outs": 3,
    "hits_allowed": 1,
    "runs_allowed": 0,
    "earned_runs": 0,
    "home_runs_allowed": 0,
    "walks_allowed": 0,
    "hit_batters": 0,
    "wild_pitches": 0,
    "balks": 0,
    "tbf": 3,
    "strikeouts": 1,
}


class TestDecideColumn:
    """One column at a time: only regular+allstar is written."""

    def test_regular_plus_allstar_is_subtracted(self) -> None:
        decision = decide_column("hits", 10, 8, 2)
        assert decision.action == SUBTRACT
        assert decision.new_value == 8

    def test_stored_equal_to_regular_is_a_noop(self) -> None:
        decision = decide_column("hits", 8, 8, 2)
        assert decision.action == NOOP
        assert decision.new_value == 8

    def test_anything_else_is_held(self) -> None:
        decision = decide_column("hits", 9, 8, 2)
        assert decision.action == HOLD
        assert "neither" in decision.reason

    def test_a_null_stored_value_is_held(self) -> None:
        decision = decide_column("hits", None, 8, 2)
        assert decision.action == HOLD

    @pytest.mark.parametrize("column", ["wins", "losses", "saves", "holds"])
    def test_decision_columns_are_never_subtracted(self, column: str) -> None:
        decision = decide_column(column, 10, 8, 2)
        assert decision.action == HOLD
        assert "snapshot" in decision.reason


class TestBuildRowPlan:
    """The row plan joins the column decisions, the ratios, and the derived values."""

    def test_batting_subtracts_and_recomputes_ratios(self) -> None:
        regular = {column: BATTING_ROW[column] - BATTING_ASG.get(column, 0) for column in BATTING_ASG}
        plan = build_row_plan(
            unit="B2",
            table="player_season_batting",
            stored=BATTING_ROW,
            regular=regular,
            allstar=BATTING_ASG,
            existing_columns=set(BATTING_ROW),
        )
        updates = plan.updates
        assert updates["hits"] == 10
        assert updates["games"] == 9
        assert updates["avg"] == round(10 / 31, 3)
        assert plan.holds == {}

    def test_ratios_are_not_touched_when_no_count_changes(self) -> None:
        regular = {column: BATTING_ROW[column] for column in BATTING_ASG}
        plan = build_row_plan(
            unit="B2",
            table="player_season_batting",
            stored=BATTING_ROW,
            regular=regular,
            allstar=BATTING_ASG,
            existing_columns=set(BATTING_ROW),
        )
        assert plan.updates == {}

    def test_pitching_holds_the_snapshot_columns_and_recomputes_the_rest(self) -> None:
        regular = {column: PITCHING_ROW[column] - PITCHING_ASG.get(column, 0) for column in PITCHING_ASG}
        plan = build_row_plan(
            unit="B3",
            table="player_season_pitching",
            stored=PITCHING_ROW,
            regular=regular,
            allstar=PITCHING_ASG,
            existing_columns=set(PITCHING_ROW),
        )
        assert plan.updates["innings_outs"] == 177
        assert plan.updates["strikeouts"] == 54
        assert plan.updates["innings_pitched"] == 59.0
        assert "wins" in plan.holds
        assert plan.updates["era"] == round((20 / (177 / 3)) * 9, 2)

    def test_a_held_column_is_never_in_the_updates(self) -> None:
        regular = {"hits": 10, "home_runs": 3}
        plan = build_row_plan(
            unit="B2",
            table="player_season_batting",
            stored={**BATTING_ROW, "home_runs": 7},
            regular=regular,
            allstar={"hits": 2, "home_runs": 2},
            existing_columns=set(BATTING_ROW),
        )
        assert plan.updates.get("hits") == 10
        assert "home_runs" not in plan.updates
        assert "home_runs" in plan.holds

    def test_a_ratio_inconsistent_with_its_own_counts_is_held(self) -> None:
        inconsistent = {**PITCHING_ROW, "walks_allowed": 84}
        regular = {column: inconsistent[column] - PITCHING_ASG.get(column, 0) for column in PITCHING_ASG}
        plan = build_row_plan(
            unit="B3",
            table="player_season_pitching",
            stored=inconsistent,
            regular=regular,
            allstar=PITCHING_ASG,
            existing_columns=set(PITCHING_ROW),
        )
        assert "whip" in plan.ratio_holds
        assert "whip" not in plan.ratio_updates
        assert "era" in plan.ratio_updates

    def test_ratio_columns_absent_from_the_table_are_skipped(self) -> None:
        regular = {column: BATTING_ROW[column] - BATTING_ASG.get(column, 0) for column in BATTING_ASG}
        plan = build_row_plan(
            unit="B2",
            table="player_season_batting",
            stored=BATTING_ROW,
            regular=regular,
            allstar=BATTING_ASG,
            existing_columns={
                "id",
                "player_id",
                "season",
                "team_code",
                "games",
                "plate_appearances",
                "at_bats",
                "hits",
            },
        )
        assert plan.ratio_updates == {}


class TestRecalculateRatios:
    """The calculators own the formulas; the tool only feeds corrected counts."""

    def test_batting_returns_only_its_ratio_columns(self) -> None:
        ratios = recalculate_ratios("player_season_batting", BATTING_ROW)
        assert set(ratios) == {"avg", "obp", "slg", "ops", "iso", "babip"}

    def test_pitching_returns_only_its_ratio_columns(self) -> None:
        ratios = recalculate_ratios("player_season_pitching", PITCHING_ROW)
        assert set(ratios) == {"era", "whip", "k_per_nine", "bb_per_nine", "kbb", "fip"}

    def test_zero_denominators_do_not_raise(self) -> None:
        ratios = recalculate_ratios("player_season_pitching", {"innings_outs": 0, "walks_allowed": 0})
        assert ratios["era"] == 0.0


class TestLoadPlan:
    """The plan CSV is the approved scope list."""

    def test_a_stale_b1_plan_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from scripts.maintenance import apply_allstar_stage_b as tool

        def fake_rows(_conn: object, table: str, ids: list[int]) -> list[dict[str, object]]:
            if table != "player_season_pitching" or not ids:
                return []
            return [{"id": ids[0], "player_id": 51454, "team_code": None}]

        monkeypatch.setattr(tool, "_fetch_rows", fake_rows)
        entries = [{"unit": "B1", "source_table": "player_season_pitching", "row_id": "475722", "player_id": "900972"}]
        with pytest.raises(RuntimeError, match="stale"):
            tool._unit_rows(conn=None, unit="B1", entries=entries)

    def test_groups_rows_by_unit(self, tmp_path: Path) -> None:
        path = tmp_path / "plan.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["unit", "source_table", "row_id"])
            writer.writerow(["B2", "player_season_batting", "1"])
            writer.writerow(["B1", "player_season_pitching", "2"])
            writer.writerow(["B2", "player_season_batting", "3"])
        grouped = load_plan(path)
        assert [row["row_id"] for row in grouped["B2"]] == ["1", "3"]
        assert [row["row_id"] for row in grouped["B1"]] == ["2"]
