"""Contracts for the all-star derived-row cleanup (pure logic, no database)."""

from __future__ import annotations

import csv
from pathlib import Path

from scripts.maintenance.cleanup_allstar_derived_rows import (
    matchup_predicate,
    placeholder_ids_from_plan,
    team_code_columns,
)


class TestTeamCodeColumns:
    """Only team-code columns are matched, never a name or a season."""

    def test_detects_the_team_code_columns_in_order(self) -> None:
        columns = ["id", "season_year", "team_code", "team_name", "opponent_team_code"]
        assert team_code_columns(columns) == ["team_code", "opponent_team_code"]

    def test_a_table_without_team_codes_matches_nothing(self) -> None:
        assert team_code_columns(["id", "player_id", "value"]) == []
        assert matchup_predicate(["id", "player_id"]) == "FALSE"


class TestMatchupPredicate:
    """The predicate matches the pseudo teams in any team-code column."""

    def test_matches_every_team_column(self) -> None:
        predicate = matchup_predicate(["id", "team_code", "opponent_team_code"])
        assert predicate == "team_code IN ('EA', 'WE') OR opponent_team_code IN ('EA', 'WE')"

    def test_one_column_needs_no_disjunction(self) -> None:
        assert matchup_predicate(["id", "team_code"]) == "team_code IN ('EA', 'WE')"


class TestPlaceholderIds:
    """The placeholder ids are the B1 identities of the audit plan."""

    def test_reads_only_b1(self, tmp_path: Path) -> None:
        path = tmp_path / "plan.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["unit", "player_id"])
            writer.writerow(["B1", "900818"])
            writer.writerow(["B1", "900818"])
            writer.writerow(["B2", "51417"])
        assert placeholder_ids_from_plan(path) == [900818]

    def test_missing_plan(self, tmp_path: Path) -> None:
        assert placeholder_ids_from_plan(tmp_path / "absent.csv") == []
