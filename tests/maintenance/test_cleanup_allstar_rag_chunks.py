"""Contracts for the all-star RAG chunk cleanup (pure logic, no database)."""

from __future__ import annotations

import csv
from pathlib import Path

from scripts.maintenance.cleanup_allstar_rag_chunks import lifecycle_path, placeholder_ids_from_plan
from src.services.rag_index_lifecycle import can_transition


class TestLifecyclePath:
    """The path is derived from the lifecycle contract, never copied."""

    def test_active_walks_through_delete_pending(self) -> None:
        assert lifecycle_path("ACTIVE") == ["DELETE_PENDING", "DELETED"]

    def test_delete_pending_goes_straight_to_deleted(self) -> None:
        assert lifecycle_path("DELETE_PENDING") == ["DELETED"]

    def test_a_terminal_status_has_no_path(self) -> None:
        assert lifecycle_path("DELETED") == []
        assert lifecycle_path("PURGED") == []

    def test_every_step_is_allowed(self) -> None:
        path = lifecycle_path("INDEXED")
        assert path[-1] == "DELETED"
        current = "INDEXED"
        for target in path:
            assert can_transition(current, target)
            current = target

    def test_an_unknown_status_has_no_path(self) -> None:
        assert lifecycle_path("NOT_A_STATUS") == []


class TestPlaceholderIds:
    """The ids come from the audit plan, not from a hardcoded list."""

    def test_reads_only_the_b1_rows(self, tmp_path: Path) -> None:
        path = tmp_path / "plan.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["unit", "source_table", "row_id", "player_id"])
            writer.writerow(["B1", "player_season_batting", "1", "900818"])
            writer.writerow(["B1", "player_season_pitching", "2", "900818"])
            writer.writerow(["B1", "player_season_batting", "3", "900972"])
            writer.writerow(["B2", "player_season_batting", "4", "51417"])
        assert placeholder_ids_from_plan(path) == [900818, 900972]

    def test_a_missing_plan_means_no_ids(self, tmp_path: Path) -> None:
        assert placeholder_ids_from_plan(tmp_path / "absent.csv") == []
