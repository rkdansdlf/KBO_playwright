"""Regression tests for the pseudo-player matcher's classification."""

from __future__ import annotations

from scripts.maintenance.audit_pseudo_players import (
    AMBIGUOUS,
    NO_COUNTERPART,
    NO_GAME_REFS,
    NO_OVERLAP,
    PARTIAL_OVERLAP,
    UNIQUE_OVERLAP,
    PseudoRow,
    classify,
    summarize,
)


class TestClassify:
    def test_no_games_is_not_decidable(self) -> None:
        assert classify(set(), {10: {"g1"}}) == (NO_GAME_REFS, {})

    def test_no_same_name_candidate(self) -> None:
        assert classify({"g1"}, {}) == (NO_COUNTERPART, {})

    def test_candidate_that_shares_no_game(self) -> None:
        assert classify({"g1"}, {10: {"g2"}}) == (NO_OVERLAP, {})

    def test_one_candidate_explaining_every_game_is_decided(self) -> None:
        verdict, shared = classify({"g1", "g2"}, {10: {"g1", "g2", "g3"}})

        assert verdict == UNIQUE_OVERLAP
        assert shared == {10: 2}

    def test_one_candidate_explaining_part_of_the_games_needs_review(self) -> None:
        """One shared game out of many is a hint, not proof."""
        verdict, shared = classify({"g1", "g2", "g3"}, {10: {"g1"}})

        assert verdict == PARTIAL_OVERLAP
        assert shared == {10: 1}

    def test_two_candidates_sharing_games_stay_ambiguous(self) -> None:
        verdict, shared = classify({"g1", "g2"}, {10: {"g1"}, 20: {"g2"}})

        assert verdict == AMBIGUOUS
        assert shared == {10: 1, 20: 1}


class TestSummarize:
    def test_counts_verdicts(self) -> None:
        rows = [
            PseudoRow(1, 900001, "김", None, verdict=UNIQUE_OVERLAP),
            PseudoRow(2, 900002, "김", None, verdict=UNIQUE_OVERLAP),
            PseudoRow(3, 900003, "이", None, verdict=NO_COUNTERPART),
        ]

        assert summarize(rows) == {UNIQUE_OVERLAP: 2, NO_COUNTERPART: 1}
