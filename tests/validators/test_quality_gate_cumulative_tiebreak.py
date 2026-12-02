"""Determinism contract for ``QualityGate._cumulative_map``.

The season/cumulative tables allow several rows per player-season because
``team_code`` is part of the unique key.  A traded player has two real rows, a
crawled row can be stored under a legacy franchise code next to its canonical
twin, and an all-star pseudo team (``EA``/``WE``) can end up with a full-season
row that no game backs.

``_cumulative_map`` collapses those rows to one per player before the
transactional comparison, so the row it keeps decides whether the gate passes.
It used to break ties by whatever order the database returned, which meant a
``VACUUM`` could flip the gate with no data change.  These tests pin the
ordering rules instead of the scan order.
"""

from __future__ import annotations

import pytest

from src.validators.quality_gate import QualityGate


class CumulativeRow:
    """Stand-in for a SQLAlchemy ``Row`` returned by the cumulative select."""

    def __init__(
        self,
        *,
        row_id: int,
        player_id: int,
        source: str,
        canonical_team_code: str | None = None,
        team_code: str | None = None,
        innings_outs: int | None = None,
        plate_appearances: int | None = None,
    ) -> None:
        self.id = row_id
        self.player_id = player_id
        self.source = source
        self.canonical_team_code = canonical_team_code
        self.team_code = team_code
        self.innings_outs = innings_outs
        self.plate_appearances = plate_appearances

    def __repr__(self) -> str:
        return (
            f"CumulativeRow(id={self.id}, team={self.team_code!r}, "
            f"canonical={self.canonical_team_code!r}, source={self.source!r}, "
            f"outs={self.innings_outs}, pa={self.plate_appearances})"
        )


def _pick(rows: list[CumulativeRow]) -> CumulativeRow:
    return QualityGate._cumulative_map(rows)[rows[0].player_id]


class TestTheResultDoesNotDependOnScanOrder:
    def test_reversed_input_picks_the_same_row(self) -> None:
        all_star = CumulativeRow(
            row_id=475431, player_id=56536, source="CRAWLER", canonical_team_code=None, team_code="EA", innings_outs=98
        )
        real = CumulativeRow(
            row_id=475531, player_id=56536, source="CRAWLER", canonical_team_code="LT", team_code="LT", innings_outs=177
        )

        forward = _pick([all_star, real])
        backward = _pick([real, all_star])

        assert forward is real
        assert backward is real

    def test_a_shuffled_batch_picks_the_same_row(self) -> None:
        rows = [
            CumulativeRow(
                row_id=1, player_id=7, source="CRAWLER", canonical_team_code=None, team_code="WE", innings_outs=3
            ),
            CumulativeRow(
                row_id=2, player_id=7, source="CRAWLER", canonical_team_code="HH", team_code="HH", innings_outs=172
            ),
            CumulativeRow(
                row_id=3, player_id=7, source="CRAWLER", canonical_team_code=None, team_code="EA", innings_outs=9
            ),
        ]

        picks = {_pick(rows[index:] + rows[:index]).id for index in range(len(rows))}

        assert picks == {2}


class TestTheResolvedTeamWinsOverAnUnresolvedOne:
    def test_a_null_canonical_code_loses_to_a_resolved_team(self) -> None:
        unresolved = CumulativeRow(
            row_id=1, player_id=9, source="CRAWLER", canonical_team_code=None, team_code="EA", innings_outs=451
        )
        resolved = CumulativeRow(
            row_id=2, player_id=9, source="CRAWLER", canonical_team_code="DB", team_code="DB", innings_outs=10
        )

        assert _pick([unresolved, resolved]) is resolved

    def test_the_rule_is_not_a_bigger_number_rule(self) -> None:
        """A resolved team must win even when its volume is far smaller."""
        unresolved = CumulativeRow(
            row_id=1, player_id=9, source="CRAWLER", canonical_team_code=None, team_code="WE", innings_outs=999
        )
        resolved = CumulativeRow(
            row_id=2, player_id=9, source="CRAWLER", canonical_team_code="LG", team_code="LG", innings_outs=1
        )

        assert _pick([unresolved, resolved]) is resolved


class TestSourcePriorityStillDecidesFirst:
    def test_a_generated_aggregate_beats_a_crawled_row(self) -> None:
        aggregated = CumulativeRow(
            row_id=475438,
            player_id=62951,
            source="AGGREGATED",
            canonical_team_code="KIA",
            team_code="KIA",
            innings_outs=91,
        )
        crawled = CumulativeRow(
            row_id=475690, player_id=62951, source="CRAWLER", canonical_team_code="HH", team_code="HH", innings_outs=91
        )

        assert _pick([crawled, aggregated]) is aggregated

    def test_a_crawled_row_beats_a_manual_recalculation(self) -> None:
        crawled = CumulativeRow(
            row_id=1, player_id=11, source="CRAWLER", canonical_team_code=None, team_code="KIA", innings_outs=2
        )
        manual = CumulativeRow(
            row_id=2, player_id=11, source="MANUAL_RECALC", canonical_team_code="HH", team_code="HH", innings_outs=2
        )

        assert _pick([manual, crawled]) is crawled


class TestTheVolumeAttributeIsModelSpecific:
    def test_pitching_uses_innings_outs(self) -> None:
        smaller = CumulativeRow(
            row_id=1, player_id=13, source="CRAWLER", canonical_team_code=None, team_code="EA", innings_outs=98
        )
        larger = CumulativeRow(
            row_id=2, player_id=13, source="CRAWLER", canonical_team_code=None, team_code="LT", innings_outs=177
        )

        assert _pick([smaller, larger]) is larger

    def test_batting_uses_plate_appearances(self) -> None:
        smaller = CumulativeRow(
            row_id=1, player_id=17, source="CRAWLER", canonical_team_code=None, team_code="EA", plate_appearances=11
        )
        larger = CumulativeRow(
            row_id=2, player_id=17, source="CRAWLER", canonical_team_code=None, team_code="SS", plate_appearances=304
        )

        assert _pick([smaller, larger]) is larger


class TestTheRuleIsNotAnAllStarPurge:
    def test_a_pseudo_team_row_that_carries_the_resolution_wins(self) -> None:
        """``2010`` ``player_id=60240`` is the standing counter-example.

        The ``EA`` row is the one that resolves to ``DB`` and carries the real
        451-out season; the row literally filed under ``DB`` is a 10-out stub
        with no canonical code.  Dropping pseudo-team rows by name would delete
        the season.
        """
        pseudo_but_resolved = CumulativeRow(
            row_id=467595,
            player_id=60240,
            source="FINAL_VERIFICATION",
            canonical_team_code="DB",
            team_code="EA",
            innings_outs=451,
        )
        stub = CumulativeRow(
            row_id=475304,
            player_id=60240,
            source="MANUAL_RECALC",
            canonical_team_code=None,
            team_code="DB",
            innings_outs=10,
        )

        assert _pick([stub, pseudo_but_resolved]) is pseudo_but_resolved
        assert _pick([pseudo_but_resolved, stub]) is pseudo_but_resolved


class TestANullCanonicalIsNotAnUnresolvedRow:
    """The resolution key reads ``canonical_team_code or team_code``.

    ``canonical_team_code`` is left empty when the raw code is already canonical,
    so an empty canonical says nothing about resolution on its own.  Every case
    here gives the competing row the larger id, which means the id tie-break
    would keep it -- only the resolution key can produce the expected winner.
    """

    def test_a_real_team_code_without_a_canonical_code_counts_as_resolved(self) -> None:
        pseudo = CumulativeRow(
            row_id=900, player_id=31, source="CRAWLER", canonical_team_code=None, team_code="EA", innings_outs=50
        )
        real = CumulativeRow(
            row_id=100, player_id=31, source="CRAWLER", canonical_team_code=None, team_code="LT", innings_outs=50
        )

        assert _pick([pseudo, real]) is real
        assert _pick([real, pseudo]) is real

    def test_a_canonical_code_resolves_a_pseudo_team_code(self) -> None:
        resolved = CumulativeRow(
            row_id=100, player_id=35, source="CRAWLER", canonical_team_code="DB", team_code="EA", innings_outs=50
        )
        unresolved = CumulativeRow(
            row_id=900, player_id=35, source="CRAWLER", canonical_team_code=None, team_code="WE", innings_outs=50
        )

        assert _pick([unresolved, resolved]) is resolved
        assert _pick([resolved, unresolved]) is resolved

    @pytest.mark.parametrize("placeholder_code", ["", "합계", "TOTAL", "ALL", "-", "EA", "WE"])
    def test_an_aggregate_or_pseudo_code_is_unresolved(self, placeholder_code: str) -> None:
        placeholder = CumulativeRow(
            row_id=900,
            player_id=33,
            source="CRAWLER",
            canonical_team_code=None,
            team_code=placeholder_code,
            innings_outs=50,
        )
        real = CumulativeRow(
            row_id=100, player_id=33, source="CRAWLER", canonical_team_code=None, team_code="LT", innings_outs=50
        )

        assert _pick([placeholder, real]) is real


class TestAFullyTiedGroupIsStillDeterministic:
    def test_identical_rows_resolve_to_the_highest_id(self) -> None:
        low = CumulativeRow(
            row_id=10,
            player_id=19,
            source="OFFICIAL_ARCHIVE",
            canonical_team_code=None,
            team_code="OB",
            innings_outs=None,
        )
        high = CumulativeRow(
            row_id=20,
            player_id=19,
            source="OFFICIAL_ARCHIVE",
            canonical_team_code=None,
            team_code="DB",
            innings_outs=None,
        )

        assert _pick([low, high]) is high
        assert _pick([high, low]) is high


class TestOneRowPerPlayerIsUnaffected:
    def test_a_single_row_is_returned_as_is(self) -> None:
        only = CumulativeRow(
            row_id=1, player_id=23, source="CRAWLER", canonical_team_code="LT", team_code="LT", innings_outs=177
        )

        assert _pick([only]) is only

    @pytest.mark.parametrize("missing", ["innings_outs", "plate_appearances", "canonical_team_code"])
    def test_a_row_without_the_volume_attribute_is_still_usable(self, missing: str) -> None:
        row = CumulativeRow(row_id=1, player_id=29, source="CRAWLER", canonical_team_code="LT", team_code="LT")
        row.__dict__.pop(missing, None)

        assert _pick([row]) is row
