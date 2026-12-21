"""The SQL check registry for the data quality regression pack.

Kept apart from :mod:`src.validators.data_quality_regression_pack` because it is
data, not engine: one entry per invariant, each carrying the SQL that counts and
samples its violations. The runner reads this tuple; nothing here reads the
runner.
"""

from __future__ import annotations

from dataclasses import dataclass

from src.constants import FINAL_PBP_MARKER
from src.utils.team_history import iter_team_history


@dataclass(frozen=True)
class _SqlCheck:
    check_id: str
    description: str
    table: str
    required_columns: tuple[str, ...]
    count_sql: str
    sample_sql: str
    #: Other tables the SQL reads, which must exist for it to run at all.
    #:
    #: ``required_columns`` covers the owning table only. A check that joins
    #: another one -- to compare against, say -- fails with "no such table" when
    #: that table is absent, which turns a partial schema into a collection
    #: error for every test and every partially migrated database. Naming the
    #: table here lets the pack report the check as unmeasurable instead, which
    #: is what every other missing-column case already does.
    referenced_tables: tuple[str, ...] = ()

    #: When true, a nonzero violation count is reported as ``warn`` rather than
    #: ``fail``.
    #:
    #: A structural limit is not the same thing as a regression. The pre-2001
    #: seasons have scores but no boxscore bodies at all -- namuwiki publishes
    #: only the result -- so counting that absence as a failure produces a gate
    #: that is red from the moment it is added, which is a gate nobody reads.
    #: ``warn`` keeps the number visible and reported while leaving ``ok`` --
    #: and therefore the incident that ``crawl_daily_games`` raises -- to the
    #: checks that describe something that can go wrong again.
    informational: bool = False


def _franchise_case(column: str) -> str:
    """Build a dialect-portable CASE that folds a team code to its franchise.

    Two games are the same game when they are the same matchup, and a matchup is
    named by a franchise rather than by a code. ``NX`` (넥센, 2010-2018), ``WO``
    (우리, 2008-2009) and ``KH`` (키움, 2019-) are one franchise under three
    codes, and so are ``HT``/``KIA`` and ``OB``/``DB``. Grouping on the raw code
    therefore reports two copies of one game as two different matchups, which is
    how this check passed against a database holding 1,161 duplicate pairs while
    reporting 22.

    The mapping is read from ``_TEAM_HISTORY`` rather than written out here, so
    the SQL cannot drift from ``src/utils/team_history.py``. Codes that name no
    franchise -- ``EA`` and ``WE``, the All-Star sides -- deliberately fall to
    ``code:<value>``: they are two halves of one exhibition, not two clubs, and
    folding them onto a shared key would make an All-Star game collide with a
    club game. A code with no mapping is left distinct rather than grouped.

    Args:
        column: The team-code column to normalize.

    Returns:
        A SQL expression yielding ``F<franchise id>`` or ``code:<value>``.

    """
    branches: dict[int, list[str]] = {}
    for entry in iter_team_history():
        branches.setdefault(entry.franchise_id, []).append(entry.team_code.upper())
    whens = " ".join(
        f"WHEN '{code}' THEN 'F{franchise_id}'"
        for franchise_id, codes in sorted(branches.items())
        for code in sorted(codes)
    )
    return f"(CASE UPPER({column}) {whens} ELSE 'code:' || UPPER({column}) END)"


_CHECKS: tuple[_SqlCheck, ...] = (
    _SqlCheck(
        check_id="game_batting_pa_formula",
        description="Game batting PA equals AB + BB + HBP + SH + SF",
        table="game_batting_stats",
        required_columns=(
            "game_id",
            "player_id",
            "plate_appearances",
            "at_bats",
            "walks",
            "hbp",
            "sacrifice_hits",
            "sacrifice_flies",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM game_batting_stats
            WHERE COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_batting_stats
            WHERE COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="player_season_batting_pa_formula",
        description="Season batting PA equals AB + BB + HBP + SH + SF",
        table="player_season_batting",
        required_columns=(
            "player_id",
            "plate_appearances",
            "at_bats",
            "walks",
            "hbp",
            "sacrifice_hits",
            "sacrifice_flies",
            "league",
            "source",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_batting
            WHERE league = 'REGULAR' AND source = 'AGGREGATED'
              AND COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), 'NULL')
            FROM player_season_batting
            WHERE league = 'REGULAR' AND source = 'AGGREGATED'
              AND COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
            LIMIT 5
        """,
    ),
    # Deliberately wider than the check above. That one is scoped to
    # REGULAR/AGGREGATED, which is 882 of 19,830 season rows, and it reported no
    # violation while the table held 2,603. The rows it cannot see are
    # LEGACY_CRAWLER, and every one of those has both sacrifice columns empty
    # with PA populated -- PA arrived correct from the source and the sacrifices
    # were simply never written, so the formula cannot be checked at all rather
    # than being wrong. audit_pa_formula.py calls the same shape FIXABLE_FORMULA.
    #
    # No league or source filter here, because the gap is not a regular-season
    # phenomenon: KOREAN_SERIES and PLAYOFF rows carry it too. Scoping the
    # verdict to one league would hide those the same way.
    #
    # PA strictly greater than AB+BB+HBP, and both sacrifice columns at zero.
    # Both halves are load-bearing. 15,986 rows reconcile as
    # PA = AB+BB+HBP+0+0 because nobody sacrificed, and calling that missing
    # data would bury the finding. The other side -- sacrifices recorded but
    # still short of PA, 23 rows in REGULAR/CRAWLER and REGULAR/OFFICIAL_ARCHIVE --
    # is a different defect: either PA is wrong or a sacrifice did not count as
    # one. This check does not claim those.
    #
    # Scoped to ``season >= 2001`` because before that year no lawful source for
    # the sacrifices exists at all: ``game_batting_stats`` holds no pre-2001 row,
    # so nothing on this side can be re-derived and the subset is a structural
    # limit rather than a defect. Those rows are reported by the ``_pre2001``
    # check below as a warning instead. Leaving them here kept the whole pack red
    # from the day it was added, which is how a gate stops being read -- and the
    # red was standing backlog, not the thing a gate is for.
    #
    # What remains is work that can actually be done: postseason and exhibition
    # rows written by the ``CRAWLER`` lineage, most of them with game-level rows
    # a backfill could derive the sacrifices from. Keeping the season in the
    # predicate is also what lets a baseline watch this half for growth without
    # 2,122 permanent rows drowning the signal.
    #
    # ``season`` is in ``required_columns`` on both halves so a database without
    # the column reports them as unmeasurable rather than counting every row on
    # one side of the split.
    _SqlCheck(
        check_id="player_season_batting_unaccounted_pa",
        description="Season batting PA exceeds AB + BB + HBP with no sacrifice recorded (2001 or later)",
        table="player_season_batting",
        required_columns=(
            "player_id",
            "season",
            "plate_appearances",
            "at_bats",
            "walks",
            "hbp",
            "sacrifice_hits",
            "sacrifice_flies",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_batting
            WHERE season >= 2001
              AND COALESCE(plate_appearances, 0) >
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                AND COALESCE(sacrifice_hits, 0) = 0
                AND COALESCE(sacrifice_flies, 0) = 0
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), 'NULL')
            FROM player_season_batting
            WHERE season >= 2001
              AND COALESCE(plate_appearances, 0) >
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                AND COALESCE(sacrifice_hits, 0) = 0
                AND COALESCE(sacrifice_flies, 0) = 0
            LIMIT 5
        """,
    ),
    # The pre-2001 half of the check above, split out rather than repaired. The
    # rows are real -- PA is populated and both sacrifice columns are empty -- but
    # the source that would fill them is gone: the season pages carry team totals
    # only and ``game_batting_stats`` has no pre-2001 row to re-derive from, so a
    # value written here would be invented rather than recovered. ``warn`` keeps
    # the number on the report without letting a permanent backlog raise the daily
    # incident, the same treatment ``game_result_without_body`` already gets for
    # the pre-2001 boxscore gap.
    #
    # It is a separate check rather than an exemption inside the one above so the
    # two halves stay disjoint: ``unaccounted_pa`` plus this check plus
    # ``unreconciled_pa`` and ``missing_pa`` split the whole season backlog, and no
    # row is counted on both sides of the ``season`` boundary.
    _SqlCheck(
        check_id="player_season_batting_unaccounted_pa_pre2001",
        description="Season batting PA exceeds AB + BB + HBP with no sacrifice recorded (pre-2001, source-limited)",
        table="player_season_batting",
        required_columns=(
            "player_id",
            "season",
            "plate_appearances",
            "at_bats",
            "walks",
            "hbp",
            "sacrifice_hits",
            "sacrifice_flies",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_batting
            WHERE season < 2001
              AND COALESCE(plate_appearances, 0) >
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                AND COALESCE(sacrifice_hits, 0) = 0
                AND COALESCE(sacrifice_flies, 0) = 0
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), 'NULL')
            FROM player_season_batting
            WHERE season < 2001
              AND COALESCE(plate_appearances, 0) >
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                AND COALESCE(sacrifice_hits, 0) = 0
                AND COALESCE(sacrifice_flies, 0) = 0
            LIMIT 5
        """,
        informational=True,
    ),
    # The two checks above covered 2,572 of 2,603 season violations and reported
    # the pack clean on the remaining 31 without naming them. This one and the
    # next divide those 31 by what the row is actually missing, and together with
    # the two ``unaccounted_pa`` halves they split the whole 2,603 -- 2,122
    # source-limited pre-2001 rows and 427 / 23 / 31 that can still be worked --
    # so no row is counted twice and none goes unreported.
    #
    # PA <= AB+BB+HBP appears beside "a sacrifice was recorded" because both
    # directions are defects. A check written only for "PA exceeds the columns"
    # cannot see the 2001 row carrying an HBP of 400 against a PA of 490, which
    # is a column filled from the wrong reading rather than a missing one.
    #
    # plate_appearances IS NOT NULL on purpose: a row with no PA is the next
    # check's finding, so COALESCE folding NULL to zero cannot land it here too.
    _SqlCheck(
        check_id="player_season_batting_unreconciled_pa",
        description="Season batting PA does not reconcile against a recorded row",
        table="player_season_batting",
        required_columns=(
            "player_id",
            "plate_appearances",
            "at_bats",
            "walks",
            "hbp",
            "sacrifice_hits",
            "sacrifice_flies",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_batting
            WHERE plate_appearances IS NOT NULL
              AND COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
              AND (
                COALESCE(sacrifice_hits, 0) > 0
                OR COALESCE(sacrifice_flies, 0) > 0
                OR COALESCE(plate_appearances, 0)
                   <= COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
              )
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), 'NULL')
            FROM player_season_batting
            WHERE plate_appearances IS NOT NULL
              AND COALESCE(plate_appearances, 0) !=
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
              AND (
                COALESCE(sacrifice_hits, 0) > 0
                OR COALESCE(sacrifice_flies, 0) > 0
                OR COALESCE(plate_appearances, 0)
                   <= COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
              )
            LIMIT 5
        """,
    ),
    # 31 rows carry a batting count but no plate_appearances: 18 PROFILE from
    # 2025, 9 ROLLUP from 2026, 4 CRAWLER from 2001. COALESCE reads that NULL as
    # zero, so the scoped formula check calls it a violation without saying why
    # and unaccounted_pa cannot compare a missing figure against anything at all.
    #
    # An entirely empty row is excluded on purpose. Nothing recorded is not a
    # defect, it is a row with nothing in it -- there are 30 of those, and
    # reporting them would bury the 31.
    _SqlCheck(
        check_id="player_season_batting_missing_pa",
        description="Season batting row records a batting count but no plate appearances",
        table="player_season_batting",
        required_columns=("player_id", "plate_appearances", "at_bats"),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_batting
            WHERE plate_appearances IS NULL
              AND (
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
              ) > 0
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), 'NULL')
            FROM player_season_batting
            WHERE plate_appearances IS NULL
              AND (
                COALESCE(at_bats, 0) + COALESCE(walks, 0) + COALESCE(hbp, 0)
                + COALESCE(sacrifice_hits, 0) + COALESCE(sacrifice_flies, 0)
              ) > 0
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="game_batting_hits_not_gt_at_bats",
        description="Game batting hits do not exceed at-bats",
        table="game_batting_stats",
        required_columns=("game_id", "player_id", "hits", "at_bats"),
        count_sql="""
            SELECT COUNT(*)
            FROM game_batting_stats
            WHERE COALESCE(hits, 0) > COALESCE(at_bats, 0)
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_batting_stats
            WHERE COALESCE(hits, 0) > COALESCE(at_bats, 0)
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="game_pitching_earned_runs_not_gt_runs_allowed",
        description="Game pitching earned runs do not exceed runs allowed",
        table="game_pitching_stats",
        required_columns=("game_id", "player_id", "earned_runs", "runs_allowed"),
        count_sql="""
            SELECT COUNT(*)
            FROM game_pitching_stats
            WHERE COALESCE(earned_runs, 0) > COALESCE(runs_allowed, 0)
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_pitching_stats
            WHERE COALESCE(earned_runs, 0) > COALESCE(runs_allowed, 0)
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="game_batting_null_player_id",
        description="Game batting stat rows should resolve player_id",
        table="game_batting_stats",
        required_columns=("game_id", "player_id"),
        count_sql="SELECT COUNT(*) FROM game_batting_stats WHERE player_id IS NULL",
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_batting_stats
            WHERE player_id IS NULL
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="game_pitching_null_player_id",
        description="Game pitching stat rows should resolve player_id",
        table="game_pitching_stats",
        required_columns=("game_id", "player_id"),
        count_sql="SELECT COUNT(*) FROM game_pitching_stats WHERE player_id IS NULL",
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_pitching_stats
            WHERE player_id IS NULL
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="game_lineups_null_player_id",
        description="Lineup rows should resolve player_id",
        table="game_lineups",
        required_columns=("game_id", "player_id"),
        count_sql="SELECT COUNT(*) FROM game_lineups WHERE player_id IS NULL",
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game_lineups
            WHERE player_id IS NULL
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="batting_avg_range",
        description="Season batting average should be between 0.0 and 1.0",
        table="player_season_batting",
        required_columns=("avg",),
        count_sql="SELECT COUNT(*) FROM player_season_batting WHERE avg < 0 OR avg > 1.0",
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), ''), avg
            FROM player_season_batting
            WHERE avg < 0 OR avg > 1.0
            LIMIT 5
        """,
    ),
    _SqlCheck(
        check_id="era_range",
        description="Season ERA should be non-negative and have a positive innings basis",
        table="player_season_pitching",
        required_columns=("era", "innings_pitched", "innings_outs"),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_pitching
            WHERE era < 0
               OR (
                   era > 30.0
                   AND COALESCE(innings_outs, 0) <= 0
                   AND COALESCE(innings_pitched, 0) <= 0
               )
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), ''), era
            FROM player_season_pitching
            WHERE era < 0
               OR (
                   era > 30.0
                   AND COALESCE(innings_outs, 0) <= 0
                   AND COALESCE(innings_pitched, 0) <= 0
               )
            LIMIT 5
        """,
    ),
    # One appearance yields at most one decision (W/L/S/H are mutually exclusive)
    # and at most one start, so a season row whose decisions or starts exceed its
    # appearances cannot describe a real season. The standing production backlog
    # is what a legacy aggregator produced by summing the per-game wins/losses/
    # saves columns, which hold season-to-date snapshots at crawl time rather
    # than per-game decisions (a closer's 66-game row carrying 377 wins and 761
    # saves). This is a failure, not a warning: the writer paths that made these
    # rows still exist, and the row set is baseline-recordable by player id so
    # the standing backlog reports as known while any new row reports as damage.
    _SqlCheck(
        check_id="player_season_pitching_impossible_decisions",
        description="Season pitching decisions and starts should not exceed appearances",
        table="player_season_pitching",
        required_columns=(
            "player_id",
            "season",
            "games",
            "games_started",
            "wins",
            "losses",
            "saves",
            "holds",
        ),
        count_sql="""
            SELECT COUNT(*)
            FROM player_season_pitching
            WHERE COALESCE(wins, 0) + COALESCE(losses, 0) + COALESCE(saves, 0) + COALESCE(holds, 0)
                      > COALESCE(games, 0)
               OR COALESCE(games_started, 0) > COALESCE(games, 0)
               OR COALESCE(wins, 0) < 0
               OR COALESCE(losses, 0) < 0
               OR COALESCE(saves, 0) < 0
               OR COALESCE(holds, 0) < 0
               OR COALESCE(games, 0) < 0
               OR COALESCE(games_started, 0) < 0
        """,
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), ''), season, games, wins, losses, saves, holds
            FROM player_season_pitching
            WHERE COALESCE(wins, 0) + COALESCE(losses, 0) + COALESCE(saves, 0) + COALESCE(holds, 0)
                      > COALESCE(games, 0)
               OR COALESCE(games_started, 0) > COALESCE(games, 0)
               OR COALESCE(wins, 0) < 0
               OR COALESCE(losses, 0) < 0
               OR COALESCE(saves, 0) < 0
               OR COALESCE(holds, 0) < 0
               OR COALESCE(games, 0) < 0
               OR COALESCE(games_started, 0) < 0
            LIMIT 5
        """,
    ),
    # Team pitching rows are sums of the player rows above, so the same
    # arithmetic applies with one relaxation: several pitchers can hold in one
    # game, so holds are unbounded, while a team still wins or loses a game once
    # and saves it once. Graded informational because the rows are derived --
    # repairing the player rows and re-aggregating is the fix, and the team
    # table has no player_id key for the baseline to record rows by.
    _SqlCheck(
        check_id="team_season_pitching_impossible_decisions",
        description="Team season pitching wins plus losses and saves should not exceed games",
        table="team_season_pitching",
        required_columns=("team_id", "season", "games", "wins", "losses", "saves"),
        count_sql="""
            SELECT COUNT(*)
            FROM team_season_pitching
            WHERE COALESCE(wins, 0) + COALESCE(losses, 0) > COALESCE(games, 0)
               OR COALESCE(saves, 0) > COALESCE(games, 0)
               OR COALESCE(wins, 0) < 0
               OR COALESCE(losses, 0) < 0
               OR COALESCE(saves, 0) < 0
               OR COALESCE(games, 0) < 0
        """,
        sample_sql="""
            SELECT COALESCE(CAST(team_id AS TEXT), ''), season, games, wins, losses, saves
            FROM team_season_pitching
            WHERE COALESCE(wins, 0) + COALESCE(losses, 0) > COALESCE(games, 0)
               OR COALESCE(saves, 0) > COALESCE(games, 0)
               OR COALESCE(wins, 0) < 0
               OR COALESCE(losses, 0) < 0
               OR COALESCE(saves, 0) < 0
               OR COALESCE(games, 0) < 0
            LIMIT 5
        """,
        informational=True,
    ),
    _SqlCheck(
        check_id="hits_lte_at_bats_season",
        description="Season hits should not exceed at-bats",
        table="player_season_batting",
        required_columns=("hits", "at_bats"),
        count_sql="SELECT COUNT(*) FROM player_season_batting WHERE hits > at_bats AND at_bats > 0",
        sample_sql="""
            SELECT COALESCE(CAST(player_id AS TEXT), ''), hits, at_bats
            FROM player_season_batting
            WHERE hits > at_bats AND at_bats > 0
            LIMIT 5
        """,
    ),
    # A finished game with inning lines and no team total is a total that was
    # missed, not one that does not exist. The innings are written once per
    # inning, so the total is arithmetic on data already stored -- and the save
    # path fills it on the next crawl.
    #
    # 2026-08-20 produced five of these at once, all COMPLETED, all with complete
    # inning lines: away 10 home 6, away 16 home 4, away 4 home 5, away 6 home 4,
    # away 1 home 7. The batch that wrote the innings on 2026-08-26 wrote no
    # totals and reported success. 365 stored games are in this state.
    #
    # Cancelled games are excluded: they legitimately have no total even when
    # innings were recorded before the call-off. A game with no innings is
    # excluded too -- it has not been crawled, so there is no evidence that a
    # total should exist.
    #
    # The innings must also look like a whole game, for the same reason the save
    # path refuses a short line. The away side always bats nine innings and the
    # home side bats nine or one fewer -- it does not bat the bottom ninth when it
    # already leads, and extra innings stay equal. A line shorter than that is a
    # partial crawl, so the innings do not prove what the final total was, and
    # counting the game here would claim evidence the rows do not carry. Exactly
    # one stored game is in that state (20230404LTSK0, seven innings each side);
    # its innings are the defect, and audit_historical_invariants reports that.
    _SqlCheck(
        check_id="game_score_missing_with_innings",
        description="Finished games with inning lines should carry both team totals",
        table="game",
        required_columns=("game_id", "game_status", "home_score", "away_score"),
        referenced_tables=("game_inning_scores",),
        count_sql="""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND game_status IN ('COMPLETED', 'FINAL', 'DRAW', '종료')
              AND (home_score IS NULL OR away_score IS NULL)
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
                     AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END) >= 9
                     AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END)
                       - COUNT(DISTINCT CASE WHEN s.team_side = 'home' THEN s.inning END) IN (0, 1)
              )
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game.game_id AS TEXT), ''), game.game_status
            FROM game
            WHERE game.is_primary
              AND game.game_status IN ('COMPLETED', 'FINAL', 'DRAW', '종료')
              AND (game.home_score IS NULL OR game.away_score IS NULL)
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
                     AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END) >= 9
                     AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END)
                       - COUNT(DISTINCT CASE WHEN s.team_side = 'home' THEN s.inning END) IN (0, 1)
              )
            LIMIT 5
        """,
    ),
    # The other direction, and the reason the save path only fills a blank rather
    # than overwriting: a stated total that contradicts its own innings is the
    # only trace that two parts of the source page disagreed. Overwriting it with
    # a sum would remove the evidence and record a number nobody read.
    _SqlCheck(
        check_id="game_score_disagrees_with_innings",
        description="A team total should equal the sum of that team's innings",
        table="game",
        required_columns=("game_id", "home_score", "away_score"),
        referenced_tables=("game_inning_scores",),
        count_sql="""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
              )
              AND (
                    home_score <> (
                        SELECT SUM(s.runs) FROM game_inning_scores s
                        WHERE s.game_id = game.game_id AND s.team_side = 'home'
                    )
                 OR away_score <> (
                        SELECT SUM(s.runs) FROM game_inning_scores s
                        WHERE s.game_id = game.game_id AND s.team_side = 'away'
                    )
              )
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game.game_id AS TEXT), ''), game.home_score, game.away_score
            FROM game
            WHERE game.is_primary
              AND game.home_score IS NOT NULL
              AND game.away_score IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
              )
              AND (
                    game.home_score <> (
                        SELECT SUM(s.runs) FROM game_inning_scores s
                        WHERE s.game_id = game.game_id AND s.team_side = 'home'
                    )
                 OR game.away_score <> (
                        SELECT SUM(s.runs) FROM game_inning_scores s
                        WHERE s.game_id = game.game_id AND s.team_side = 'away'
                    )
              )
            LIMIT 5
        """,
    ),
    # A game cannot be finished in fewer than five innings. Five is the
    # league's own minimum for a result to exist: below it there is no winner to
    # record, which is why such a game is declared a no-game and replayed.
    #
    # This check exists because the database has no vocabulary for that verdict.
    # 20260830LGLT0 was declared a no-game by the umpire after three innings of
    # rain -- the declaration is stored in its own play-by-play, "3회말 1번타순
    # 3구 후 우천으로 인한 노게임 선언" -- yet it sits as COMPLETED carrying the
    # partial 0-2 line as a result, and both teams count a game that produced
    # none. Neither game_status nor the schedule parser knows what a no-game is,
    # so nothing upstream can stop the next one.
    #
    # The check reads the shape rather than the verdict, and that is the point:
    # a wrong score, a wrong status and a lost body all end in the same
    # impossible shape, so none of them hides. It also catches the one row's
    # repair being undone -- see scripts/maintenance/repair_no_game_declared.py,
    # which records why that reversal is possible -- and that is what makes this
    # a tripwire instead of a statement about one game.
    #
    # Both sides must have innings. A game with no innings at all is a
    # different gap, and game_result_without_body already reports it; counting
    # it here as well would report the same rows under two headings.
    #
    # The floor is five rather than nine. A game called by weather between five
    # and eight innings is a real result, and 23 stored games sit in that range
    # as legitimate called games, so requiring nine would report them all as
    # defects. Only below five is a result structurally impossible, which is
    # also why the threshold cannot be triggered by a valid game.
    #
    # The difference clause covers what the floor alone cannot. The away side
    # always bats at least as many innings as the home side, and the home side
    # at most one fewer, so six away against three home is impossible however
    # long the line is. No stored game has that shape, so the branch is covered
    # synthetically rather than by production data.
    #
    # Years 2024 and 2025 pad every game to twelve innings with three zero
    # extra slots, so a truncated line there reads exactly like a complete one
    # and this check is blind for those two seasons. That blindness is not
    # fixable by a predicate: a game called after five and a crawl that lost the
    # ninth are the same twelve rows.
    #
    # The status list carries the two dead literals 'FINAL' and '종료' that its
    # neighbouring checks also carry. Neither appears on a stored row today, but
    # the set is the shape a future writer would most plausibly introduce, and a
    # check that does not recognise it would report zero while the defect it
    # exists for was happening.
    _SqlCheck(
        check_id="game_final_with_too_few_innings",
        description="Finished games should have at least five innings per side",
        table="game",
        required_columns=("game_id", "game_status", "is_primary"),
        referenced_tables=("game_inning_scores",),
        count_sql="""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND game_status IN ('COMPLETED', 'FINAL', 'DRAW', '종료')
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
                     AND NOT (
                         COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END) >= 5
                         AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END)
                           - COUNT(DISTINCT CASE WHEN s.team_side = 'home' THEN s.inning END) IN (0, 1)
                     )
              )
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game.game_id AS TEXT), ''), game.game_status
            FROM game
            WHERE game.is_primary
              AND game.game_status IN ('COMPLETED', 'FINAL', 'DRAW', '종료')
              AND EXISTS (
                  SELECT 1 FROM game_inning_scores s
                  WHERE s.game_id = game.game_id
                  GROUP BY s.game_id
                  HAVING COUNT(DISTINCT s.team_side) = 2
                     AND NOT (
                         COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END) >= 5
                         AND COUNT(DISTINCT CASE WHEN s.team_side = 'away' THEN s.inning END)
                           - COUNT(DISTINCT CASE WHEN s.team_side = 'home' THEN s.inning END) IN (0, 1)
                     )
              )
            LIMIT 5
        """,
    ),
    # A cancelled game has no result, so a row carrying both scores is asserting
    # something that did not happen. The 2001+ rows that do this are the small
    # residue of finished matches whose terminal state was overwritten, and the
    # 1983-2000 rows were 7,995 of them at once -- written in half an hour on
    # 2026-09-23 with no entry in the crawl ledger, so no crawler produced them
    # and no status-derivation rule explains them.
    #
    # This check is the observation that was missing when that happened. It does
    # not prevent it and cannot repair it: the three derive_stable_game_status
    # callers already hand the database's own scores to the resolver, which
    # returns COMPLETED or DRAW whenever both are present, so a CANCELLED row
    # carrying scores did not come through that path. The writer was never found,
    # and guessing at one would add a guard with no verified failure behind it.
    #
    # is_primary is scoped on purpose. The 241 superseded 1982 duplicate rows
    # were left CANCELLED on purpose when they were retired -- they carry the
    # score of a game that exists, which is exactly this shape. Reporting them
    # would mean this check starts failing before anything has happened again,
    # and a gate that is red on arrival is a gate nobody reads.
    # A cancelled game has no result, so a row carrying both scores is asserting
    # something that did not happen. The 2001+ rows that did this were the small
    # residue of fixtures whose terminal state was written as CANCELLED at load
    # time: all-star games, Korean Series games and the 2024 World Baseball
    # Classic, none of which ever had a boxscore collected.
    #
    # The 1983-2000 rows that once made this gate 7,995 violations wide are no
    # longer here either. Both sets were the same fact -- result present, body
    # absent -- and were relabelled UNRESOLVED_MISSING on 2026-10-16, which is the
    # state the status means and the one derive_stable_game_status cannot produce
    # because it only sees scores.
    #
    # The era is deliberately absent from the predicate. Scoping this check to
    # 2001+ while the historical rows were mislabelled was a way to expose the
    # 50; with both sets relabelled it would be the opposite of a tripwire, since
    # the failure this check was written for happened entirely before 2001 and a
    # recurrence there would pass unnoticed. A row that carries both scores is a
    # result, and a result cannot be cancelled, in any decade.
    #
    # is_primary is scoped on purpose. The 241 superseded 1982 duplicate rows
    # were left CANCELLED on purpose when they were retired -- they carry the
    # score of a game that exists, which is exactly this shape. Reporting them
    # would mean this check starts failing before anything has happened again,
    # and a gate that is red on arrival is a gate nobody reads.
    _SqlCheck(
        check_id="game_cancelled_with_scores",
        description="Cancelled games should not carry both team scores",
        table="game",
        required_columns=("game_id", "game_status", "home_score", "away_score", "is_primary"),
        count_sql="""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND game_status = 'CANCELLED'
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game
            WHERE is_primary
              AND game_status = 'CANCELLED'
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
            LIMIT 5
        """,
    ),
    # The relay feed closed the game and the row still says it was cancelled.
    # Two days of 20261026HTSS0 carry this shape: the feed finished a 9-inning
    # game (KIA 5:1, closing marker written twice) while `game_status` read
    # CANCELLED, and the boxscore never landed because the cancellation had
    # already removed the game from the detail targets.
    #
    # Neither neighbour above could see it. `game_cancelled_with_scores` needs
    # both scores, and this game has none -- the score only ever reached the
    # relay's events. `game_result_without_body` reads a result, and there is no
    # stored result. The status column is what every gate reads, so a game whose
    # only surviving evidence is the relay is invisible to all of them, which is
    # precisely the evidence that says it was played.
    #
    # Graded `informational` for the reason 2015-10-16 and the four 2021-05-08
    # games give: they carry the same shape and the historical write policy
    # refuses to let anything correct them without a reviewer's approval, so
    # ``fail`` would leave the daily gate red on the day it was added and every
    # day after -- a gate nobody reads. The count and the sample ids are still
    # reported, and the current-season case is actionable: the repair that writes
    # it is `scripts/maintenance/recover_game_result_from_relay.py`, whose own
    # dry run names every row it would write and every row it will not.
    _SqlCheck(
        check_id="game_cancelled_with_finished_relay",
        description="Cancelled games whose relay feed reached the closing marker",
        table="game",
        required_columns=("game_id", "game_status", "is_primary"),
        referenced_tables=("game_play_by_play",),
        informational=True,
        # The marker is interpolated rather than typed out. A check that spells the
        # literal itself keeps passing after the feed stops writing it -- the SQL
        # looks for a row that no longer exists and reports a clean database. One
        # definition, and a test that holds the SQL to it.
        count_sql=f"""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND game_status = 'CANCELLED'
              AND EXISTS (
                  SELECT 1
                  FROM game_play_by_play p
                  WHERE p.game_id = game.game_id
                    AND p.play_description LIKE '%{FINAL_PBP_MARKER}%'
              )
        """,  # noqa: S608
        sample_sql=f"""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game
            WHERE is_primary
              AND game_status = 'CANCELLED'
              AND EXISTS (
                  SELECT 1
                  FROM game_play_by_play p
                  WHERE p.game_id = game.game_id
                    AND p.play_description LIKE '%{FINAL_PBP_MARKER}%'
              )
            LIMIT 5
        """,  # noqa: S608
    ),
    # The result is known but the boxscore body was never collected, so lineups,
    # innings and boxscore rows are all 0. This is a property of the source, not
    # a regression, and it is exactly the gap that let a 09-23 status sweep reach
    # 2,848 rows without anything recording it.
    #
    # The era is deliberately not part of the predicate. It began as a pre-2001
    # check because namuwiki publishes only the result for 1982-2000, but the
    # same shape exists in the modern era and is the same fact: 50 games between
    # 2011 and 2026 -- all-star fixtures, Korean Series games and the 2024 World
    # Baseball Classic -- carry a score and no body because no boxscore was ever
    # collected for them. Scoping this to 2001 would have let those 50 fall out of
    # the report the moment they were relabelled UNRESOLVED_MISSING, which is how
    # a gate loses the rows it exists to watch. A structural limit is not a
    # failure in any decade, so the era does not change the grade.
    #
    # The body test spans four tables rather than one. A game can carry lineups
    # or innings with no batting rows, and calling that "no body" would report a
    # gap that is not there -- the four-table test is the same one the 2026-10-16
    # classification of these rows used.
    #
    # is_primary is scoped for the same reason as on the check above, and because
    # it keeps this a stable number. Without it the 241 retired 1982 duplicates
    # are counted here as well, so retiring them would move a monitoring figure
    # that is supposed to describe a source limit rather than our housekeeping.
    _SqlCheck(
        check_id="game_result_without_body",
        description="Games carry a result but no boxscore body (source limit)",
        table="game",
        required_columns=("game_id", "game_status", "home_score", "away_score", "is_primary"),
        referenced_tables=("player_game_batting", "game_lineups", "game_inning_scores", "game_batting_stats"),
        informational=True,
        count_sql="""
            SELECT COUNT(*)
            FROM game
            WHERE is_primary
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM player_game_batting b WHERE b.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_lineups l WHERE l.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_inning_scores i WHERE i.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_batting_stats s WHERE s.game_id = game.game_id)
        """,
        sample_sql="""
            SELECT COALESCE(CAST(game_id AS TEXT), '')
            FROM game
            WHERE is_primary
              AND home_score IS NOT NULL
              AND away_score IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM player_game_batting b WHERE b.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_lineups l WHERE l.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_inning_scores i WHERE i.game_id = game.game_id)
              AND NOT EXISTS (SELECT 1 FROM game_batting_stats s WHERE s.game_id = game.game_id)
            LIMIT 5
        """,
    ),
    # Two rows describing one game under two different game_id values.
    #
    # The doubleheader suffix is part of the key, not an afterthought. A season
    # contains 1,000 groups that share a date and both team codes, and every one
    # of them is a legitimate doubleheader: 2010-05-18 played LG-HT twice, at 잠실
    # and at 대전, and those are two games. Keying on date and teams alone would
    # report 1,000 violations that are all real baseball. Keying on the suffix
    # as well leaves the genuine duplicate, which is the same game reached through
    # a different team order -- 19820327MBSS0 and 19820327SSMB0.
    #
    # That shape is not a hypothetical. The 1982 corpus was loaded once with the
    # team order the answer set carries and once with the order
    # build_standard_game_id produces, which is the opposite convention, so all
    # 241 games of the season existed twice. The two halves agree on date, teams
    # and score and differ only in the identifier. Any tool that recomputes a
    # game_id from the teams will therefore re-create them, which is why this
    # check exists next to the data rather than inside the data.
    #
    # The unit is the pair, not the row, so the count is comparable against the
    # known backlog. Grouping on the raw team code reported 22 groups; grouping on
    # the franchise reports 1,161 -- 32 from 2010 and the rest from 2011-2018,
    # where every Heroes game exists twice, once under the era code and once
    # under the current one.
    #
    # That gap is the reason the keys are folded through _franchise_case. NX and
    # KH are one franchise, so a group whose two rows differ only in that column
    # is one game reached twice, and a check that cannot see it reports 22
    # against a database holding 1,161. The stored home_franchise_id and
    # away_franchise_id columns cannot be used for the same purpose: they are
    # NULL on 165 rows and wrong on others (20100310KIAHH0 carries
    # away_franchise_id 11, which is the Heroes franchise, while its away_team is
    # KIA). The code is the value the loader actually wrote, so the code is what
    # gets normalized.
    #
    # The last character is taken as SUBSTR(game_id, LENGTH(game_id), 1) and not
    # as SUBSTR(game_id, -1). The negative two-argument form returns the whole
    # string on PostgreSQL and only the last character on SQLite, so the shorter
    # spelling reads correctly against the SQLite the unit tests run on and
    # silently groups by nothing in production. This check was written that way,
    # passed its tests, and reported 0 duplicate pairs against a database that
    # has 22. Any cross-dialect function in this file needs the same care.
    #
    # This one is a failure rather than a warning. Unlike a missing boxscore,
    # which is what the source does not publish and no crawl can change, a
    # duplicate is ours: it was created by loading, it inflates every count that
    # groups by game, and deleting it loses nothing.
    _SqlCheck(
        check_id="game_duplicate_identifiers",
        description="Games present twice under different game_id values (counted per pair)",
        table="game",
        required_columns=("game_id", "game_date", "home_team", "away_team"),
        count_sql=f"""
            SELECT COUNT(*)
            FROM (
                SELECT 1
                FROM game
                WHERE game_date IS NOT NULL
                  AND home_team IS NOT NULL
                  AND away_team IS NOT NULL
                GROUP BY game_date, {_franchise_case("home_team")}, {_franchise_case("away_team")},
                         SUBSTR(game_id, LENGTH(game_id), 1)
                HAVING COUNT(*) > 1 AND COUNT(DISTINCT game_id) > 1
            ) duplicated
        """,  # noqa: S608 - fragment is generated from iter_team_history, not input
        sample_sql=f"""
            SELECT MIN(game_id)
            FROM game
            WHERE game_date IS NOT NULL
              AND home_team IS NOT NULL
              AND away_team IS NOT NULL
            GROUP BY game_date, {_franchise_case("home_team")}, {_franchise_case("away_team")},
                     SUBSTR(game_id, LENGTH(game_id), 1)
            HAVING COUNT(*) > 1 AND COUNT(DISTINCT game_id) > 1
            LIMIT 5
        """,  # noqa: S608 - fragment is generated from iter_team_history, not input
    ),
)
