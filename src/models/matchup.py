"""데이터 모델: matchup."""

from __future__ import annotations

from decimal import Decimal

from sqlalchemy import (
    Float,
    ForeignKey,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class BatterTeamSplit(Base, TimestampMixin):
    """Batting statistics aggregated by opposing team."""

    __tablename__ = "matchup_batter_team_split"
    __table_args__ = (
        UniqueConstraint(
            "season_year",
            "league_type_code",
            "player_id",
            "team_code",
            "opponent_team_code",
            name="uq_batter_team_split",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    league_type_code: Mapped[int] = mapped_column(Integer, nullable=False)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_code: Mapped[str] = mapped_column(String(20), nullable=False)
    opponent_team_code: Mapped[str] = mapped_column(String(20), nullable=False)

    # Aggregated Stats
    games: Mapped[int | None] = mapped_column(Integer, default=0)
    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    runs: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    doubles: Mapped[int | None] = mapped_column(Integer, default=0)
    triples: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    rbi: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    intentional_walks: Mapped[int | None] = mapped_column(Integer, default=0)
    hbp: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)
    stolen_bases: Mapped[int | None] = mapped_column(Integer, default=0)
    caught_stealing: Mapped[int | None] = mapped_column(Integer, default=0)
    gdp: Mapped[int | None] = mapped_column(Integer, default=0)

    # Derived Stats
    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class PitcherTeamSplit(Base, TimestampMixin):
    """Pitching statistics aggregated by opposing team."""

    __tablename__ = "matchup_pitcher_team_split"
    __table_args__ = (
        UniqueConstraint(
            "season_year",
            "league_type_code",
            "player_id",
            "team_code",
            "opponent_team_code",
            name="uq_pitcher_team_split",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    league_type_code: Mapped[int] = mapped_column(Integer, nullable=False)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_code: Mapped[str] = mapped_column(String(20), nullable=False)
    opponent_team_code: Mapped[str] = mapped_column(String(20), nullable=False)

    # Aggregated Stats
    games: Mapped[int | None] = mapped_column(Integer, default=0)
    innings_outs: Mapped[int | None] = mapped_column(Integer, default=0)
    innings_pitched: Mapped[Decimal | None] = mapped_column(Numeric(5, 3))
    batters_faced: Mapped[int | None] = mapped_column(Integer, default=0)
    pitches: Mapped[int | None] = mapped_column(Integer, default=0)
    hits_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    earned_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    walks_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)

    # Derived Stats
    era: Mapped[float | None] = mapped_column(Float)
    whip: Mapped[float | None] = mapped_column(Float)


class BatterStadiumSplit(Base, TimestampMixin):
    """Batting statistics aggregated by stadium."""

    __tablename__ = "matchup_batter_stadium_split"
    __table_args__ = (
        UniqueConstraint(
            "season_year",
            "league_type_code",
            "player_id",
            "team_code",
            "stadium_name",
            name="uq_batter_stadium_split",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    league_type_code: Mapped[int] = mapped_column(Integer, nullable=False)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_code: Mapped[str] = mapped_column(String(20), nullable=False)
    stadium_name: Mapped[str] = mapped_column(String(100), nullable=False)

    games: Mapped[int | None] = mapped_column(Integer, default=0)
    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    runs: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    doubles: Mapped[int | None] = mapped_column(Integer, default=0)
    triples: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    rbi: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)

    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class BatterVsStarter(Base, TimestampMixin):
    """Batting stat heuristic evaluating player performance in games where a specific pitcher started."""

    __tablename__ = "matchup_batter_vs_starter"
    __table_args__ = (
        UniqueConstraint("season_year", "league_type_code", "player_id", "pitcher_name", name="uq_batter_vs_starter"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    league_type_code: Mapped[int] = mapped_column(Integer, nullable=False)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    pitcher_name: Mapped[str] = mapped_column(
        String(64), nullable=False
    )  # Only string available commonly for opposing starter

    games: Mapped[int | None] = mapped_column(Integer, default=0)
    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)

    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class MatchupBvP(Base, TimestampMixin):
    """Precise Batter vs Pitcher statistics aggregated from play-by-play."""

    __tablename__ = "matchup_bvp"
    __table_args__ = (UniqueConstraint("batter_id", "pitcher_id", name="uq_matchup_bvp"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    batter_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    batter_name: Mapped[str | None] = mapped_column(String(64))
    pitcher_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    pitcher_name: Mapped[str | None] = mapped_column(String(64))

    # Aggregated Stats
    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    doubles: Mapped[int | None] = mapped_column(Integer, default=0)
    triples: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    rbi: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    hbp: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)
    sacrifice_flies: Mapped[int | None] = mapped_column(Integer, default=0)

    # Derived
    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class BatterSplit(Base, TimestampMixin):
    """Situational splits for batters (RISP, vs LHP, vs RHP, etc.)."""

    __tablename__ = "matchup_batter_splits"
    __table_args__ = (UniqueConstraint("player_id", "season_year", "split_type", name="uq_batter_split"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    split_type: Mapped[str] = mapped_column(String(20), nullable=False)  # 'RISP', 'LHP', 'RHP'

    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    rbi: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)

    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class PitcherSplit(Base, TimestampMixin):
    """Situational splits for pitchers (vs LHB, vs RHB, RISP)."""

    __tablename__ = "matchup_pitcher_splits"
    __table_args__ = (UniqueConstraint("player_id", "season_year", "split_type", name="uq_pitcher_split"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    split_type: Mapped[str] = mapped_column(String(20), nullable=False)  # 'vsLHB', 'vsRHB', 'RISP'

    batters_faced: Mapped[int | None] = mapped_column(Integer, default=0)
    innings_outs: Mapped[int | None] = mapped_column(Integer, default=0)
    hits_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    walks_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)

    avg_against: Mapped[float | None] = mapped_column(Float)
    whip: Mapped[float | None] = mapped_column(Float)


class BatterHomeAwaySplit(Base, TimestampMixin):
    """Batting stats split by home vs away games."""

    __tablename__ = "matchup_batter_home_away"
    __table_args__ = (UniqueConstraint("player_id", "season_year", "location", name="uq_batter_home_away"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    location: Mapped[str] = mapped_column(String(4), nullable=False)  # 'HOME' or 'AWAY'

    games: Mapped[int | None] = mapped_column(Integer, default=0)
    plate_appearances: Mapped[int | None] = mapped_column(Integer, default=0)
    at_bats: Mapped[int | None] = mapped_column(Integer, default=0)
    hits: Mapped[int | None] = mapped_column(Integer, default=0)
    doubles: Mapped[int | None] = mapped_column(Integer, default=0)
    triples: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    rbi: Mapped[int | None] = mapped_column(Integer, default=0)
    walks: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)
    stolen_bases: Mapped[int | None] = mapped_column(Integer, default=0)
    caught_stealing: Mapped[int | None] = mapped_column(Integer, default=0)
    hbp: Mapped[int | None] = mapped_column(Integer, default=0)
    sacrifice_flies: Mapped[int | None] = mapped_column(Integer, default=0)

    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)


class PitcherHomeAwaySplit(Base, TimestampMixin):
    """Pitching stats split by home vs away games."""

    __tablename__ = "matchup_pitcher_home_away"
    __table_args__ = (UniqueConstraint("player_id", "season_year", "location", name="uq_pitcher_home_away"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    season_year: Mapped[int] = mapped_column(Integer, nullable=False)
    location: Mapped[str] = mapped_column(String(4), nullable=False)  # 'HOME' or 'AWAY'

    games: Mapped[int | None] = mapped_column(Integer, default=0)
    innings_outs: Mapped[int | None] = mapped_column(Integer, default=0)
    hits_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    walks_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)
    runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    earned_runs: Mapped[int | None] = mapped_column(Integer, default=0)

    era: Mapped[float | None] = mapped_column(Float)
    whip: Mapped[float | None] = mapped_column(Float)
    avg_against: Mapped[float | None] = mapped_column(Float)
