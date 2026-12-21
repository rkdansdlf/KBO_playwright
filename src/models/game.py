"""데이터 모델: game."""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.types import OracleCompatibleTime
from src.models.base import Base, TimestampMixin


class Game(Base, TimestampMixin):
    """KBO Game basic information."""

    __tablename__ = "game"

    __table_args__ = (UniqueConstraint("game_id", name="uq_game_game_id"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), nullable=False)
    game_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    stadium: Mapped[str | None] = mapped_column(String(50))
    home_team: Mapped[str | None] = mapped_column(String(20))  # Team Code
    away_team: Mapped[str | None] = mapped_column(String(20))
    home_score: Mapped[int | None] = mapped_column(Integer)
    away_score: Mapped[int | None] = mapped_column(Integer)
    away_pitcher: Mapped[str | None] = mapped_column(String(30))
    home_pitcher: Mapped[str | None] = mapped_column(String(30))
    winning_team: Mapped[str | None] = mapped_column(String(20))
    winning_score: Mapped[int | None] = mapped_column(Integer)
    season_id: Mapped[int | None] = mapped_column(Integer, index=True)
    game_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    game_lifecycle_state: Mapped[str | None] = mapped_column(String(32), nullable=True)
    is_primary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default="1")

    # Canonical/Franchise IDs for stable analysis
    home_franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    away_franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    winning_franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # Relationships
    summary = relationship("GameSummary", back_populates="game")
    plays = relationship("GamePlayByPlay", back_populates="game")
    metadata_entry = relationship("GameMetadata", back_populates="game", uselist=False)
    innings = relationship("GameInningScore", back_populates="game")
    lineups = relationship("GameLineup", back_populates="game")
    batting_stats = relationship("GameBattingStat", back_populates="game")
    pitching_stats = relationship("GamePitchingStat", back_populates="game")
    events = relationship("GameEvent", back_populates="game")
    aliases = relationship("GameIdAlias", back_populates="canonical_game")
    validation_metrics = relationship("GameValidationMetrics", back_populates="game", uselist=False)
    highlights = relationship("GameHighlight", back_populates="game", cascade="all, delete-orphan")


class GameIdAlias(Base, TimestampMixin):
    """Alternate source IDs that resolve to the canonical KBO legacy game_id."""

    __tablename__ = "game_id_aliases"

    alias_game_id: Mapped[str] = mapped_column(String(20), primary_key=True)
    canonical_game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, index=True
    )
    source: Mapped[str | None] = mapped_column(String(50))
    reason: Mapped[str | None] = mapped_column(String(120))

    canonical_game = relationship("Game", back_populates="aliases")


class GameSummary(Base, TimestampMixin):
    """Summary of game results (pitcher decisions, home runs, etc.)."""

    __tablename__ = "game_summary"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, index=True
    )
    summary_type: Mapped[str | None] = mapped_column(String(50))
    player_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True, index=True
    )
    player_name: Mapped[str | None] = mapped_column(String(50))
    detail_text: Mapped[str | None] = mapped_column(Text)

    game = relationship("Game", back_populates="summary")


class GamePlayByPlay(Base, TimestampMixin):
    """Detailed event logs (play-by-play)."""

    __tablename__ = "game_play_by_play"
    __table_args__ = (
        Index("idx_pbp_game_inning", "game_id", "inning", "inning_half"),
        Index("idx_pbp_player_game", "player_id", "game_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    inning: Mapped[int | None] = mapped_column(Integer)
    inning_half: Mapped[str | None] = mapped_column(String(10))  # "초" or "말"
    pitcher_name: Mapped[str | None] = mapped_column(String(50))
    batter_name: Mapped[str | None] = mapped_column(String(50))
    play_description: Mapped[str | None] = mapped_column(String(1000))
    event_type: Mapped[str | None] = mapped_column(String(50))
    result: Mapped[str | None] = mapped_column(String(100))
    player_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True, index=True
    )
    resolver_confidence: Mapped[str | None] = mapped_column(String(16), nullable=True)
    resolver_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    unresolved_player_name: Mapped[str | None] = mapped_column(String(64), nullable=True)
    provider_log_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_row_index: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source_name: Mapped[str | None] = mapped_column(String(32), nullable=True)

    game = relationship("Game", back_populates="plays")


class GameMetadata(Base, TimestampMixin):
    """Captured metadata for a game (attendance, times, etc.)."""

    __tablename__ = "game_metadata"

    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), primary_key=True)
    stadium_code: Mapped[str | None] = mapped_column(String(30))
    stadium_name: Mapped[str | None] = mapped_column(String(64))
    attendance: Mapped[int | None] = mapped_column(Integer)
    start_time: Mapped[time | None] = mapped_column(OracleCompatibleTime())
    end_time: Mapped[time | None] = mapped_column(OracleCompatibleTime())
    game_time_minutes: Mapped[int | None] = mapped_column(Integer)
    weather: Mapped[str | None] = mapped_column(String(32))
    source_payload: Mapped[dict[str, Any] | None] = mapped_column(JSON)

    game = relationship("Game", back_populates="metadata_entry")


class GameInningScore(Base, TimestampMixin):
    """Line score broken down by inning for each side."""

    __tablename__ = "game_inning_scores"
    __table_args__ = (UniqueConstraint("game_id", "team_side", "inning", name="uq_game_inning_team"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)  # away/home
    team_code: Mapped[str | None] = mapped_column(String(10))
    franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    canonical_team_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    inning: Mapped[int] = mapped_column(Integer, nullable=False)
    runs: Mapped[int | None] = mapped_column(Integer, default=0)
    is_extra: Mapped[bool | None] = mapped_column(Boolean, default=False)

    game = relationship("Game", back_populates="innings")


class GameLineup(Base, TimestampMixin):
    """Lineup order and defensive position snapshot."""

    __tablename__ = "game_lineups"
    __table_args__ = (
        UniqueConstraint("game_id", "team_side", "appearance_seq", name="uq_game_lineup_entry"),
        Index("idx_gl_player_id", "player_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10))
    franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    canonical_team_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    player_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    uniform_no: Mapped[str | None] = mapped_column(String(10))
    batting_order: Mapped[int | None] = mapped_column(Integer)
    position: Mapped[str | None] = mapped_column(String(8))
    standard_position: Mapped[str | None] = mapped_column(String(10))
    is_starter: Mapped[bool | None] = mapped_column(Boolean, default=False)
    appearance_seq: Mapped[int] = mapped_column(Integer, nullable=False)
    notes: Mapped[str | None] = mapped_column(Text)

    game = relationship("Game", back_populates="lineups")


class GameBattingStat(Base, TimestampMixin):
    """Per-player batting metrics for a single game."""

    __tablename__ = "game_batting_stats"
    __table_args__ = (
        UniqueConstraint("game_id", "player_id", name="uq_game_batting_player"),
        Index("idx_gbs_player_id", "player_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10))
    franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    canonical_team_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    player_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    uniform_no: Mapped[str | None] = mapped_column(String(10))
    batting_order: Mapped[int | None] = mapped_column(Integer)
    is_starter: Mapped[bool | None] = mapped_column(Boolean, default=False)
    appearance_seq: Mapped[int] = mapped_column(Integer, nullable=False)
    position: Mapped[str | None] = mapped_column(String(8))
    standard_position: Mapped[str | None] = mapped_column(String(10))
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
    sacrifice_hits: Mapped[int | None] = mapped_column(Integer, default=0)
    sacrifice_flies: Mapped[int | None] = mapped_column(Integer, default=0)
    gdp: Mapped[int | None] = mapped_column(Integer, default=0)
    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)
    iso: Mapped[float | None] = mapped_column(Float)
    babip: Mapped[float | None] = mapped_column(Float)
    extra_stats: Mapped[dict[str, Any] | None] = mapped_column(JSON)

    game = relationship("Game", back_populates="batting_stats")


class GamePitchingStat(Base, TimestampMixin):
    """Per-player pitching stats per game."""

    __tablename__ = "game_pitching_stats"
    __table_args__ = (
        UniqueConstraint("game_id", "player_id", name="uq_game_pitching_player"),
        Index("idx_gps_player_id", "player_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10))
    franchise_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    canonical_team_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    player_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    uniform_no: Mapped[str | None] = mapped_column(String(10))
    is_starting: Mapped[bool | None] = mapped_column(Boolean, default=False)
    appearance_seq: Mapped[int] = mapped_column(Integer, nullable=False)
    standard_position: Mapped[str | None] = mapped_column(String(10))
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
    hit_batters: Mapped[int | None] = mapped_column(Integer, default=0)
    wild_pitches: Mapped[int | None] = mapped_column(Integer, default=0)
    balks: Mapped[int | None] = mapped_column(Integer, default=0)
    wins: Mapped[int | None] = mapped_column(Integer, default=0)
    losses: Mapped[int | None] = mapped_column(Integer, default=0)
    saves: Mapped[int | None] = mapped_column(Integer, default=0)
    holds: Mapped[int | None] = mapped_column(Integer, default=0)
    decision: Mapped[str | None] = mapped_column(String(2))
    era: Mapped[float | None] = mapped_column(Float)
    whip: Mapped[float | None] = mapped_column(Float)
    k_per_nine: Mapped[float | None] = mapped_column(Float)
    bb_per_nine: Mapped[float | None] = mapped_column(Float)
    kbb: Mapped[float | None] = mapped_column(Float)
    extra_stats: Mapped[dict[str, Any] | None] = mapped_column(JSON)

    game = relationship("Game", back_populates="pitching_stats")


class GameEvent(Base, TimestampMixin):
    """Normalized Play-by-Play events."""

    __tablename__ = "game_events"
    __table_args__ = (
        UniqueConstraint("game_id", "event_seq", name="uq_game_event_seq"),
        Index("idx_ge_game_event_type", "game_id", "event_type"),
        Index("idx_ge_batter_game", "batter_id", "game_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False)
    event_seq: Mapped[int] = mapped_column(Integer, nullable=False)
    inning: Mapped[int | None] = mapped_column(Integer)
    inning_half: Mapped[str | None] = mapped_column(String(6))
    outs: Mapped[int | None] = mapped_column(Integer)
    batter_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True, index=True
    )
    batter_name: Mapped[str | None] = mapped_column(String(64))
    pitcher_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=True, index=True
    )
    pitcher_name: Mapped[str | None] = mapped_column(String(64))
    description: Mapped[str | None] = mapped_column(Text)
    event_type: Mapped[str | None] = mapped_column(String(32))
    result_code: Mapped[str | None] = mapped_column(Text)
    rbi: Mapped[int | None] = mapped_column(Integer)
    bases_before: Mapped[str | None] = mapped_column(String(3))
    bases_after: Mapped[str | None] = mapped_column(String(3))

    # Dedup & Traceability
    provider_log_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_row_index: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # At-Bat Grouping (Phase 2 preparation)
    at_bat_seq: Mapped[int | None] = mapped_column(Integer, nullable=True)
    at_bat_event_role: Mapped[str | None] = mapped_column(String(16), nullable=True)
    at_bat_confidence: Mapped[str | None] = mapped_column(String(16), nullable=True)

    # Pitch Count
    balls: Mapped[int | None] = mapped_column(Integer, nullable=True, default=0)
    strikes: Mapped[int | None] = mapped_column(Integer, nullable=True, default=0)

    # WPA & State Columns
    wpa: Mapped[float | None] = mapped_column(Float)
    win_expectancy_before: Mapped[float | None] = mapped_column(Float)
    win_expectancy_after: Mapped[float | None] = mapped_column(Float)
    score_diff: Mapped[int | None] = mapped_column(Integer)  # Home - Away
    base_state: Mapped[int | None] = mapped_column(Integer)  # Bitmask
    home_score: Mapped[int | None] = mapped_column(Integer)
    away_score: Mapped[int | None] = mapped_column(Integer)

    extra_json: Mapped[dict[str, Any] | None] = mapped_column(JSON)

    game = relationship("Game", back_populates="events")


class GameValidationMetrics(Base, TimestampMixin):
    """Per-game validation and relay-source tracking metrics."""

    __tablename__ = "game_validation_metrics"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, unique=True
    )
    validation_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending_live")
    previous_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source_used: Mapped[str | None] = mapped_column(String(16), nullable=True)
    fallback_trigger_count: Mapped[int | None] = mapped_column(Integer, default=0)
    fallback_trigger_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_fallback_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    duplicate_event_count: Mapped[int | None] = mapped_column(Integer, default=0)
    unclassified_event_count: Mapped[int | None] = mapped_column(Integer, default=0)
    finish_mismatch_count: Mapped[int | None] = mapped_column(Integer, default=0)
    last_successful_event_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    parser_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source_schema_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    payload_hash: Mapped[str | None] = mapped_column(String(16), nullable=True)
    payload_hash_full: Mapped[str | None] = mapped_column(String(64), nullable=True)
    evidence_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)

    game = relationship("Game", back_populates="validation_metrics")


class GameHighlight(Base, TimestampMixin):
    """Highlight plays / moments for a game computed from play-by-play events."""

    __tablename__ = "game_highlights"
    __table_args__ = (UniqueConstraint("game_id", "highlight_type", "event_seq", name="uq_game_highlight_event"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, index=True
    )
    event_seq: Mapped[int | None] = mapped_column(Integer, nullable=True)  # Can be null for summary-level highlights
    inning: Mapped[int | None] = mapped_column(Integer, nullable=True)
    inning_half: Mapped[str | None] = mapped_column(String(10), nullable=True)
    highlight_type: Mapped[str] = mapped_column(
        String(32), nullable=False
    )  # "BIG_PLAY", "LEAD_CHANGE", "WALK_OFF", "CLUTCH", etc.
    description: Mapped[str] = mapped_column(Text, nullable=False)
    wpa: Mapped[float | None] = mapped_column(Float, nullable=True)
    importance_score: Mapped[float] = mapped_column(
        Float, nullable=False, default=0.0
    )  # Used to rank highlights within a game
    tags: Mapped[dict[str, Any] | None] = mapped_column(
        JSON, nullable=True
    )  # e.g., ["홈런", "역전", "끝내기", "만루", "병살"]

    game = relationship("Game", back_populates="highlights")


class PlayerGameBatting(Base, TimestampMixin):
    """Per-player batting aggregation across a single game."""

    __tablename__ = "player_game_batting"
    __table_args__ = (UniqueConstraint("game_id", "player_id", name="uq_player_game_batting"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, index=True
    )
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10))
    batting_order: Mapped[int | None] = mapped_column(Integer)
    appearance_seq: Mapped[int | None] = mapped_column(Integer)
    position: Mapped[str | None] = mapped_column(String(8))
    is_starter: Mapped[bool | None] = mapped_column(Boolean, default=False)
    source: Mapped[str | None] = mapped_column(String(16))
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
    sacrifice_hits: Mapped[int | None] = mapped_column(Integer, default=0)
    sacrifice_flies: Mapped[int | None] = mapped_column(Integer, default=0)
    gdp: Mapped[int | None] = mapped_column(Integer, default=0)
    avg: Mapped[float | None] = mapped_column(Float)
    obp: Mapped[float | None] = mapped_column(Float)
    slg: Mapped[float | None] = mapped_column(Float)
    ops: Mapped[float | None] = mapped_column(Float)
    iso: Mapped[float | None] = mapped_column(Float)
    babip: Mapped[float | None] = mapped_column(Float)
    extra_stats: Mapped[dict[str, Any] | None] = mapped_column(JSON)


class PlayerGamePitching(Base, TimestampMixin):
    """Per-player pitching aggregation across a single game."""

    __tablename__ = "player_game_pitching"
    __table_args__ = (UniqueConstraint("game_id", "player_id", name="uq_player_game_pitching"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str] = mapped_column(
        String(20), ForeignKey("game.game_id", ondelete="CASCADE"), nullable=False, index=True
    )
    player_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("player_basic.player_id", ondelete="RESTRICT"), nullable=False, index=True
    )
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_side: Mapped[str] = mapped_column(String(5), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10))
    is_starting: Mapped[bool | None] = mapped_column(Boolean, default=False)
    appearance_seq: Mapped[int | None] = mapped_column(Integer)
    source: Mapped[str | None] = mapped_column(String(16))
    innings_outs: Mapped[int | None] = mapped_column(Integer, default=0)
    hits_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    earned_runs: Mapped[int | None] = mapped_column(Integer, default=0)
    home_runs_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    walks_allowed: Mapped[int | None] = mapped_column(Integer, default=0)
    strikeouts: Mapped[int | None] = mapped_column(Integer, default=0)
    hit_batters: Mapped[int | None] = mapped_column(Integer, default=0)
    wild_pitches: Mapped[int | None] = mapped_column(Integer, default=0)
    balks: Mapped[int | None] = mapped_column(Integer, default=0)
    wins: Mapped[int | None] = mapped_column(Integer, default=0)
    losses: Mapped[int | None] = mapped_column(Integer, default=0)
    saves: Mapped[int | None] = mapped_column(Integer, default=0)
    holds: Mapped[int | None] = mapped_column(Integer, default=0)
    decision: Mapped[str | None] = mapped_column(String(2))
    batters_faced: Mapped[int | None] = mapped_column(Integer, default=0)
    era: Mapped[float | None] = mapped_column(Float)
    whip: Mapped[float | None] = mapped_column(Float)
    fip: Mapped[float | None] = mapped_column(Float)
    k_per_nine: Mapped[float | None] = mapped_column(Float)
    bb_per_nine: Mapped[float | None] = mapped_column(Float)
    kbb: Mapped[float | None] = mapped_column(Float)
    extra_stats: Mapped[dict[str, Any] | None] = mapped_column(JSON)
