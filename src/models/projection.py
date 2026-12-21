"""Player projection ORM model for storing forecast metrics with parameter lineage."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from sqlalchemy import JSON, Float, Integer, Numeric, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class PlayerProjection(Base, TimestampMixin):
    """Storage for projected season statistics with full reproducibility lineage."""

    __tablename__ = "player_projections"
    __table_args__ = (
        UniqueConstraint("target_season", "player_id", "position_type", "version", name="uq_player_projection"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    target_season: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    player_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    player_name: Mapped[str] = mapped_column(String(64), nullable=False)
    team_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    position_type: Mapped[str] = mapped_column(String(16), nullable=False)  # 'HITTER', 'PITCHER'
    age: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # Core forecast metrics
    projected_pa: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_ip: Mapped[Decimal | None] = mapped_column(Numeric(6, 2), nullable=True)
    projected_avg: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_obp: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_slg: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_ops: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_woba: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_era: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_fip: Mapped[float | None] = mapped_column(Float, nullable=True)
    projected_whip: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Full stats dictionary & Lineage
    projected_stats: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    weights_used: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    regression_params: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    version: Mapped[str] = mapped_column(String(32), nullable=False, default="marcel-v1")


__all__ = ["PlayerProjection"]
