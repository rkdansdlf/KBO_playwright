"""SQLAlchemy model for SLA metrics tracking data freshness."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class SlaMetrics(Base, TimestampMixin):
    """Tracks historical SLA checks and data freshness delays."""

    __tablename__ = "sla_metrics"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    check_time: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False)  # "game", "standings", "defense", "relay"
    sla_threshold_hours: Mapped[int] = mapped_column(Integer, nullable=False)
    actual_delay_hours: Mapped[float] = mapped_column(Float, nullable=False)
    is_violation: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    notes: Mapped[str | None] = mapped_column(String(500), nullable=True)
