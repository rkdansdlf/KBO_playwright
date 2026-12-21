"""Quarantined records model for storing and tracking invalid or corrupted data."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import JSON, DateTime, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class QuarantinedRecord(Base, TimestampMixin):
    """Storage for raw payloads that failed validation checks."""

    __tablename__ = "quarantined_records"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str | None] = mapped_column(String(20), nullable=True, index=True)
    entity_type: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True
    )  # 'batting', 'pitching', 'game', 'pbp'
    entity_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    rule_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)  # 'ERROR', 'WARNING'
    failure_reason: Mapped[str] = mapped_column(Text, nullable=False)
    raw_payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    source: Mapped[str] = mapped_column(String(64), nullable=False, default="kbo_official")
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="PENDING", index=True
    )  # 'PENDING', 'RECONCILED', 'DISCARDED'
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


__all__ = ["QuarantinedRecord"]
