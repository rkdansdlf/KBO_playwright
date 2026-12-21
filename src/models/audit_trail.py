"""Audit trail model for tracking data corrections, multi-source reconciliations, and lineage."""

from __future__ import annotations

from typing import Any

from sqlalchemy import JSON, Float, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from src.models.base import Base, TimestampMixin


class CorrectionAuditTrail(Base, TimestampMixin):
    """Audit log for automated corrections and data reconciliations."""

    __tablename__ = "correction_audit_trail"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    game_id: Mapped[str | None] = mapped_column(String(20), nullable=True, index=True)
    entity_type: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True
    )  # 'game', 'batting', 'pitching', 'pbp'
    entity_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    field_name: Mapped[str] = mapped_column(String(64), nullable=False)
    raw_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_source: Mapped[str] = mapped_column(String(64), nullable=False)
    corrected_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    corrected_source: Mapped[str] = mapped_column(String(64), nullable=False)
    correction_reason: Mapped[str] = mapped_column(Text, nullable=False)
    confidence: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    extra_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)


__all__ = ["CorrectionAuditTrail"]
