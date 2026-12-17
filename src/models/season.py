"""KBO Season metadata model."""

from __future__ import annotations

from datetime import date

from sqlalchemy import Date, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from .base import Base, TimestampMixin


class KboSeason(Base, TimestampMixin):
    """Represents a specific KBO season (e.g., 2024 Regular Season).

    Mirrors `Docs/schema/KBO_시즌별 메타 테이블 제약조건.csv`.

    ``(season_year, league_type_code)`` is the season's real identity;
    ``season_id`` is a surrogate that three writers used to mint under three
    different conventions. The unique constraint is what keeps that from
    happening again -- see ``src.repositories.season_repository``.
    """

    __tablename__ = "kbo_seasons"
    __table_args__ = (UniqueConstraint("season_year", "league_type_code", name="uq_kbo_seasons_year_code"),)

    season_id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="PK, 기본 키")
    season_year: Mapped[int] = mapped_column(Integer, nullable=False, comment="시즌 연도")
    league_type_code: Mapped[int] = mapped_column(Integer, nullable=False, comment="시즌 종류 코드")
    league_type_name: Mapped[str] = mapped_column(String(50), nullable=False, comment="시즌 종류 이름")
    start_date: Mapped[date | None] = mapped_column(Date, nullable=True, comment="시즌 시작일")
    end_date: Mapped[date | None] = mapped_column(Date, nullable=True, comment="시즌 종료일")

    def __repr__(self) -> str:
        """Return a string representation of this object."""
        return f"<KboSeason(season_id={self.season_id}, year={self.season_year}, name='{self.league_type_name}')>"
