"""Shared regex constants, dataclasses, and pure player/provider helpers for game relay persistence."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from src.models.game import GameEvent, GamePlayByPlay
    from src.services.game_write_contract import GameWriteContract, GameWriteSource

logger = logging.getLogger(__name__)

_OFFENSIVE_RELAY_ROLE_RE = re.compile(r"^(?P<role>\d+번타자|[123]루주자|대타|대주자|지명타자)\s+(?P<name>.+)$")
_DEFENSIVE_RELAY_ROLE_RE = re.compile(
    r"^(?P<role>투수|포수|1루수|2루수|3루수|유격수|좌익수|중견수|우익수)\s+(?P<name>.+)$",
)
_DEFENSIVE_RELAY_TARGET_RE = re.compile(r"^(?:투수|포수|1루수|2루수|3루수|유격수|좌익수|중견수|우익수)\b")
_RELAY_TURN_NOISE_RE = re.compile(r"^\d+회(?:초|말)\s+\d+번타순\b")
_RELAY_DECISION_LABELS = ("승리투수", "패전투수", "세이브", "홀드")


def _coerce_player_id(value: object) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def _relay_text_indicates_defense_side(text_value: str, play_description: object = None) -> bool:
    description = " ".join(str(play_description or "").strip().split())
    if not description:
        return False
    if "수비위치 변경" in description:
        return True
    if "(으)로 교체" not in description:
        return False

    source_is_defensive = _DEFENSIVE_RELAY_ROLE_RE.match(text_value) is not None
    if source_is_defensive:
        return True

    _, _, target = description.partition(":")
    return bool(_DEFENSIVE_RELAY_TARGET_RE.match(target.strip()))


def _relay_player_resolution_context(
    name: object,
    play_description: object = None,
) -> tuple[str, str, bool | None] | None:
    text_value = " ".join(str(name or "").strip().split())
    if not text_value:
        return None
    if _RELAY_TURN_NOISE_RE.match(text_value):
        return None
    if any(text_value.startswith(label) for label in _RELAY_DECISION_LABELS):
        return None

    offensive_match = _OFFENSIVE_RELAY_ROLE_RE.match(text_value)
    if offensive_match:
        side = "defense" if _relay_text_indicates_defense_side(text_value, play_description) else "offense"
        return offensive_match.group("name").strip(), side, False

    defensive_match = _DEFENSIVE_RELAY_ROLE_RE.match(text_value)
    if defensive_match:
        role = defensive_match.group("role")
        return defensive_match.group("name").strip(), "defense", role == "투수"

    return text_value, "offense", False


def _duplicate_provider_count(events: list[dict[str, Any]], raw_pbp_rows: list[dict[str, Any]]) -> int:
    seen: set[str] = set()
    duplicates = 0
    for row in [*events, *raw_pbp_rows]:
        provider_log_id = str(row.get("provider_log_id") or "").strip()
        if not provider_log_id:
            continue
        if provider_log_id in seen:
            duplicates += 1
        seen.add(provider_log_id)
    return duplicates


@dataclass
class _RelayValidationResult:
    status: str
    error_reason: str | None
    live_warnings: list[Any]


@dataclass
class _RelayResolutionContext:
    resolver: Any
    season_year: int | None
    away_team_code: str | None
    home_team_code: str | None

    def offense_team(self, half: str | None) -> str | None:
        """Handle the offense team operation.

        Args:
            half: Half.
            half: Half.
            half: Half.

        Returns:
            The result of the operation.

        """
        if half == "top":
            return self.away_team_code
        if half == "bottom":
            return self.home_team_code
        return None

    def defense_team(self, half: str | None) -> str | None:
        """Handle the defense team operation.

        Args:
            half: Half.
            half: Half.
            half: Half.

        Returns:
            The result of the operation.

        """
        if half == "top":
            return self.home_team_code
        if half == "bottom":
            return self.away_team_code
        return None

    def resolve_participant(
        self,
        name: str | None,
        team_code: str | None,
        *,
        is_pitcher: bool | None = None,
    ) -> tuple[int | None, str | None, str | None]:
        """Resolve participant.

        Args:
            name: Name.
            team_code: Team Code.
            is_pitcher: Is Pitcher.
            name: Name.
            team_code: Team Code.
            is_pitcher: Is Pitcher.
            name: Name.
            team_code: Team Code.
            is_pitcher: Is Pitcher.

        Returns:
            Tuple result.

        """
        if self.resolver is None or not name or not team_code or not self.season_year:
            return None, None, None
        try:
            pid = self.resolver.resolve_id(name, team_code, self.season_year, is_pitcher=is_pitcher)
        except (SQLAlchemyError, RuntimeError, ValueError, TypeError) as exc:
            logger.warning("Player ID resolution encountered exception: %s", exc)
            return None, "error", "resolve_exception"
        if pid is None:
            return None, "unresolved", f"no_match_{team_code}_{self.season_year}"
        return _coerce_player_id(pid), "resolved", f"name_match_{team_code}_{self.season_year}"


@dataclass
class ValidationMetricsData:
    """ValidationMetricsData class."""

    validation_status: str
    source_name: str | None = None
    error_reason: str | None = None
    events: list[dict[str, Any]] | None = None
    raw_pbp_rows: list[dict[str, Any]] | None = None
    parser_version: str | None = None
    source_schema_version: str | None = None
    payload_hash: str | None = None
    payload_hash_full: str | None = None
    evidence: dict[str, Any] | None = None
    notes: str | None = None
    valid_event_rows: list[dict[str, Any]] | None = None
    live_warnings: list[Any] | None = None


@dataclass
class RelayValidationInput:
    """RelayValidationInput class."""

    events: list[dict[str, Any]] | None = None
    raw_pbp_rows: list[dict[str, Any]] | None = None
    valid_event_rows: list[dict[str, Any]] | None = None


@dataclass
class PlayerResolutionContext:
    """PlayerResolutionContext class."""

    batter_name: str | None = None
    resolved_batter_name: str | None = None
    batter_team: str | None = None
    batter_confidence: str | None = None
    batter_reason: str | None = None
    pitcher_name: str | None = None
    pitcher_team: str | None = None
    pitcher_confidence: str | None = None
    pitcher_reason: str | None = None


@dataclass
class RelaySaveOptions:
    """RelaySaveOptions class."""

    source_name: str | None = None
    notes: str | None = None
    allow_derived_pbp: bool = True
    write_contract: GameWriteContract | None = None
    source_stage: str = "relay"
    source_crawler: str = "RelayCrawler"
    source_reason: str = "relay_recovery"
    parser_version: str | None = None
    source_schema_version: str | None = None
    payload_hash: str | None = None
    source_payload: object | None = None
    game_lifecycle_state: str | None = None


@dataclass
class RelayRowReplaceContext:
    """RelayRowReplaceContext class."""

    pbp_rows: list[GamePlayByPlay]
    event_rows: list[GameEvent]
    source: GameWriteSource
    write_contract: GameWriteContract | None


__all__ = [
    "_DEFENSIVE_RELAY_ROLE_RE",
    "_DEFENSIVE_RELAY_TARGET_RE",
    "_OFFENSIVE_RELAY_ROLE_RE",
    "_RELAY_DECISION_LABELS",
    "_RELAY_TURN_NOISE_RE",
    "_RelayResolutionContext",
    "_RelayValidationResult",
    "_coerce_player_id",
    "_duplicate_provider_count",
    "_relay_player_resolution_context",
    "_relay_text_indicates_defense_side",
    "PlayerResolutionContext",
    "RelayRowReplaceContext",
    "RelaySaveOptions",
    "RelayValidationInput",
    "ValidationMetricsData",
]
