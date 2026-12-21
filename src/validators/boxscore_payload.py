"""Structural validation of game boxscore payloads.

The check is shared by the boxscore import CLI and the historical backfill
service, so it lives here rather than in either caller: a service importing the
CLI just to reach a pure payload check is a layering inversion, and a copy in
each caller would let the two disagree about what "complete" means.
"""

from __future__ import annotations

from typing import Any


def validate_boxscore_payload(data: dict[str, Any], *, strict: bool = True) -> tuple[bool, str | None]:
    """Validate extracted boxscore data structure and completeness.

    Args:
        data: Game-detail payload assembled from an HTML or JSON boxscore.
        strict: When true, a payload without hitters or pitchers on either side
            is rejected as incomplete. When false only the shape is checked, so
            a partially published boxscore can still be inspected.

    Returns:
        ``(is_valid, reason)``; ``reason`` is None when the payload is valid.

    """
    if not data or "teams" not in data:
        return False, "missing_teams_metadata"

    hitters = data.get("hitters", {})
    pitchers = data.get("pitchers", {})

    away_hitters = hitters.get("away", [])
    home_hitters = hitters.get("home", [])
    away_pitchers = pitchers.get("away", [])
    home_pitchers = pitchers.get("home", [])

    if strict:
        if not away_hitters or not home_hitters:
            return False, f"incomplete_hitters (away={len(away_hitters)}, home={len(home_hitters)})"
        if not away_pitchers or not home_pitchers:
            return False, f"incomplete_pitchers (away={len(away_pitchers)}, home={len(home_pitchers)})"

    return True, None
