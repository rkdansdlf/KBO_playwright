"""Parsing of Naver relay segments into events and legacy inning structures.

The parser works on payloads only: it is handed the relay segments and the WPA
callback, and it returns event and PBP rows. Keeping it apart from the crawler
means the parsing rules can be read and tested without a transport, and the
callback stays injectable so ``RelayCrawler`` keeps owning how WPA is applied.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from typing import TYPE_CHECKING, Any

from src.crawlers.relay_models import (
    PARSER_VERSION,
    SOURCE_SCHEMA_VERSION,
    NaverEventContext,
    NaverHeaderRowContext,
    NaverPbpRowContext,
    NaverSegmentIdentity,
)
from src.services.wpa_transitions import format_base_string
from src.utils.relay_text import (
    advance_pitch_count,
    detect_relay_event_type,
    is_relay_result_event_text,
)
from src.utils.type_helpers import to_int

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = [
    "_events_to_legacy_innings",
    "_pbp_rows_to_legacy_innings",
    "build_inning_header_row",
    "build_naver_event",
    "build_naver_pbp_row",
    "classify_naver_segments",
    "compute_payload_hash",
    "finalize_payload",
    "handle_unparseable_segment",
    "parse_game_state",
    "parse_naver_payload",
    "parse_segment_inning_half",
    "process_naver_segment",
    "provider_log_id",
    "resolve_batter_pitcher",
]

logger = logging.getLogger(__name__)


def compute_payload_hash(text_relays: list[dict[str, Any]]) -> str:
    """Hash the raw relay segments so a payload can be identified after the fact."""
    raw = json.dumps(text_relays, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


def provider_log_id(
    identity: NaverSegmentIdentity,
) -> str:
    """Build the provider log id that names one segment or log entry."""
    text_hash = hashlib.sha256(str(identity.text or "").encode("utf-8")).hexdigest()[:10]
    half_token = (identity.half or "x")[:1]
    inning_token = identity.inning if identity.inning is not None else "x"
    return (
        f"naver:{identity.payload_hash[:12]}:{inning_token}{half_token}:"
        f"{identity.segment_index}:{identity.log_index}:{text_hash}"
    )


def parse_naver_payload(
    text_relays: list[dict[str, Any]],
    *,
    apply_wpa_transitions_fn: Callable[[list[dict[str, Any]]], None],
) -> dict[str, Any]:
    """Parse the relay segments into events and raw PBP rows."""
    parsed_events: list[dict[str, Any]] = []
    raw_pbp_rows: list[dict[str, Any]] = []
    sequence = 1
    payload_hash = compute_payload_hash(text_relays)

    processed_segments, raw_pbp_rows = classify_naver_segments(
        text_relays,
        payload_hash,
        raw_pbp_rows,
    )

    sorted_segments = sorted(
        processed_segments,
        key=lambda x: (
            x["_parsed_inn"],
            0 if x["_parsed_half"] == "top" else 1,
            -int(x["_parsed_index"]),
        ),
    )

    pbp_raw_index = len(raw_pbp_rows)
    for segment in sorted_segments:
        result = process_naver_segment(segment, payload_hash, pbp_raw_index, sequence)
        raw_pbp_rows.extend(result["raw_rows"])
        parsed_events.extend(result["events"])
        sequence = result["next_sequence"]
        pbp_raw_index = result["next_raw_index"]

    finalize_payload(parsed_events, apply_wpa_transitions_fn=apply_wpa_transitions_fn)

    return {
        "events": parsed_events,
        "raw_pbp_rows": raw_pbp_rows,
        "parser_version": PARSER_VERSION,
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "payload_hash": payload_hash,
    }


def classify_naver_segments(
    text_relays: list[dict[str, Any]],
    payload_hash: str,
    raw_pbp_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Annotate segments with their parsed position and collect unparseable ones."""
    processed_segments: list[dict[str, Any]] = []
    for index, segment in enumerate(text_relays):
        inn, half = parse_segment_inning_half(segment)
        if not inn or not half:
            handle_unparseable_segment(segment, index, payload_hash, raw_pbp_rows)
            continue
        segment["_parsed_index"] = index
        segment["_parsed_inn"] = inn
        segment["_parsed_half"] = half
        processed_segments.append(segment)
    return processed_segments, raw_pbp_rows


def handle_unparseable_segment(
    segment: dict[str, Any],
    index: int,
    payload_hash: str,
    raw_pbp_rows: list[dict[str, Any]],
) -> None:
    """Record a segment whose inning and half could not be read, or skip it."""
    title = str(segment.get("title", "") or "")
    if title:
        raw_pbp_rows.append(
            {
                "inning": None,
                "inning_half": None,
                "pitcher_name": None,
                "batter_name": None,
                "play_description": title,
                "event_type": "unclassified",
                "result": None,
                "provider_log_id": provider_log_id(
                    NaverSegmentIdentity(
                        payload_hash=payload_hash,
                        inning=None,
                        half=None,
                        segment_index=index,
                        log_index=-1,
                        text=title,
                    ),
                ),
                "source_row_index": len(raw_pbp_rows),
                "source_name": "naver",
            },
        )
    else:
        logger.debug("Skipping segment with unparseable inning/half and no title at index=%d", index)


def process_naver_segment(
    segment: dict[str, Any],
    payload_hash: str,
    pbp_raw_index: int,
    sequence: int,
) -> dict[str, Any]:
    """Turn one annotated segment into PBP rows and events."""
    inning, half = segment["_parsed_inn"], segment["_parsed_half"]
    segment_index = int(segment["_parsed_index"])
    segment_title = str(segment.get("title", "") or "")

    raw_rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []

    raw_rows.append(
        build_inning_header_row(
            NaverHeaderRowContext(
                payload_hash=payload_hash,
                inning=inning,
                half=half,
                segment_index=segment_index,
                segment_title=segment_title,
                row_index=pbp_raw_index,
            ),
        ),
    )
    pbp_raw_index += 1

    logs = segment.get("textOptions") or []
    count_key: object = None
    balls = 0
    strikes = 0
    for log_index, log in enumerate(logs):
        description = str(log.get("text") or "")
        if not description.strip():
            continue

        state = parse_game_state(log)
        batter_name, pitcher_name = resolve_batter_pitcher(log)

        batter_key = (inning, half, batter_name or segment_title or segment_index)
        if batter_key != count_key:
            count_key = batter_key
            balls = 0
            strikes = 0
        balls, strikes, _matched_pitch = advance_pitch_count(description, balls, strikes)

        pbp_result = build_naver_pbp_row(
            NaverPbpRowContext(
                payload_hash=payload_hash,
                inning=inning,
                half=half,
                segment_index=segment_index,
                log_index=log_index,
                description=description,
                pitcher_name=pitcher_name,
                batter_name=batter_name,
                row_index=pbp_raw_index,
            ),
        )
        current_pbp_index = pbp_raw_index
        pbp_raw_index += 1
        raw_rows.append(pbp_result)

        if not is_relay_result_event_text(description):
            continue

        event_log_id = provider_log_id(
            NaverSegmentIdentity(
                payload_hash=payload_hash,
                inning=inning,
                half=half,
                segment_index=segment_index,
                log_index=log_index,
                text=description,
            ),
        )
        event = build_naver_event(
            NaverEventContext(
                sequence=sequence,
                inning=inning,
                half=half,
                description=description,
                batter_name=batter_name,
                pitcher_name=pitcher_name,
                home_score=state["home_score"],
                away_score=state["away_score"],
                base_state=state["base_state"],
                outs=state["outs"],
                provider_log_id=event_log_id,
                source_row_index=current_pbp_index,
                balls=balls,
                strikes=strikes,
            ),
        )
        events.append(event)
        sequence += 1
        count_key = None
        balls = 0
        strikes = 0

    return {
        "raw_rows": raw_rows,
        "events": events,
        "next_sequence": sequence,
        "next_raw_index": pbp_raw_index,
    }


def build_inning_header_row(
    ctx: NaverHeaderRowContext,
) -> dict[str, Any]:
    """Build the PBP row that introduces an inning."""
    pbp_log_id = provider_log_id(
        NaverSegmentIdentity(
            payload_hash=ctx.payload_hash,
            inning=ctx.inning,
            half=ctx.half,
            segment_index=ctx.segment_index,
            log_index=-1,
            text=ctx.segment_title,
        ),
    )
    return {
        "inning": ctx.inning,
        "inning_half": ctx.half,
        "pitcher_name": None,
        "batter_name": None,
        "play_description": ctx.segment_title or f"{ctx.inning}회{'초' if ctx.half == 'top' else '말'}",
        "event_type": "inning_header",
        "result": None,
        "provider_log_id": pbp_log_id,
        "source_row_index": ctx.row_index,
        "source_name": "naver",
    }


def parse_game_state(log: dict[str, Any]) -> dict[str, int]:
    """Read the score, outs and base state out of one log entry."""
    state = log.get("currentGameState") or {}
    home_score = to_int(state.get("homeScore"))
    away_score = to_int(state.get("awayScore"))
    outs = to_int(state.get("out"))
    base_state = 0
    if to_int(state.get("base1")) > 0:
        base_state |= 1
    if to_int(state.get("base2")) > 0:
        base_state |= 2
    if to_int(state.get("base3")) > 0:
        base_state |= 4
    if not state:
        home_score = 0
        away_score = 0
        outs = 0
        base_state = 0
    return {"home_score": home_score, "away_score": away_score, "outs": outs, "base_state": base_state}


def resolve_batter_pitcher(
    log: dict[str, Any],
) -> tuple[str | None, str | None]:
    """Name the batter and pitcher of one log entry."""
    batter_record = log.get("batterRecord") or {}
    batter_name = batter_record.get("name") if isinstance(batter_record, dict) else None
    if not batter_name:
        batter_name = log.get("batterName")
    if not batter_name and isinstance(log.get("text"), str) and ":" in log["text"]:
        batter_name = log["text"].split(":", 1)[0].strip() or None
    return batter_name, log.get("pitcherName")


def build_naver_pbp_row(
    ctx: NaverPbpRowContext,
) -> dict[str, Any]:
    """Build one PBP row from a log entry."""
    pbp_log_id = provider_log_id(
        NaverSegmentIdentity(
            payload_hash=ctx.payload_hash,
            inning=ctx.inning,
            half=ctx.half,
            segment_index=ctx.segment_index,
            log_index=ctx.log_index,
            text=ctx.description,
        ),
    )
    return {
        "inning": ctx.inning,
        "inning_half": ctx.half,
        "pitcher_name": ctx.pitcher_name,
        "batter_name": ctx.batter_name,
        "play_description": ctx.description,
        "event_type": detect_relay_event_type(ctx.description),
        "result": ctx.description.split(":", 1)[-1].strip() if ":" in ctx.description else None,
        "provider_log_id": pbp_log_id,
        "source_row_index": ctx.row_index,
        "source_name": "naver",
    }


def build_naver_event(
    ctx: NaverEventContext,
) -> dict[str, Any]:
    """Build one parsed event from a log entry that ended a plate appearance."""
    event: dict[str, Any] = {
        "event_seq": ctx.sequence,
        "inning": ctx.inning,
        "inning_half": ctx.half,
        "description": ctx.description,
        "event_type": detect_relay_event_type(ctx.description),
        "batter_name": ctx.batter_name,
        "pitcher_name": ctx.pitcher_name,
        "home_score": ctx.home_score,
        "away_score": ctx.away_score,
        "score_diff": ctx.home_score - ctx.away_score,
        "base_state": ctx.base_state,
        "outs": ctx.outs,
        "bases_before": "-",
        "bases_after": format_base_string(ctx.base_state),
        "wpa": 0.0,
        "win_expectancy_before": 0.5,
        "win_expectancy_after": 0.5,
    }
    event["batter"] = ctx.batter_name
    event["pitcher"] = ctx.pitcher_name
    event["result"] = ctx.description.split(":", 1)[-1].strip() if ":" in ctx.description else None
    event["provider_log_id"] = ctx.provider_log_id
    event["source_row_index"] = ctx.source_row_index
    event["balls"] = ctx.balls
    event["strikes"] = ctx.strikes
    return event


def finalize_payload(
    parsed_events: list[dict[str, Any]],
    *,
    apply_wpa_transitions_fn: Callable[[list[dict[str, Any]]], None],
) -> None:
    """Apply WPA transitions and at-bat grouping to the parsed events."""
    apply_wpa_transitions_fn(parsed_events)
    from src.utils.at_bat_grouper import compute_at_bat_pitch_count, group_events_into_at_bats

    group_events_into_at_bats(parsed_events)
    compute_at_bat_pitch_count(parsed_events)


def parse_segment_inning_half(segment: dict[str, Any]) -> tuple[int, str | None]:
    """Read the inning and half from a segment title, falling back to its fields."""
    title = str(segment.get("title") or "")
    match = re.search(r"(\d+)회\s*(초|말)", title)
    if match:
        return int(match.group(1)), "top" if match.group(2) == "초" else "bottom"

    try:
        inning = int(segment.get("inn") or 0)
    except TypeError, ValueError:
        inning = 0

    raw_value = segment.get("homeOrAway")
    raw_side = str(raw_value if raw_value is not None else "").strip().upper()
    if raw_side in {"0", "AWAY", "A", "TOP", "초"}:
        return inning, "top"
    if raw_side in {"1", "HOME", "H", "BOTTOM", "말"}:
        return inning, "bottom"
    return inning, None


def _events_to_legacy_innings(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    innings: list[dict[str, Any]] = []
    current_key = None
    current_bucket: dict[str, Any] | None = None
    for event in events:
        key = (event.get("inning"), event.get("inning_half"))
        if key != current_key:
            current_key = key
            current_bucket = {
                "inning": event.get("inning"),
                "half": event.get("inning_half"),
                "plays": [],
            }
            innings.append(current_bucket)
        if current_bucket is not None:
            current_bucket["plays"].append(
                {
                    "description": event.get("description"),
                    "event_type": event.get("event_type"),
                    "batter": event.get("batter_name") or event.get("batter"),
                    "pitcher": event.get("pitcher_name") or event.get("pitcher"),
                    "result": event.get("result_code") or event.get("result"),
                    "outs": event.get("outs"),
                },
            )
    return innings


def _pbp_rows_to_legacy_innings(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    innings: list[dict[str, Any]] = []
    current_key = None
    current_bucket: dict[str, Any] | None = None
    for row in rows:
        key = (row.get("inning"), row.get("inning_half"))
        if key != current_key:
            current_key = key
            current_bucket = {
                "inning": row.get("inning"),
                "half": row.get("inning_half"),
                "plays": [],
            }
            innings.append(current_bucket)
        if current_bucket is not None:
            current_bucket["plays"].append(
                {
                    "description": row.get("play_description") or row.get("description"),
                    "event_type": row.get("event_type"),
                    "batter": row.get("batter_name") or row.get("batter"),
                    "pitcher": row.get("pitcher_name") or row.get("pitcher"),
                    "result": row.get("result"),
                    "outs": row.get("outs"),
                },
            )
    return innings
