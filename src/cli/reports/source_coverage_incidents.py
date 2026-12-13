"""Surface a blocked source as an incident that stays open until it is decided.

A crawl a robots policy refuses is recorded as a run that collected nothing, and
a run that collected nothing is recorded as ``success`` -- a refusal is not an
error and there is nothing to retry. Both halves are correct. Together they are
invisible: the queue stays empty, the ledger stays green, and the table the
crawler was supposed to fill stops moving with nothing pointing at the reason.

The source inventory already measures that pair, per crawler. This turns the
measurement into an incident, because the only thing that closes one is a
decision -- a permitted route, or an explicit acceptance that the gap is the
price -- and neither arrives because the data stopped moving.

The aggregate incident remains for general source-policy gaps. A small set of
KBO robots refusals has an individual key so an operator can acknowledge only
those crawlers without muting unrelated source blocks.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from src.crawlers.source_limited import KBO_ROBOTS_BLOCKED_REASON
from src.notifications.alert_dto import AlertEvent, AlertSeverity, AlertSource
from src.reporting.source_inventory import Freshness, PolicyStatus

if TYPE_CHECKING:
    from collections.abc import Sequence

    from src.reporting.source_inventory import SourceInventory, SourceRow

#: Semantic key. Stable across crawlers because the decision it waits on is one
#: decision, not twenty-four of them.
INCIDENT_KEY = "source:blocked"
SCOPED_ROBOTS_CRAWLERS = frozenset(
    {
        "preview_crawler",
        "roster_transaction_crawler",
        "player_movement_crawler",
    },
)

_SEVERITY = AlertSeverity.WARNING


def _stopped_moving(row: SourceRow) -> bool:
    """Return whether this crawler has stopped delivering despite saying success."""
    if row.runs is not None and not row.runs.yields:
        return True
    return any(m.freshness is Freshness.STALE for m in row.measurements)


#: How many crawlers the message names before summarising the rest.
MAX_NAMED = 3


def _age_summary(row: SourceRow) -> str:
    """Return a compact "table: age" list for the message body."""
    parts = [
        f"{m.table} {m.age_days}d"
        for m in sorted(row.measurements, key=lambda m: m.age_days or 0, reverse=True)
        if m.freshness is Freshness.STALE
    ]
    return ", ".join(parts[:MAX_NAMED])


def _scoped_key(crawler: str) -> str:
    """Return the stable incident key for one explicitly robots-blocked crawler."""
    return f"{INCIDENT_KEY}:{crawler}"


def _is_after(candidate: object, baseline: object) -> bool:
    """Compare ledger datetimes while treating database-naive values as UTC."""
    from datetime import UTC, datetime

    if not isinstance(candidate, datetime):
        return False
    if not isinstance(baseline, datetime):
        return True
    candidate_utc = candidate.replace(tzinfo=UTC) if candidate.tzinfo is None else candidate.astimezone(UTC)
    baseline_utc = baseline.replace(tzinfo=UTC) if baseline.tzinfo is None else baseline.astimezone(UTC)
    return candidate_utc > baseline_utc


def _event(row: SourceRow, *, key: str, state: str, reason: str) -> AlertEvent:
    """Build a one-crawler incident with an explicit operator state."""
    stale_tables = [m.table for m in row.measurements if m.freshness is Freshness.STALE]
    age = _age_summary(row)
    if state == "resumable":
        title = f"robots 정책 해제: {row.crawler} 재개 가능"
        message = (
            f"{row.crawler}의 robots 정책은 현재 허용 상태입니다. 자동으로 크롤하지 않았으며, "
            "다음 정상 스케줄 실행에서 원천 조회가 확인되기 전까지 인시던트는 유지됩니다."
        )
    elif state == "policy_unverified":
        title = f"robots 정책 상태 미확인: {row.crawler} 재개 검증 필요"
        message = (
            f"{row.crawler}의 과거 robots 차단은 기록됐지만 현재 정책을 확인할 수 없습니다. "
            "정책을 우회하지 말고, 정책 확인과 다음 정상 스케줄 실행을 기다리세요."
        )
    else:
        title = f"robots 정책 차단: {row.crawler} 데이터 갱신 중단"
        message = (
            f"{row.crawler}는 {reason}으로 원천을 조회하지 않았습니다. "
            f"영향 테이블: {age or '확인된 stale 테이블 없음'}. 정책을 우회하지 마세요."
        )
    return AlertEvent(
        source=AlertSource.CRAWLER,
        component=key,
        severity=_SEVERITY,
        title=title,
        message=message,
        incident_key=key,
        metadata={
            "crawlers": [row.crawler],
            "state": state,
            "reason": reason,
            "stale_tables": {row.crawler: stale_tables},
        },
    )


def _is_scoped_robots_refusal(row: SourceRow) -> bool:
    """Return whether this row has exact ledger evidence for a scoped refusal."""
    return (
        row.crawler in SCOPED_ROBOTS_CRAWLERS
        and row.runs is not None
        and row.runs.last_policy_refusal_reason == KBO_ROBOTS_BLOCKED_REASON
    )


def _handle_scoped_row(row: SourceRow, events: list[AlertEvent], resolve_keys: list[str]) -> bool:
    """Record or resolve one narrowly scoped robots incident when justified."""
    if not _is_scoped_robots_refusal(row):
        return False

    key = _scoped_key(row.crawler)
    if row.policy_status is PolicyStatus.BLOCKED:
        if _stopped_moving(row):
            events.append(_event(row, key=key, state="blocked", reason=KBO_ROBOTS_BLOCKED_REASON))
        else:
            resolve_keys.append(key)
        return True

    runs = row.runs
    blocked_at = runs.last_policy_refusal_at if runs is not None else None
    consulted_at = runs.last_consulted_success_at if runs is not None else None
    if consulted_at is not None and (blocked_at is None or _is_after(consulted_at, blocked_at)):
        resolve_keys.append(key)
    else:
        state = "resumable" if row.policy_status is PolicyStatus.OK else "policy_unverified"
        events.append(_event(row, key=key, state=state, reason=KBO_ROBOTS_BLOCKED_REASON))
    return True


def _generic_incident(rows: Sequence[SourceRow]) -> tuple[AlertEvent | None, bool]:
    """Build the legacy aggregate only from non-scoped policy findings."""
    silent: list[SourceRow] = []
    blocked = 0
    for row in rows:
        if _is_scoped_robots_refusal(row) or row.policy_status is not PolicyStatus.BLOCKED:
            continue
        blocked += 1
        if _stopped_moving(row):
            silent.append(row)

    if not silent:
        # Resolve a pre-scoping aggregate when its only remaining evidence now
        # belongs to per-crawler incidents. Without this migration edge the old
        # broad key would stay open forever after the three crawlers split out.
        has_scoped_rows = any(_is_scoped_robots_refusal(row) for row in rows)
        return None, bool(blocked) or has_scoped_rows

    names = [row.crawler for row in silent]
    detail = "; ".join(f"{row.crawler} ({_age_summary(row)})" for row in silent[:MAX_NAMED])
    if len(silent) > MAX_NAMED:
        detail = f"{detail}; +{len(silent) - MAX_NAMED} more"
    event = AlertEvent(
        source=AlertSource.CRAWLER,
        component=INCIDENT_KEY,
        severity=_SEVERITY,
        title=f"수집 원천 차단: {len(silent)}개 크롤러가 데이터를 갱신하지 못함",
        message=(
            f"robots 정책으로 차단된 {len(silent)}/{blocked}개 크롤러가 성공을 보고하지만 "
            f"테이블이 갱신되지 않습니다: {detail}. "
            "허용된 경로를 열거나, 공백을 감수하기로 명시적으로 결정해야 이 인시던트가 닫힙니다."
        ),
        incident_key=INCIDENT_KEY,
        metadata={
            "crawlers": names,
            "blocked_total": blocked,
            "silent_total": len(silent),
            "stale_tables": {
                row.crawler: [m.table for m in row.measurements if m.freshness is Freshness.STALE] for row in silent
            },
        },
    )
    return event, False


def build_source_coverage_incidents(inventory: SourceInventory) -> tuple[list[AlertEvent], list[str]]:
    """Return the events to publish and the keys that should close.

    Args:
        inventory: A built source inventory. ``src.reporting.source_inventory``
            owns the measurement; this reads it and decides what it means.

    Returns:
        ``(events, resolve_keys)`` for ``apply_incidents``. Explicit KBO robots
        refusals for the three scoped crawlers get per-crawler keys. A policy lift
        makes one resumable, but a later successful source consultation is needed
        to resolve it. Other policy gaps remain under the aggregate key.

    """
    events: list[AlertEvent] = []
    resolve_keys: list[str] = []
    for row in sorted(inventory.rows, key=lambda r: r.crawler):
        _handle_scoped_row(row, events, resolve_keys)

    generic_event, resolve_generic = _generic_incident(inventory.rows)
    if generic_event is not None:
        events.append(generic_event)
    if resolve_generic:
        resolve_keys.append(INCIDENT_KEY)
    return events, resolve_keys


def incident_crawler_names(events: Sequence[AlertEvent]) -> tuple[str, ...]:
    """Return the crawler names carried by a coverage event.

    Args:
        events: Events returned by :func:`build_source_coverage_incidents`.

    Returns:
        The crawler names, or an empty tuple when the events are not ours.

    """
    return tuple(
        sorted(
            {
                str(name)
                for event in events
                if event.incident_key == INCIDENT_KEY or event.incident_key.startswith(f"{INCIDENT_KEY}:")
                for name in event.metadata.get("crawlers", ())
            },
        ),
    )
