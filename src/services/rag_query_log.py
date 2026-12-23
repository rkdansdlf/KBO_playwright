"""Best-effort L3 query-event recording for the RAG answer endpoint.

The recorder owns its **own short transaction**, exactly like
:class:`src.notifications.recorder.DeliveryRecorder`:

* the observation is real once retrieval has happened, so it survives a later
  failure in answer construction and a rollback of the request's session;
* a failed audit write must never turn a successful answer into an error, so
  persistence errors are contained, counted and logged without query text.

Nothing in this module stores the raw question. A keyed HMAC-SHA256 over the
whitespace-normalised question and a character count are enough to count
distinct questions and to spot a repeating caller without leaving short,
predictable queries vulnerable to offline dictionary reversal. Classifications
are about *what was served*, never about what the user meant.

The row also carries the retriever's own leg vector (``latency_breakdown``), so
a slow answer can be attributed to a leg instead of guessed at. When the column
is not in the database yet, the write degrades to the previous fidelity rather
than failing: an improvement that silences the measurement is worse than the
measurement it improves.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import math
import os
import secrets
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from sqlalchemy import delete, insert
from sqlalchemy.exc import SQLAlchemyError

from src.models.rag_query_event import (
    RAG_QUERY_OUTCOME_DOCUMENT_PROSE,
    RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS,
    RAG_QUERY_OUTCOME_EMPTY,
    RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED,
    RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK,
    RAG_QUERY_OUTCOME_UNKNOWN,
    RagQueryEvent,
)
from src.services.query_router import STRUCTURED_SOURCE_TABLES
from src.services.rag_measurement import measurement_stamp
from src.utils.metrics import (
    record_rag_query_log_attempt,
    record_rag_query_log_drop,
    record_rag_query_log_duration,
    record_rag_query_log_failure,
    record_rag_query_log_success,
)

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

logger = logging.getLogger("src.services.rag_query_log")

#: Persistence errors are swallowed so the API answer is never contaminated.
AUDIT_EXCEPTIONS = (
    SQLAlchemyError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    ImportError,
)

_ENABLE_ENV = "RAG_QUERY_LOG_ENABLED"
_SAMPLE_ENV = "RAG_QUERY_LOG_SAMPLE_RATE"
_RETENTION_ENV = "RAG_QUERY_LOG_RETENTION_DAYS"
_HMAC_KEY_ENV = "RAG_QUERY_LOG_HMAC_KEY"
_STRICT_HMAC_ENVIRONMENTS = frozenset({"production", "prod", "staging", "stage"})
DEFAULT_RETENTION_DAYS = 90
_SAMPLE_STEPS = 10_000
#: Process-local random fallback key for dev/test when RAG_QUERY_LOG_HMAC_KEY is unset.
#: Prevents unsalted SHA-256 digests from ever being emitted while preserving
#: within-process distinct-query counting. Production/staging require an explicit key.
_EPHEMERAL_HMAC_KEY = secrets.token_bytes(32)

#: Column holding the leg vector. Named once so the degraded retry and the
#: missing-column detector cannot drift apart.
_LATENCY_BREAKDOWN_COLUMN = "latency_breakdown"
#: Marker phrases for "this database does not have that column yet". psycopg says
#: ``column ... does not exist`` on INSERT and SELECT alike, while pysqlite splits
#: the two: INSERT says ``has no column named`` and SELECT says ``no such column``.
#: All three are listed because a test that only covers SELECT would pass while
#: the INSERT path -- the one that actually runs -- silently failed to match.
_MISSING_COLUMN_MARKERS = (
    "undefinedcolumn",
    "undefined column",
    "does not exist",
    "no column named",
    "no such column",
)
#: The total already lives in ``latency_ms``. A second copy inside the leg vector
#: would let the two disagree without saying which one is wrong.
_TOTAL_LEG_KEY = "total"


class SessionFactory(Protocol):
    """Callable returning a fresh, independent database session."""

    def __call__(self) -> Session:
        """Open a fresh session owned by the caller."""
        ...


@dataclass(frozen=True)
class QueryEventDraft:
    """The classification derived from a routing decision and served chunks."""

    route: str
    intent: str | None
    outcome: str
    source_table: str | None
    result_count: int
    structured_candidates: int
    fallback_used: bool


def default_session_factory() -> Session:
    """Return a new application session without importing the engine eagerly."""
    from src.db.engine import SessionLocal

    return SessionLocal()


def _resolve_hmac_key(explicit_key: str | bytes | None = None) -> bytes:
    """Resolve the HMAC secret for query hashing.

    In production/staging an explicit ``RAG_QUERY_LOG_HMAC_KEY`` is mandatory so
    that restarts do not rotate keys silently and unsalted digests are never
    written. In development/test, a process-scoped random key is used when the
    env var is absent so hashes remain keyed HMACs rather than plain SHA-256.
    """
    if explicit_key is not None:
        if isinstance(explicit_key, bytes):
            if not explicit_key:
                msg = "RAG query-log HMAC key must not be empty"
                raise ValueError(msg)
            return explicit_key
        stripped = explicit_key.strip()
        if not stripped:
            msg = "RAG query-log HMAC key must not be empty"
            raise ValueError(msg)
        return stripped.encode("utf-8")

    env_key = (os.getenv(_HMAC_KEY_ENV) or "").strip()
    if env_key:
        return env_key.encode("utf-8")

    environment = (os.getenv("ENVIRONMENT") or os.getenv("KBO_ENV") or "").strip().lower()
    if environment in _STRICT_HMAC_ENVIRONMENTS:
        msg = f"{_HMAC_KEY_ENV} must be configured when ENVIRONMENT={environment!r}"
        raise RuntimeError(msg)

    return _EPHEMERAL_HMAC_KEY


def hash_query(query: str, *, key: str | bytes | None = None) -> str:
    """Keyed HMAC-SHA256 of the whitespace-normalised question; raw text is never retained."""
    normalised = " ".join(query.split())
    secret = _resolve_hmac_key(key)
    return hmac.new(secret, normalised.encode("utf-8"), hashlib.sha256).hexdigest()


def _latency_breakdown(legs: Mapping[str, object] | None) -> dict[str, float] | None:
    """Normalise the retriever's leg vector into a JSON-safe ``{leg: milliseconds}``.

    Keys are kept as reported rather than checked against a list: the two
    retrieval branches already report different legs, and a leg added later
    should be measured without a schema change first.

    Values that are not finite numbers are **dropped**, not coerced.
    ``float("nan")`` is not valid JSON and would fail the entire INSERT, which
    would let a diagnostic detail destroy the observation it was meant to
    explain. Booleans are excluded explicitly because ``isinstance(True, int)``
    would otherwise record ``1.0`` for a flag.

    An empty result is ``None``: "no legs were reported" and "every leg took
    zero milliseconds" are different claims, and only the first is true here.
    """
    if not isinstance(legs, Mapping):
        return None
    breakdown: dict[str, float] = {}
    for key, value in legs.items():
        if not isinstance(key, str) or not key or key == _TOTAL_LEG_KEY:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        number = float(value)
        if not math.isfinite(number):
            continue
        breakdown[key] = number
    return breakdown or None


def _is_missing_column(exc: BaseException, column: str) -> bool:
    """Whether ``exc`` says the database does not have ``column`` yet.

    Both dialects are matched because this code runs against PostgreSQL in
    production and SQLite in tests. Only a message that names the column *and*
    a missing-column phrase qualifies, so a connection failure or a constraint
    violation is never retried as if it were a schema problem.
    """
    message = str(exc).lower()
    return column in message and any(marker in message for marker in _MISSING_COLUMN_MARKERS)


def _source_table_of(result: object) -> str | None:
    """Read the source table from a served chunk without copying a key convention.

    Structured results carry it in ``meta``. Dense/BM25 results carry it as the
    prefix of the ``source_table:source_row_id`` key that the retriever itself
    builds. A chunk with neither is genuinely unattributable, and is reported as
    ``unknown`` rather than guessed.
    """
    meta = getattr(result, "meta", None)
    if isinstance(meta, Mapping):
        declared = meta.get("source_table")
        if isinstance(declared, str) and declared:
            return declared
    chunk_id = getattr(result, "chunk_id", None)
    if isinstance(chunk_id, str) and ":" in chunk_id:
        prefix = chunk_id.split(":", 1)[0]
        if prefix:
            return prefix
    return None


def _dominant_source_table(results: Sequence[object]) -> str | None:
    """Return the most frequent source table, or ``None`` on a tie or no evidence."""
    tables = [table for result in results if (table := _source_table_of(result)) is not None]
    if not tables:
        return None
    ranked = Counter(tables).most_common(2)
    if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
        return None
    return ranked[0][0]


def _is_structured(result: object) -> bool:
    """Whether a structured row was actually served, not merely attempted."""
    meta = getattr(result, "meta", None)
    if isinstance(meta, Mapping) and meta.get("structured") is True:
        return True
    provenance = getattr(result, "provenance", None)
    return isinstance(provenance, Mapping) and provenance.get("type") == "structured_db"


def classify_query_event(
    *,
    route: str,
    intent: str | None,
    results: Sequence[object],
    structured_candidates: int,
    fallback_used: bool,
) -> QueryEventDraft:
    """Classify one request by route and by what was actually served.

    The order matters: an empty answer is not prose, a structured fallback is
    not a structured answer, and an unattributable table list is ``unknown`` —
    never quietly folded into the prose bucket.
    """
    count = len(results)
    if count == 0:
        outcome = RAG_QUERY_OUTCOME_EMPTY
        source_table = None
    elif structured_candidates > 0 and not fallback_used and any(_is_structured(r) for r in results):
        outcome = RAG_QUERY_OUTCOME_STRUCTURED_ANSWERED
        source_table = _dominant_source_table(results)
    elif fallback_used:
        outcome = RAG_QUERY_OUTCOME_STRUCTURED_FALLBACK
        source_table = _dominant_source_table(results)
    else:
        source_table = _dominant_source_table(results)
        if source_table is None:
            outcome = RAG_QUERY_OUTCOME_UNKNOWN
        elif source_table in STRUCTURED_SOURCE_TABLES:
            outcome = RAG_QUERY_OUTCOME_DOCUMENT_TABLE_ROWS
        else:
            outcome = RAG_QUERY_OUTCOME_DOCUMENT_PROSE

    return QueryEventDraft(
        route=route,
        intent=intent,
        outcome=outcome,
        source_table=source_table,
        result_count=count,
        structured_candidates=structured_candidates,
        fallback_used=fallback_used,
    )


def _enabled() -> bool:
    """Read the enable flag at call time so a running process can be muted."""
    return os.getenv(_ENABLE_ENV, "1").strip().lower() not in {"0", "false", "no", "off"}


def _sample_rate() -> float:
    """Read and clamp the sample rate at call time."""
    try:
        rate = float(os.getenv(_SAMPLE_ENV, "1"))
    except ValueError:
        return 1.0
    return min(1.0, max(0.0, rate))


class RagQueryEventRecorder:
    """Persist query-event rows in an independent transaction."""

    def __init__(
        self,
        session_factory: SessionFactory | None = None,
        *,
        enabled: bool | None = None,
        sample_rate: float | None = None,
    ) -> None:
        """Initialize the recorder; ``None`` options are resolved from the environment."""
        self._session_factory = session_factory or default_session_factory
        self._enabled = enabled
        self._sample_rate = sample_rate

    def _skip_reason(self) -> str | None:
        """Return why this event must not be written, or ``None`` to proceed.

        Keeping the reason as data rather than collapsing it into a bool is what
        makes a silent sampling drop observable: the caller counts the reason
        instead of reporting a failure the API never saw.
        """
        if self._enabled is False or not _enabled():
            return "disabled"
        rate = self._sample_rate if self._sample_rate is not None else _sample_rate()
        rate = min(1.0, max(0.0, rate))
        if rate <= 0.0:
            return "sampled"
        if rate < 1.0 and secrets.randbelow(_SAMPLE_STEPS) >= int(rate * _SAMPLE_STEPS):
            return "sampled"
        return None

    def _should_record(self) -> bool:
        """Whether this event will be written; kept for the recorder's callers."""
        return self._skip_reason() is None

    def _row_values(
        self,
        query: str,
        draft: QueryEventDraft,
        *,
        latency_ms: float | None,
        latency_breakdown: Mapping[str, object] | None,
        recorded_at: datetime | None,
    ) -> dict[str, object]:
        """Build the insert payload, including the measurement stamp.

        Deliberately not wrapped in try/except: both ``hash_query`` (which can
        refuse an unconfigured production key) and ``measurement_stamp`` (which
        imports the owning modules) are allowed to fail, and ``record`` counts
        that as a failed write rather than writing an unstamped or unhashed row.
        """
        values: dict[str, object] = {
            # Naive UTC, matching the rest of the operational ledger.
            "created_at": recorded_at or datetime.now(UTC).replace(tzinfo=None),
            "query_hash": hash_query(query),
            "query_chars": len(query),
            "route": draft.route,
            "intent": draft.intent,
            "outcome": draft.outcome,
            "source_table": draft.source_table,
            "result_count": draft.result_count,
            "structured_candidates": draft.structured_candidates,
            "fallback_used": draft.fallback_used,
            "latency_ms": latency_ms,
            _LATENCY_BREAKDOWN_COLUMN: _latency_breakdown(latency_breakdown),
        }
        values.update(measurement_stamp())
        return values

    def _insert(self, values: Mapping[str, object]) -> None:
        """Insert one row naming exactly the given columns.

        A core insert rather than ``session.add`` so the degraded retry can
        *omit* a column instead of writing NULL into it: naming a column the
        database does not have is the failure that path exists to survive.
        """
        with self._session_factory() as session:
            session.execute(insert(RagQueryEvent).values(**dict(values)))
            session.commit()

    def record(
        self,
        query: str,
        draft: QueryEventDraft,
        *,
        latency_ms: float | None = None,
        latency_breakdown: Mapping[str, object] | None = None,
        recorded_at: datetime | None = None,
    ) -> bool:
        """Write one row, returning whether it was persisted. Never raises."""
        skip_reason = self._skip_reason()
        if skip_reason is not None:
            record_rag_query_log_drop(skip_reason)
            return False
        started = time.perf_counter()
        try:
            values = self._row_values(
                query,
                draft,
                latency_ms=latency_ms,
                latency_breakdown=latency_breakdown,
                recorded_at=recorded_at,
            )
            try:
                self._insert(values)
            except AUDIT_EXCEPTIONS as exc:
                if _LATENCY_BREAKDOWN_COLUMN not in values or not _is_missing_column(exc, _LATENCY_BREAKDOWN_COLUMN):
                    raise
                # The column arrives with migration 072. Until it is applied, the
                # ledger must keep recording at its previous fidelity instead of
                # going dark -- a measurement improvement that silences the
                # measurement is a regression. The degraded write is counted
                # outside the row because a NULL breakdown alone is
                # indistinguishable from a row written before the column existed.
                #
                # The pivot is *naming the column*, not *having legs for this
                # row*: the payload names it even when the value is NULL, and an
                # INSERT that mentions a column the table lacks fails whether or
                # not the value is NULL. Keying the retry on a non-NULL value
                # would have left every structured-branch row (which reports no
                # embedding/fusion legs) lost during the same window.
                record_rag_query_log_drop("latency_breakdown_unsupported")
                logger.warning(
                    "L3 query ledger has no %s column; recording without the latency legs",
                    _LATENCY_BREAKDOWN_COLUMN,
                )
                self._insert({key: value for key, value in values.items() if key != _LATENCY_BREAKDOWN_COLUMN})
        except AUDIT_EXCEPTIONS:
            record_rag_query_log_failure()
            logger.exception("RAG query-event audit write failed; the answer is preserved")
            return False
        else:
            record_rag_query_log_success()
            return True
        finally:
            record_rag_query_log_duration(time.perf_counter() - started)


_default_recorder = RagQueryEventRecorder()


def _structured_candidates(value: object) -> int:
    """Return the structured candidate count, refusing a value that is not a number.

    A malformed count is a classification error that the caller already handles
    (attempt and failure are counted, the answer is preserved), so it is raised
    rather than silently defaulted to zero.
    """
    if value is None:
        return 0
    if isinstance(value, (int, str)):
        return int(value)
    msg = f"structured_candidates must be int or str, got {type(value).__name__}"
    raise TypeError(msg)


def record_query_request(
    query: str,
    *,
    plan: object,
    results: Sequence[object],
    retrieval: Mapping[str, object],
    recorder: RagQueryEventRecorder | None = None,
) -> bool:
    """Classify and log one ``rag_ask`` call; failures never escape."""
    record_rag_query_log_attempt()
    try:
        route = str(getattr(getattr(plan, "route", None), "value", "DOCUMENT"))
        intent_obj = getattr(plan, "intent", None)
        intent = getattr(intent_obj, "value", None) if intent_obj is not None else None
        latency = retrieval.get("latency_ms")
        # The leg vector is read from the same mapping the report already shows
        # to the caller, so the ledger and the API response cannot disagree
        # about where the time went. `total` is excluded there and stays in
        # `latency_ms`; the two are never two copies of one number.
        breakdown = _latency_breakdown(latency if isinstance(latency, Mapping) else None)
        if isinstance(latency, Mapping):
            latency = latency.get("total")
        draft = classify_query_event(
            route=route,
            intent=intent if isinstance(intent, str) else None,
            results=results,
            structured_candidates=_structured_candidates(retrieval.get("structured_candidates")),
            fallback_used=bool(retrieval.get("fallback_used", False)),
        )
        return (recorder or _default_recorder).record(
            query,
            draft,
            latency_ms=float(latency) if isinstance(latency, (int, float)) else None,
            latency_breakdown=breakdown,
        )
    except AUDIT_EXCEPTIONS:
        record_rag_query_log_failure()
        logger.exception("RAG query-event classification failed; the answer is preserved")
        return False


def prune_rag_query_events(session: Session, *, before: datetime) -> int:
    """Delete query events older than ``before``; caller owns the commit."""
    result = session.execute(delete(RagQueryEvent).where(RagQueryEvent.created_at < before))
    return int(getattr(result, "rowcount", 0) or 0)
