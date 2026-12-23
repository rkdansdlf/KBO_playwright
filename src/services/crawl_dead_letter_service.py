"""Service layer for the crawler dead letter queue.

Retry orchestration spans two short transactions around a non-transactional
replay execution:

    txn1: validate transition -> increment retry -> mark retrying -> allocate
          replay run_id -> link it, then commit
    exec: dispatcher.replay(...)            (no transaction)
    txn2: finalize as resolved / pending / exhausted, then commit
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from src.db.engine import SessionLocal
from src.models.crawl_dead_letter import CrawlDeadLetter, DlqStatus
from src.repositories.crawl_dead_letter_repository import (
    CrawlDeadLetterRepository,
    DeadLetterSpec,
)
from src.services.crawl_dead_letter_state import (
    ensure_requeue,
    ensure_transition,
    next_status_after_retry,
)
from src.services.crawl_retry_policy import DEFAULT_MAX_RETRIES, decide
from src.utils.metrics import (
    record_dlq_enqueued,
    record_dlq_retry_attempt,
    record_dlq_retry_outcome,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


class DlqNotFoundError(LookupError):
    """Raised when a dead letter id cannot be found."""

    def __init__(self, dlq_id: str) -> None:
        """Initialize with the missing dead letter id."""
        self.dlq_id = dlq_id
        super().__init__(f"Dead letter not found: {dlq_id}")


class ReplayOutcomeLike(Protocol):
    """Structural contract for a replay outcome.

    Declared as read-only properties, not attributes: the outcomes are frozen
    dataclasses, and a writable attribute in a protocol is invariant, so a
    ``str`` error message would be rejected where the contract allows
    ``str | None``.
    """

    @property
    def success(self) -> bool:
        """Return whether the replay succeeded."""
        ...

    @property
    def replay_run_id(self) -> str:
        """Return the run id the replay created."""
        ...

    @property
    def status(self) -> str:
        """Return the terminal run status."""
        ...

    @property
    def error_message(self) -> str | None:
        """Return the failure message, when there was one."""
        ...

    @property
    def error_code(self) -> str | None:
        """Return the classified failure code, when there was one."""
        ...

    @property
    def failure_stage(self) -> str | None:
        """Return the stage that failed, when known."""
        ...


class ReplayDispatcherProtocol(Protocol):
    """Structural contract for a replay dispatcher."""

    def replay(self, dead_letter: CrawlDeadLetter, *, replay_run_id: str) -> ReplayOutcomeLike:
        """Replay a dead letter, returning the outcome."""
        ...


@dataclass(frozen=True)
class DlqRetryResult:
    """Result of one dead letter retry orchestration."""

    dlq_id: str
    replay_run_id: str
    status: DlqStatus
    success: bool


def _utcnow() -> datetime:
    """Return a naive UTC timestamp matching the rest of the schema."""
    return datetime.now(UTC).replace(tzinfo=None)


class CrawlDeadLetterService:
    """Own dead letter mutations for a single caller-managed session."""

    def __init__(self, session: Session) -> None:
        """Initialize the service with a caller-managed session."""
        self.session = session
        self.repository = CrawlDeadLetterRepository(session)

    def enqueue(self, spec: DeadLetterSpec) -> CrawlDeadLetter:
        """Create a letter, ignoring it immediately when non-retryable."""
        existing = self.repository.find_incident(
            crawler=spec.crawler,
            target_type=spec.target_type,
            target_id=spec.target_id,
            original_run_id=spec.original_run_id,
        )
        if existing is not None:
            return existing

        open_letter = self.repository.find_open_for_target(
            crawler=spec.crawler,
            target_type=spec.target_type,
            target_id=spec.target_id,
        )
        if open_letter is not None:
            # A settled letter is an answered question. A fresh run id is not a
            # new answer, so absorbing the failure here keeps the retry queue
            # from being refilled for a target whose source already gave up.
            # ``requeue`` is the explicit way back in, and it reopens the same row.
            logger.info(
                "DLQ failure absorbed by open letter for %s/%s (status=%s, dlq_id=%s)",
                spec.crawler,
                spec.target_id,
                open_letter.status,
                open_letter.dlq_id,
            )
            return open_letter

        decision = decide(spec.error_code, retry_count=0)
        letter = self.repository.create_dead_letter(spec)
        record_dlq_enqueued(spec.crawler, spec.error_code)
        if not decision.retryable:
            self.repository.set_next_retry_at(letter, None)
            self.repository.mark_ignored(letter)
        return letter

    def prepare_retry(self, dlq_id: str) -> tuple[CrawlDeadLetter, str]:
        """Begin a retry: validate, increment, and pre-link a replay run id."""
        letter = self.repository.get_by_dlq_id(dlq_id)
        if letter is None:
            raise DlqNotFoundError(dlq_id)
        ensure_transition(letter.status, DlqStatus.RETRYING)
        self.repository.mark_retrying(letter)
        self.repository.increment_retry(letter)
        replay_run_id = uuid4().hex
        self.repository.link_replay_run(letter, replay_run_id)
        record_dlq_retry_attempt()
        return letter, replay_run_id

    def finalize_retry(self, dlq_id: str, outcome: ReplayOutcomeLike) -> DlqRetryResult:
        """Apply the replay outcome to the letter lifecycle."""
        letter = self.repository.get_by_dlq_id(dlq_id)
        if letter is None:
            raise DlqNotFoundError(dlq_id)

        status = next_status_after_retry(
            retry_count=letter.retry_count,
            max_retries=letter.max_retries,
            success=outcome.success,
        )
        if status is DlqStatus.RESOLVED:
            ensure_transition(letter.status, DlqStatus.RESOLVED)
            self.repository.mark_resolved(letter, replay_run_id=outcome.replay_run_id)
        elif status is DlqStatus.EXHAUSTED:
            ensure_transition(letter.status, DlqStatus.EXHAUSTED)
            self.repository.mark_exhausted(letter, error_message=outcome.error_message)
        else:
            self._schedule_next_attempt(letter, outcome)
            status = DlqStatus(letter.status)

        record_dlq_retry_outcome(letter.crawler, status.value)
        return DlqRetryResult(
            dlq_id=letter.dlq_id,
            replay_run_id=outcome.replay_run_id,
            status=status,
            success=outcome.success,
        )

    def _schedule_next_attempt(self, letter: CrawlDeadLetter, outcome: ReplayOutcomeLike) -> None:
        effective_error_code = outcome.error_code or letter.error_code
        decision = decide(
            effective_error_code,
            retry_count=letter.retry_count,
            max_retries=letter.max_retries,
        )
        if not decision.retryable:
            ensure_transition(letter.status, DlqStatus.EXHAUSTED)
            self.repository.mark_exhausted(letter, error_message=outcome.error_message)
            return
        ensure_transition(letter.status, DlqStatus.PENDING)
        delay = decision.delay_seconds or 0
        self.repository.mark_pending(letter, next_retry_at=_utcnow() + timedelta(seconds=delay))

    def mark_ignored(self, dlq_id: str, *, reason: str | None = None) -> CrawlDeadLetter:
        """Dismiss a letter from the retry queue."""
        letter = self.repository.get_by_dlq_id(dlq_id)
        if letter is None:
            raise DlqNotFoundError(dlq_id)
        ensure_transition(letter.status, DlqStatus.IGNORED)
        return self.repository.mark_ignored(letter, reason=reason)

    def requeue(self, dlq_id: str) -> CrawlDeadLetter:
        """Force an ignored/exhausted letter back to ``pending``.

        This is an operator override, not a retry-budget reset: ``retry_count``
        is preserved so the audit trail counts automatic plus forced attempts.
        """
        letter = self.repository.get_by_dlq_id(dlq_id)
        if letter is None:
            raise DlqNotFoundError(dlq_id)
        ensure_requeue(letter.status)
        return self.repository.mark_pending(letter, next_retry_at=_utcnow())


def enqueue_failure(
    spec: DeadLetterSpec,
    *,
    session: Session | None = None,
) -> CrawlDeadLetter:
    """Enqueue a failure using a self-managed session when none is supplied."""
    owns_session = session is None
    active = session if session is not None else SessionLocal()
    try:
        letter = CrawlDeadLetterService(active).enqueue(spec)
        if owns_session:
            active.commit()
        else:
            active.flush()
    except Exception:
        if owns_session:
            active.rollback()
        raise
    else:
        return letter
    finally:
        if owns_session:
            active.close()


def retry_dead_letter(
    dlq_id: str,
    dispatcher: ReplayDispatcherProtocol,
    *,
    session_factory: Callable[[], Session] | None = None,
) -> DlqRetryResult:
    """Retry one dead letter through the replay dispatcher, twice-transactionally."""
    factory: Callable[[], Session] = session_factory or SessionLocal

    with factory() as session:
        letter, replay_run_id = CrawlDeadLetterService(session).prepare_retry(dlq_id)
        session.commit()
        detached = letter

    try:
        outcome = dispatcher.replay(detached, replay_run_id=replay_run_id)
    except Exception as exc:
        logger.exception("Replay dispatcher raised for dlq_id=%s", dlq_id)
        outcome = _FailedOutcome(
            replay_run_id=replay_run_id,
            error_message=str(exc),
            error_code=getattr(exc, "error_code", None),
            failure_stage=getattr(exc, "failure_stage", None),
        )

    with factory() as session:
        result = CrawlDeadLetterService(session).finalize_retry(dlq_id, outcome)
        session.commit()
        return result


@dataclass(frozen=True)
class _FailedOutcome:
    """Fallback outcome when the dispatcher itself raises."""

    replay_run_id: str
    error_message: str
    success: bool = False
    status: str = "failed"
    error_code: str | None = None
    failure_stage: str | None = None


__all__ = [
    "DEFAULT_MAX_RETRIES",
    "CrawlDeadLetterService",
    "DlqNotFoundError",
    "DlqRetryResult",
    "ReplayDispatcherProtocol",
    "ReplayOutcomeLike",
    "enqueue_failure",
    "retry_dead_letter",
]
