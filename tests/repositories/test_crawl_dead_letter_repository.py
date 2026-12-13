"""Tests for the crawler dead letter queue repository."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, update
from sqlalchemy.orm import Session, sessionmaker

from src.models.crawl_dead_letter import CrawlDeadLetter, DlqStatus
from src.repositories.crawl_dead_letter_repository import (
    CrawlDeadLetterRepository,
    DeadLetterSpec,
)


@pytest.fixture
def session() -> Session:
    engine = create_engine("sqlite:///:memory:")
    CrawlDeadLetter.__table__.create(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    active = factory()
    try:
        yield active
    finally:
        active.close()


def _spec(**overrides: object) -> DeadLetterSpec:
    data: dict[str, object] = {
        "original_run_id": "run-a",
        "crawler": "awards",
        "target_type": "award_history",
        "target_id": "kbo_awards_yagoonara",
        "failure_stage": "fetch",
        "error_code": "FETCH_TIMEOUT",
    }
    data.update(overrides)
    return DeadLetterSpec(**data)  # type: ignore[arg-type]


class TestCreateAndLookup:
    def test_create_pending_letter(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        assert letter.id is not None
        assert letter.dlq_id
        assert letter.status == DlqStatus.PENDING.value
        assert letter.retry_count == 0
        assert letter.max_retries == 5
        assert letter.replay_run_id is None
        assert letter.next_retry_at is not None

    def test_create_with_explicit_dlq_id(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec(dlq_id="dlq-fixed"))
        assert letter.dlq_id == "dlq-fixed"

    def test_get_by_dlq_id(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec(dlq_id="dlq-lookup"))
        assert repo.get_by_dlq_id("dlq-lookup") is letter
        assert repo.get_by_dlq_id("missing") is None

    def test_find_incident_matches_same_source_run(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        found = repo.find_incident(
            crawler="awards",
            target_type="award_history",
            target_id="kbo_awards_yagoonara",
            original_run_id="run-a",
        )
        assert found is letter
        assert (
            repo.find_incident(
                crawler="awards",
                target_type="award_history",
                target_id="kbo_awards_yagoonara",
                original_run_id="run-b",
            )
            is None
        )

    def test_find_incident_handles_null_target(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec(target_id=None))
        found = repo.find_incident(
            crawler="awards",
            target_type="award_history",
            target_id=None,
            original_run_id="run-a",
        )
        assert found is letter


class TestFindOpenForTarget:
    """One target can hold many non-resolved letters; the query must not raise.

    The incident key includes ``original_run_id``, so each failing run adds a
    row. ``find_open_for_target`` used ``scalar_one_or_none()``, which raised
    ``MultipleResultsFound`` as soon as a target accumulated a second open
    letter -- and the raising call was the dead-letter enqueue itself, so the
    seat crawl's original TLS failure was replaced by the queue's own error
    (2026-12-05/06).
    """

    def test_returns_the_most_recently_updated_open_letter(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        older = repo.create_dead_letter(_spec(original_run_id="run-old"))
        newer = repo.create_dead_letter(_spec(original_run_id="run-new"))
        repo.mark_ignored(older)
        older.updated_at = datetime(2026, 1, 1)
        newer.updated_at = datetime(2026, 6, 1)
        session.flush()

        found = repo.find_open_for_target(
            crawler="awards",
            target_type="award_history",
            target_id="kbo_awards_yagoonara",
        )

        assert found is not None
        assert found.dlq_id == newer.dlq_id

    def test_resolved_letters_are_not_open(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        letter.status = DlqStatus.RESOLVED.value
        session.flush()

        assert (
            repo.find_open_for_target(
                crawler="awards",
                target_type="award_history",
                target_id="kbo_awards_yagoonara",
            )
            is None
        )

    def test_no_letters_returns_none(self, session: Session) -> None:
        """An empty queue is not an error, and must not look like one.

        Main's ``test_resolved_letters_are_not_open`` covers a letter that exists
        but is closed. This covers the other shape -- no letter at all -- which
        is what the very first failure of a target sees.
        """
        repo = CrawlDeadLetterRepository(session)

        assert (
            repo.find_open_for_target(
                crawler="awards",
                target_type="award_history",
                target_id="kbo_awards_yagoonara",
            )
            is None
        )


class TestResolvingATruncatedId:
    """``dlq list`` prints twelve characters, so the prefix has to be usable.

    ``show``/``retry``/``requeue``/``ignore`` all take an id, and requiring the
    whole thirty-two characters meant an operator had to ask for ``--json`` to
    read a row the list had just shown them.
    """

    def test_a_prefix_finds_the_id_it_starts(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        repo.create_dead_letter(_spec(original_run_id="run-1", dlq_id="a3ca6e453a2840ffb84d267a6c9fc195"))
        repo.create_dead_letter(_spec(original_run_id="run-2", dlq_id="b7f10000000000000000000000000000"))
        session.commit()

        assert repo.find_dlq_ids_by_prefix("a3ca6e45") == ["a3ca6e453a2840ffb84d267a6c9fc195"]

    def test_an_unambiguous_prefix_resolves(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        repo.create_dead_letter(_spec(original_run_id="run-3", dlq_id="a3ca6e453a2840ffb84d267a6c9fc195"))
        session.commit()

        assert repo.resolve_dlq_id("a3ca6e45") == ("a3ca6e453a2840ffb84d267a6c9fc195", [])

    def test_a_full_id_resolves_to_itself(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        repo.create_dead_letter(_spec(original_run_id="run-4", dlq_id="a3ca6e453a2840ffb84d267a6c9fc195"))
        session.commit()

        assert repo.resolve_dlq_id("a3ca6e453a2840ffb84d267a6c9fc195") == (
            "a3ca6e453a2840ffb84d267a6c9fc195",
            [],
        )

    def test_an_ambiguous_prefix_names_its_candidates(self, session: Session) -> None:
        # "not found" and "found several" need different responses, so the
        # candidates come back rather than being collapsed into one failure.
        repo = CrawlDeadLetterRepository(session)
        repo.create_dead_letter(_spec(original_run_id="run-5", dlq_id="a3ca0000000000000000000000000001"))
        repo.create_dead_letter(_spec(original_run_id="run-6", dlq_id="a3ca0000000000000000000000000002"))
        session.commit()

        resolved, candidates = repo.resolve_dlq_id("a3ca")

        assert resolved is None
        assert candidates == [
            "a3ca0000000000000000000000000001",
            "a3ca0000000000000000000000000002",
        ]

    def test_an_unknown_prefix_reports_nothing(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)

        assert repo.resolve_dlq_id("deadbeef") == (None, [])


class TestQueries:
    def test_get_pending_orders_by_next_retry(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        first = repo.create_dead_letter(_spec(dlq_id="a"))
        second = repo.create_dead_letter(_spec(dlq_id="b", target_id="kbo_awards_wikipedia"))
        base = datetime(2026, 9, 26, tzinfo=UTC).replace(tzinfo=None)
        repo.set_next_retry_at(first, base + timedelta(minutes=10))
        repo.set_next_retry_at(second, base)
        assert [letter.dlq_id for letter in repo.get_pending()] == ["b", "a"]

    def test_get_retryable_excludes_future(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        now = datetime(2026, 9, 26, 12, 0, 0)
        ready = repo.create_dead_letter(_spec(dlq_id="ready"))
        later = repo.create_dead_letter(_spec(dlq_id="later", target_id="kbo_awards_wikipedia"))
        repo.set_next_retry_at(ready, now - timedelta(seconds=1))
        repo.set_next_retry_at(later, now + timedelta(minutes=5))
        assert [letter.dlq_id for letter in repo.get_retryable(now=now)] == ["ready"]

    def test_get_stale_retrying_only_returns_old_retrying(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        cutoff = datetime(2026, 9, 26, 12, 0, 0)

        stale = repo.create_dead_letter(_spec(dlq_id="stale"))
        repo.mark_retrying(stale)
        fresh = repo.create_dead_letter(_spec(dlq_id="fresh", target_id="kbo_awards_wikipedia"))
        repo.mark_retrying(fresh)
        repo.create_dead_letter(_spec(dlq_id="pending", target_id="other"))

        session.execute(
            update(CrawlDeadLetter)
            .where(CrawlDeadLetter.dlq_id == "stale")
            .values(updated_at=cutoff - timedelta(minutes=5)),
        )
        session.execute(
            update(CrawlDeadLetter)
            .where(CrawlDeadLetter.dlq_id.in_(["fresh", "pending"]))
            .values(updated_at=cutoff + timedelta(minutes=5)),
        )
        session.flush()

        assert [letter.dlq_id for letter in repo.get_stale_retrying(stale_before=cutoff)] == ["stale"]

    def test_list_recent_filters(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        pending = repo.create_dead_letter(_spec(dlq_id="p"))
        ignored = repo.create_dead_letter(_spec(dlq_id="i", target_id="kbo_awards_wikipedia"))
        repo.mark_ignored(ignored)
        assert {letter.dlq_id for letter in repo.list_recent()} == {"p", "i"}
        assert [letter.dlq_id for letter in repo.list_recent(status=DlqStatus.IGNORED.value)] == ["i"]
        assert pending.dlq_id == "p"


class TestOperationalQueries:
    def test_count_by_status_crawler(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        retrying = repo.create_dead_letter(_spec(dlq_id="a"))
        repo.mark_retrying(retrying)
        repo.create_dead_letter(_spec(dlq_id="b", target_id="other"))
        repo.create_dead_letter(_spec(dlq_id="c", crawler="schedule", original_run_id="run-x"))

        rows = {(status, crawler): count for status, crawler, count in repo.count_by_status_crawler()}
        assert rows[("retrying", "awards")] == 1
        assert rows[("pending", "awards")] == 1
        assert rows[("pending", "schedule")] == 1

    def test_count_due_respects_next_retry(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        now = datetime(2026, 9, 26, 12, 0, 0)
        due = repo.create_dead_letter(_spec(dlq_id="due"))
        later = repo.create_dead_letter(_spec(dlq_id="later", target_id="other"))
        repo.set_next_retry_at(due, now - timedelta(minutes=1))
        repo.set_next_retry_at(later, now + timedelta(hours=1))
        assert repo.count_due(now=now) == 1

    def test_count_stale_retrying(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        cutoff = datetime(2026, 9, 26, 12, 0, 0)
        stale = repo.create_dead_letter(_spec(dlq_id="stale"))
        repo.mark_retrying(stale)
        fresh = repo.create_dead_letter(_spec(dlq_id="fresh", target_id="other"))
        repo.mark_retrying(fresh)
        session.execute(
            update(CrawlDeadLetter)
            .where(CrawlDeadLetter.dlq_id == "stale")
            .values(updated_at=cutoff - timedelta(minutes=5)),
        )
        session.execute(
            update(CrawlDeadLetter)
            .where(CrawlDeadLetter.dlq_id == "fresh")
            .values(updated_at=cutoff + timedelta(minutes=5)),
        )
        session.flush()
        assert repo.count_stale_retrying(stale_before=cutoff) == 1

    def test_oldest_due_next_retry_at(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        now = datetime(2026, 9, 26, 12, 0, 0)
        oldest = repo.create_dead_letter(_spec(dlq_id="old"))
        repo.set_next_retry_at(oldest, now - timedelta(hours=3))
        newer = repo.create_dead_letter(_spec(dlq_id="new", target_id="other"))
        repo.set_next_retry_at(newer, now - timedelta(minutes=5))
        future = repo.create_dead_letter(_spec(dlq_id="future", target_id="future"))
        repo.set_next_retry_at(future, now + timedelta(hours=1))
        assert repo.oldest_due_next_retry_at(now=now) == now - timedelta(hours=3)

    def test_oldest_due_returns_none_when_no_due(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        now = datetime(2026, 9, 26, 12, 0, 0)
        future = repo.create_dead_letter(_spec(dlq_id="future"))
        repo.set_next_retry_at(future, now + timedelta(hours=1))
        assert repo.oldest_due_next_retry_at(now=now) is None

    def test_oldest_due_returns_none_when_empty(self, session: Session) -> None:
        now = datetime(2026, 9, 26, 12, 0, 0)
        assert CrawlDeadLetterRepository(session).oldest_due_next_retry_at(now=now) is None


class TestLifecycleMutations:
    def test_mark_retrying_and_increment(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        repo.mark_retrying(letter)
        repo.increment_retry(letter)
        assert letter.status == DlqStatus.RETRYING.value
        assert letter.retry_count == 1

    def test_mark_resolved_links_replay_run(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        repo.mark_resolved(letter, replay_run_id="run-b")
        assert letter.status == DlqStatus.RESOLVED.value
        assert letter.replay_run_id == "run-b"
        assert letter.resolved_at is not None

    def test_mark_exhausted_records_message(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        repo.mark_exhausted(letter, error_message="still failing")
        assert letter.status == DlqStatus.EXHAUSTED.value
        assert letter.error_message == "still failing"

    def test_mark_ignored_and_link(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        letter = repo.create_dead_letter(_spec())
        repo.link_replay_run(letter, "run-b")
        repo.mark_ignored(letter, reason="non-retryable")
        assert letter.replay_run_id == "run-b"
        assert letter.status == DlqStatus.IGNORED.value


class TestTransactionContract:
    def test_repository_does_not_commit(self, session: Session) -> None:
        repo = CrawlDeadLetterRepository(session)
        repo.create_dead_letter(_spec())
        assert session.query(CrawlDeadLetter).count() == 1
        session.rollback()
        assert session.query(CrawlDeadLetter).count() == 0
