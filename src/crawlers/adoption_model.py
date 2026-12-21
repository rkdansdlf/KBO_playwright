"""Adoption matrix data model: what a crawler row is made of.

Enums, the derived/declared fact records, the path anchors and the declared
design registry. Nothing here reads source; the scanners that fill these records
live in :mod:`src.crawlers.adoption_scanning`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

CRAWLER_DIR = Path(__file__).resolve().parent
REPO_ROOT = CRAWLER_DIR.parent.parent
PROJECT_ROOT = CRAWLER_DIR.parents[1]
SRC_ROOT = PROJECT_ROOT / "src"


class Transport(StrEnum):
    """A way a crawler reaches a source."""

    CRAWLER_HTTP_CLIENT = "crawler_http_client"
    """`CrawlerHttpClient`: validation, throttle, retry, circuit, classification."""

    RAW_HTTPX = "raw_httpx"
    """Builds its own `httpx.AsyncClient`, or shares one via `BaseHttpCrawler`."""

    PLAYWRIGHT = "playwright"
    """Browser-driven, with no HTTP transport of its own."""

    API_CLIENT = "api_client"
    """Delegated to a purpose-built API client, e.g. the YouTube or Naver wrapper."""


def transports_of(facts: ModuleFacts) -> tuple[Transport, ...]:
    """Return the transports a crawler uses, in reporting order."""
    order = (
        Transport.CRAWLER_HTTP_CLIENT,
        Transport.RAW_HTTPX,
        Transport.PLAYWRIGHT,
        Transport.API_CLIENT,
    )
    return tuple(transport for transport in order if transport in facts.transports)


class EmptySemantics(StrEnum):
    """What "the source answered with nothing" means to a crawler."""

    TYPED = "typed"
    """`CrawlResult.EMPTY` is distinguished from a failure."""

    TYPED_CONFIRMED = "typed_confirmed"
    """`EMPTY` is only claimed when the expected structure was positively seen."""

    COLLAPSED = "collapsed"
    """An empty list or `None` is returned for both a quiet day and an outage."""


class Granularity(StrEnum):
    """The unit of work a crawler records, and the unit a replay re-runs."""

    UNKNOWN = "unknown"
    SOURCE = "source"
    DATE = "date"
    TEAM = "team"
    PLAYER = "player"
    GAME = "game"
    MONTH = "month"
    SEASON = "season"
    DOCUMENT = "document"


class Fallback(StrEnum):
    """What happens when the primary source cannot answer."""

    NONE = "none"
    ALTERNATE_SOURCE = "alternate_source"
    BROWSER = "browser"
    TRANSPORT_RETRY = "transport_retry"


@dataclass(frozen=True)
class DesignFacts:
    """Declared intent: the axes a tool cannot read out of the source."""

    granularity: Granularity
    empty: EmptySemantics
    fallback: Fallback = Fallback.NONE
    note: str = ""


@dataclass(frozen=True)
class ModuleFacts:
    """Derived facts: what the module's own source shows."""

    module: str
    base_class: str
    transports: frozenset[Transport]
    owns_throttle: bool
    snapshot: bool
    persistence: bool
    ledger: bool
    dead_letter: bool
    uses_crawl_result: bool
    has_entrypoint: bool
    #: Ancestors that supply a governed request path by inheritance. Kept apart
    #: from ``transports`` because the client's use lives in the base's source,
    #: not in this module's: a Naver-news crawler mentions neither
    #: ``CrawlerHttpClient`` nor ``httpx`` and still reaches the shared client
    #: through ``NaverNewsCrawlerBase``. :attr:`shared_http` stays a statement
    #: about this module's own code; this records the path it inherits.
    inherited_shared_http: bool = False
    #: The crawler modules this one drives instead of fetching for itself.
    #:
    #: A crawler may fetch through another crawler rather than its own client:
    #: ``historical_season_crawler`` builds a ``ScheduleCrawler`` and calls
    #: ``crawl_season``. Such a module has no transport of its own and is not
    #: missing one, so naming what it delegates to is what lets the advisory
    #: tell that from a transport the scan genuinely failed to find.
    #:
    #: Read from actual calls to the imported class, not from the import: a
    #: module that imports a crawler for a type annotation drives nothing.
    delegates_to: frozenset[str] = frozenset()
    #: How many non-crawler modules read the data this crawler feeds.
    #:
    #: Derived from the repository's own sources rather than declared. A declared
    #: "important" list goes stale in the direction that matters most: the PBP
    #: crawler feeds the readiness gate, the SLA tracker, the gap report and the
    #: RAG index, and a ranking that omits it looks deliberate while pointing an
    #: operator at a crawler nothing depends on.
    upstream_dependents: int = 0

    @property
    def transport(self) -> Transport | None:
        """Return the single dominant transport, or None when there is none.

        A crawler may legitimately be hybrid -- the schedule reads a Naver API
        and falls back to a KBO browser page -- so this is the first transport in
        reporting order rather than a claim that only one exists.
        """
        found = transports_of(self)
        return found[0] if found else None

    @property
    def has_transport(self) -> bool:
        """Return whether the crawler reaches a source at all.

        The inherited path counts. A crawler whose base owns the request code
        reaches a source exactly as one that builds its own client does, and
        reporting otherwise put "no transport was detected; check the
        classifier" on crawlers whose classifier was already right.

        Delegation counts too, for the same reason one level out: the request
        is made, by the crawler this one drives.
        """
        # The inherited path counts. A crawler whose base owns the request code
        # reaches a source exactly as one that builds its own client does, and
        # reporting otherwise put "no transport was detected; check the
        # classifier" on crawlers whose classifier was already right.
        return bool(self.transports) or self.inherited_shared_http or bool(self.delegates_to)

    @property
    def shared_http(self) -> bool:
        """Return whether the crawler uses the shared HTTP client."""
        return Transport.CRAWLER_HTTP_CLIENT in self.transports

    @property
    def owns_transport(self) -> bool:
        """Return whether the crawler has one governed way of reaching a source.

        ``shared_http`` answers a narrower question -- does it use
        ``CrawlerHttpClient`` -- and reading that as the adoption criterion
        scored a browser-first crawler as half-converted. The three crawlers that
        close the whole reliability chain on Playwright have no HTTP client to
        share, and inheriting ``BaseHttpCrawler`` would not change that.

        What actually matters is the second request path. A crawler is governed
        when it either composes the shared client or drives a browser, and does
        *not* carry a raw ``httpx`` client alongside either. That is the same
        condition :func:`advise_row` already flags as an unused second path, so
        this asks the question once instead of inferring the answer from a
        transport the crawler does not have.

        Inheritance counts, because a crawler that reaches the shared client
        through an intermediate base uses it exactly as much as one that builds
        it. Leaving it out made every such crawler report as ungoverned while
        making good use of the client -- and the roadmap then sent an operator to
        convert a crawler that had already been converted.
        """
        if self.shared_http or self.inherited_shared_http:
            return True
        return Transport.PLAYWRIGHT in self.transports and Transport.RAW_HTTPX not in self.transports

    @property
    def replay(self) -> bool:
        """Return whether a replay handler is registered for this crawler."""
        """Return whether a replay handler is registered for this crawler."""
        """Return whether a replay handler is registered for this crawler."""
        return self.module in REPLAY_MODULES


@dataclass(frozen=True)
class CrawlerRow:
    """One row of the matrix: derived facts plus whatever design was declared."""

    facts: ModuleFacts
    design: DesignFacts | None = None

    @property
    def module(self) -> str:
        """Return the crawler module name."""
        return self.facts.module

    @property
    def fully_adopted(self) -> bool:
        """Return whether the crawler closes the whole chain.

        A full chain means the transport is governed, the outcome is typed, and
        the work is recorded, queued, and replayable. A crawler can be perfectly
        useful without it; this only answers "would a replay find its way back".

        ``uses_crawl_result`` is the axis a browser-first crawler has not closed,
        and it is a real gap rather than a structural impossibility: ``CrawlResult``
        models an HTTP fetch outcome, so a crawler driving a browser has no place
        to produce one and needs a browser-side vocabulary of its own. Scoring
        that as "adopted" would retire a gap the matrix cannot otherwise see, so
        it stays required and :attr:`remaining_axes` names it.
        """
        return (
            self.facts.owns_transport
            and self.facts.uses_crawl_result
            and self.facts.ledger
            and self.facts.dead_letter
            and self.facts.replay
        )

    @property
    def remaining_axes(self) -> tuple[str, ...]:
        """Return the required axes this crawler has not closed, in reading order.

        The roadmap ranks crawlers by how close they are, but a bare name gives
        no reason for the ordering, so a browser crawler that appears in it looks
        like a crawler nobody has started on. Naming the axis is what turns the
        list into work someone can pick up.
        """
        facts = self.facts
        gaps: list[tuple[int, str]] = []
        if not facts.owns_transport:
            gaps.append((0, "transport: no governed request path"))
        if not facts.uses_crawl_result:
            gaps.append((1, "typed outcome: no CrawlResult/CrawlOutcome import"))
        if not facts.ledger:
            gaps.append((2, "run ledger"))
        if not facts.dead_letter:
            gaps.append((3, "dead letter queue"))
        if not facts.replay:
            gaps.append((4, "replay handler"))
        return tuple(message for _, message in sorted(gaps))

    def to_dict(self) -> dict[str, Any]:
        """Serialize the row for JSON artifacts."""
        return {
            "module": self.module,
            "base_class": self.facts.base_class,
            "transports": [transport.value for transport in transports_of(self.facts)],
            "owns_throttle": self.facts.owns_throttle,
            "empty_semantics": (self.design.empty.value if self.design else EmptySemantics.COLLAPSED.value),
            "granularity": (self.design.granularity.value if self.design else Granularity.UNKNOWN.value),
            "fallback": (self.design.fallback.value if self.design else Fallback.NONE.value),
            "snapshot": self.facts.snapshot,
            "upstream_dependents": self.facts.upstream_dependents,
            "persistence": self.facts.persistence,
            "ledger": self.facts.ledger,
            "dead_letter": self.facts.dead_letter,
            "replay": self.facts.replay,
            "uses_crawl_result": self.facts.uses_crawl_result,
            "owns_transport": self.facts.owns_transport,
            "fully_adopted": self.fully_adopted,
            "remaining_axes": list(self.remaining_axes),
            "note": (self.design.note if self.design else ""),
        }


#: Replay handlers registered with the dispatcher, by crawler name.
REPLAY_HANDLERS: dict[str, str] = {
    "awards": "award_crawler",
    "roster_transactions": "roster_transaction_crawler",
    "schedule": "schedule_crawler",
    "game_detail": "game_detail_crawler",
    "relay": "relay_crawler",
    "food": "food_crawler",
    "parking": "parking_crawler",
    "seat": "seat_crawler",
    "kbo_event": "kbo_event_crawler",
    "player_movement": "player_movement_crawler",
    "team_history": "team_history_crawler",
    "realtime_issue": "realtime_issue_crawler",
    "preview": "preview_crawler",
    "pbp": "pbp_crawler",
    "player_batting_all_series": "player_batting_all_series_crawler",
    "player_pitching_all_series": "player_pitching_all_series_crawler",
}

#: The module names behind those handlers, for lookup by module.
REPLAY_MODULES: frozenset[str] = frozenset(REPLAY_HANDLERS.values())

#: Design intent, declared by hand. Everything else is derived.
DECLARED: dict[str, DesignFacts] = {
    "award_crawler": DesignFacts(
        granularity=Granularity.SOURCE,
        empty=EmptySemantics.TYPED,
        note="Multi-source aggregation. One source failing is a partial run, not a failed one.",
    ),
    "realtime_issue_crawler": DesignFacts(
        granularity=Granularity.SOURCE,
        empty=EmptySemantics.TYPED,
        fallback=Fallback.ALTERNATE_SOURCE,
        note="Naver API falls back to its HTML listing; Naver and MLBPark are separate replay units.",
    ),
    "roster_transaction_crawler": DesignFacts(
        granularity=Granularity.DATE,
        empty=EmptySemantics.TYPED_CONFIRMED,
        fallback=Fallback.BROWSER,
        note="A quiet day is common, so EMPTY requires the expected section to have been seen.",
    ),
    "schedule_crawler": DesignFacts(
        granularity=Granularity.MONTH,
        empty=EmptySemantics.TYPED_CONFIRMED,
        fallback=Fallback.BROWSER,
        note="Naver API primary with a KBO browser fallback. Feeds nearly every other crawl.",
    ),
    "game_detail_crawler": DesignFacts(
        granularity=Granularity.GAME,
        empty=EmptySemantics.COLLAPSED,
        fallback=Fallback.NONE,
        note="Deferred: large surface with validation and partial-recovery logic to preserve.",
    ),
    "team_history_crawler": DesignFacts(
        granularity=Granularity.SEASON,
        empty=EmptySemantics.TYPED,
        note="One page carries every season, so the replay unit is the page rather than a year. The "
        "page reads once per sweep and its empty case is not routine the way a per-year empty is, so "
        "the read is typed against the document the crawl expects and reports drift separately from "
        "absence.",
    ),
    "kbo_event_crawler": DesignFacts(
        granularity=Granularity.DOCUMENT,
        empty=EmptySemantics.TYPED,
        note="Seven standing pages, most of which are guides and are not supposed to link to an "
        "event, so an empty page is the normal state rather than a failure. It is also what a page "
        "that has stopped being the document the sweep asked for looks like from outside, so the "
        "read is typed against the site's own frame and carries whether retrying could still change "
        "it. `CrawlResult` models an HTTP fetch and this crawl has none; the vocabulary is its own.",
    ),
    "player_movement_crawler": DesignFacts(
        granularity=Granularity.SEASON,
        empty=EmptySemantics.TYPED,
        note="Most years record no transfers, so an empty result is the expected state and must not "
        "be alerted on. It is also what a page that lost its year selector looks like from outside, "
        "so the read is typed against the controls the crawl operates and the year is recorded as "
        "drift -- terminal, not retryable -- rather than as a quiet year. No exception is involved, "
        "which is why the year read is held separately from the failure list.",
    ),
    "food_crawler": DesignFacts(
        granularity=Granularity.TEAM,
        empty=EmptySemantics.TYPED,
        note="A page that could not be read used to arrive as an empty list with a log line and nothing "
        "else, which is indistinguishable from a stadium that genuinely sells nothing. The failure is "
        "now recorded per team and enqueued as that team's own letter, so the replay unit is the "
        "stadium that failed rather than the sweep.",
    ),
    "parking_crawler": DesignFacts(
        granularity=Granularity.TEAM,
        empty=EmptySemantics.TYPED,
        note="Same shape as the food sweep: per-team isolation so one unreadable lot page cannot "
        "quietly become an empty result for the whole stadium.",
    ),
    "seat_crawler": DesignFacts(
        granularity=Granularity.TEAM,
        empty=EmptySemantics.TYPED,
        note="Per-team isolation for the same reason as the food and parking sweeps, and the reason a page "
        "with no seat names is recorded as a failure rather than an empty result: the two were the same "
        "list, and the table aged for weeks with nothing in the ledger to say which one it was.",
    ),
    "relay_crawler": DesignFacts(
        granularity=Granularity.GAME,
        empty=EmptySemantics.TYPED,
        note="Typed per-game outcome. Absence, a mid-game fetch stop and a hard failure are distinct: only a "
        "genuine absence is a clean empty, because reporting a blocked or unparseable crawl as an empty game "
        "tells an operator the source has no relay when it was never asked.",
    ),
    "ticket_crawler": DesignFacts(
        granularity=Granularity.TEAM,
        empty=EmptySemantics.COLLAPSED,
        fallback=Fallback.ALTERNATE_SOURCE,
        note="KBO and team ticket pages use the shared HTTP client; the LG fallback remains explicit.",
    ),
    "preview_crawler": DesignFacts(
        granularity=Granularity.DATE,
        empty=EmptySemantics.TYPED_CONFIRMED,
        fallback=Fallback.BROWSER,
        note="Pregame data for a whole day is fetched at once and an empty pregame day is routine "
        "before first pitch, so EMPTY requires the game's own list to confirm the date holds no "
        "games. The write belongs to the preview batch, which also writes the manifest, so this "
        "crawler records what it read.",
    ),
    "pbp_crawler": DesignFacts(
        granularity=Granularity.GAME,
        empty=EmptySemantics.TYPED,
        fallback=Fallback.NONE,
        note="A browser crawl has no HTTP request, so the page read carries its own vocabulary: a "
        "game with no plays, a blocked crawl, a login redirect and a changed document are four "
        "different answers and only two of them are worth retrying. The crawl does not persist -- "
        "its callers decide whether the rows are a relay refresh or a repair -- so the run records "
        "what was read and the replay stores it.",
    ),
    "player_batting_all_series_crawler": DesignFacts(
        granularity=Granularity.SEASON,
        empty=EmptySemantics.TYPED,
        fallback=Fallback.ALTERNATE_SOURCE,
        note="One season and series is the unit, because that is what the page asks for and what a "
        "replay has to name to reproduce it. A page that cannot be read falls back to DB "
        "aggregation, which is recorded as partial rather than failed -- data was served, but it "
        "is the previously stored rows -- and the fallback monitor already raises that incident, "
        "so queueing a letter as well would make one failure into two.",
    ),
    "player_pitching_all_series_crawler": DesignFacts(
        granularity=Granularity.SEASON,
        empty=EmptySemantics.TYPED,
        fallback=Fallback.ALTERNATE_SOURCE,
        note="The pitching twin of the batting crawl, with the same unit, the same alternate "
        "source and the same reason for reporting a fallback as partial rather than failed.",
    ),
}

#: Migration order decided by upstream impact rather than by how little work is
#: left. The large surfaces are done -- schedule, game detail and relay all feed
#: something downstream, and a silent failure in any of them poisons whatever
#: reads it. Food and parking closed the last unthrottled request path, and the
#: three browser crawlers closed the last page-outcome vocabulary: a browser crawl
#: cannot produce a ``CrawlResult`` because it makes no HTTP request, so each one
#: states what its page said and whether retrying could still change it.
#:
#: What is named here is what comes next, and it must name live work. A priority
#: entry pointing at an already-adopted crawler is worse than no entry at all: the
#: report looks deliberate while directing an operator at finished work, so
#: `verify_priority_order` treats that as drift rather than letting it stand.
#:
#: An entry may only lead the computed order by naming a crawler whose impact
#: already puts it near the top. `verify_priority_order` enforces that: the
#: previous pair led with two crawlers that feed 16 modules and none, while the
#: crawler feeding 143 sat at position 26, so the report was sending an
#: operator to the quietest work on the board. Declared order is a way to
#: override a computed one, and without this check it could override in the
#: opposite direction for as long as nobody re-read the prose above it.
PRIORITY_ORDER: tuple[str, ...] = ()
