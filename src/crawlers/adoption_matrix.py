"""Adoption matrix: how far each crawler has moved onto the shared contract.

Tracks 4 and 5 migrated two crawlers end to end -- transport, run ledger, dead
letter queue, replay. Neither added a framework; each just used the pieces that
already existed. That raises the obvious question for the rest of the fleet:
which ones are close, which are far, and in what order should they move?

The matrix answers that by separating two kinds of fact:

* **Derived** facts are read out of the source. Transport, throttling, snapshot,
  persistence, ledger, dead letter, and replay are all visible in the code, so
  reading them by hand would only create something to forget.
* **Declared** facts are design intent that no tool can infer: what a crawler
  treats as its unit of work, and what it does when a source comes back with
  nothing.

`verify()` cross-checks the two. A crawler that claims a dead letter queue
without a ledger, or that reaches for `httpx` while claiming the shared HTTP
client, fails -- so the matrix cannot quietly drift away from the code it
describes.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from typing import Any

from src.crawlers.adoption_attribution import (
    attribution_of,
    upstream_dependents_of,
)
from src.crawlers.adoption_model import (
    DECLARED,
    PRIORITY_ORDER,
    REPLAY_HANDLERS,
    REPLAY_MODULES,
    CrawlerRow,
    DesignFacts,
    EmptySemantics,
    Fallback,
    Granularity,
    ModuleFacts,
    Transport,
    transports_of,
)
from src.crawlers.adoption_scanning import (
    _ancestor_uses_shared_client,
    _base_name,
    _crawler_class,
    _has_entrypoint,
    _imports_page_outcome_vocabulary,
    _imports_result_vocabulary,
    _module_source,
    _owns,
    _reaches_httpx_itself,
    _reaches_httpx_through_a_helper,
    _resolve_transports,
    delegates_of,
    discover_modules,
)


@dataclass(frozen=True)
class AdoptionMatrix:
    """Every classified crawler plus what the classification found."""

    rows: tuple[CrawlerRow, ...] = field(default_factory=tuple)
    drift: tuple[str, ...] = field(default_factory=tuple)
    advisories: tuple[str, ...] = field(default_factory=tuple)

    def adopted(self) -> tuple[CrawlerRow, ...]:
        """Return the crawlers that close the whole chain."""
        return tuple(row for row in self.rows if row.fully_adopted)

    def by_transport(self, transport: Transport) -> tuple[CrawlerRow, ...]:
        """Return every crawler that reaches a source this way."""
        return tuple(row for row in self.rows if transport in row.facts.transports)

    def roadmap(self) -> tuple[CrawlerRow, ...]:
        """Order the unadopted fetchers for migration.

        Upstream impact comes first: a crawler whose data feeds the readiness
        gate, the SLA tracker and the RAG index poisons all of them when it
        fails silently, so it is migrated before a crawler nothing reads. That
        was the documented rule and it was not implemented -- the order ran on
        nearness alone, which ranks the least-finished crawler first and so put
        the PBP crawler at position 26 of 32 while a crawler feeding nothing
        ranked above it.

        Nearing a finished chain breaks ties within an impact band rather than
        overriding it, because "cheapest to finish" is a tie-breaker among
        equally damaging crawlers, never a reason to delay the damaging one.

        A crawler whose write could not be resolved is ordered last rather than
        by the zero it scored. That zero is the absence of a measurement, not a
        measurement of absence, and ranking on it puts eight crawlers with known
        readers behind ones confirmed to feed nothing.

        That reordering applies only where it is true -- to a crawler with no
        measurement at all. It must not demote one that carries a measured
        impact, because "this caller was not traced" is not a reason to bury the
        two all-series crawlers below every crawler that feeds nothing: they
        resolved their tables from another caller and score 85 and 84 real
        readers. Sorting those by the same flag ranked a silent estimate as if
        it outranked a measurement, and sent the operator after the quietest
        work on the board.
        """
        remaining = [
            row for row in self.rows if not row.fully_adopted and row.facts.has_transport and row.facts.has_entrypoint
        ]

        def nearness(row: CrawlerRow) -> tuple[int, int, int, str]:
            facts = row.facts
            satisfied = sum(
                (
                    facts.owns_transport,
                    facts.uses_crawl_result,
                    facts.ledger,
                    facts.dead_letter,
                    facts.snapshot,
                    facts.persistence,
                    not facts.owns_throttle,
                ),
            )
            # Only a crawler with no measurement is demoted for lacking one. A
            # crawler that already resolved a table has a real reader count, and
            # the unresolved callers beside it are the ones the scan could not
            # trace -- not evidence that the count is untrustworthy.
            attribution = attribution_of(row.module)
            unmeasured = 1 if not attribution.models and attribution.unresolved_callers else 0
            return (unmeasured, -facts.upstream_dependents, -satisfied, row.module)

        sequenced = [row for row in remaining if row.module in PRIORITY_ORDER]
        sequenced.sort(key=lambda row: PRIORITY_ORDER.index(row.module))
        rest = sorted((row for row in remaining if row.module not in PRIORITY_ORDER), key=nearness)
        return (*sequenced, *rest)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the matrix for JSON artifacts."""
        return {
            "summary": {
                "total": len(self.rows),
                "fully_adopted": len(self.adopted()),
                "drift": len(self.drift),
                "advisories": len(self.advisories),
            },
            "rows": [row.to_dict() for row in self.rows],
            "roadmap": [row.module for row in self.roadmap()],
            "drift": list(self.drift),
            "advisories": list(self.advisories),
        }


def scan_module(module: str) -> ModuleFacts:
    """Read one crawler module's source and classify it.

    Args:
        module: Module name, e.g. ``"award_crawler"``.

    Returns:
        The derived facts.

    """
    source = _module_source(module)
    tree = ast.parse(source)
    node = _crawler_class(tree)
    base_class = _base_name(node) if node is not None else ""
    transports = _resolve_transports(
        tree,
        node,
        reaches_httpx=_reaches_httpx_itself(tree) or _reaches_httpx_through_a_helper(module, tree),
    )

    return ModuleFacts(
        module=module,
        base_class=base_class,
        transports=transports,
        # A crawler that reaches for the shared throttle alongside its own
        # transport waits twice and hides the adaptive backoff.
        owns_throttle=("throttle.wait" in source or "delay_async" in source)
        and Transport.CRAWLER_HTTP_CLIENT not in transports,
        snapshot="save_raw_snapshots" in source,
        persistence="SessionLocal" in source,
        ledger=_owns(module, source, ("track_crawl_run",), 1),
        dead_letter=_owns(module, source, ("DeadLetterSpec", "enqueue_failure"), 0),
        uses_crawl_result=_imports_result_vocabulary(tree) or _imports_page_outcome_vocabulary(tree),
        has_entrypoint=_has_entrypoint(tree),
        inherited_shared_http=_ancestor_uses_shared_client(node),
        delegates_to=delegates_of(module, tree),
        upstream_dependents=upstream_dependents_of(module),
    )


def advise_row(row: CrawlerRow) -> list[str]:
    """Return observations that are worth knowing but are not defects.

    A crawler that composes the shared client while inheriting a base that hands
    out raw ``httpx`` clients carries two HTTP paths and uses one. That is not
    broken, but it is exactly the shape that made the award and roster migrations
    necessary, so it belongs on the list.
    """
    facts = row.facts
    notes: list[str] = []
    if facts.shared_http and Transport.RAW_HTTPX in facts.transports:
        notes.append(
            f"{row.module}: uses CrawlerHttpClient but inherits a raw httpx path from "
            f"{facts.base_class or 'its base'}; the second path is unused",
        )
    if facts.uses_crawl_result and not facts.ledger:
        notes.append(f"{row.module}: classifies outcomes but records no run, so failures leave no trace")
    if facts.has_entrypoint and not facts.has_transport:
        # A crawler with an entrypoint but no recognised transport is far more
        # likely to be a gap in detection than a crawler that fetches nothing --
        # unless it drives another crawler, in which case the request is made
        # and the classifier is right. One message covered both shapes and sent
        # the operator to the classifier for five crawlers that had no gap in it.
        notes.append(f"{row.module}: has a crawl entrypoint but no transport was detected; check the classifier")
    if facts.delegates_to and row.facts.has_transport and not row.facts.transports:
        notes.append(
            f"{row.module}: reaches its source by driving "
            f"{', '.join(sorted(facts.delegates_to))}; it has no client of its own",
        )
    return notes


def verify_row(row: CrawlerRow) -> list[str]:
    """Return the ways one row disagrees with its own source.

    Args:
        row: The row to check.

    Returns:
        Human-readable drift messages, empty when the row is consistent.

    """
    facts = row.facts
    design = row.design
    problems: list[str] = []

    if facts.shared_http and facts.owns_throttle:
        problems.append(
            f"{row.module}: uses CrawlerHttpClient but also throttles manually; the wait is doubled",
        )
    if design is not None:
        if design.empty in {EmptySemantics.TYPED, EmptySemantics.TYPED_CONFIRMED} and not facts.uses_crawl_result:
            problems.append(f"{row.module}: declares a typed empty but never uses CrawlResult")
        if design.granularity in {Granularity.DATE, Granularity.MONTH} and not facts.replay:
            problems.append(f"{row.module}: a {design.granularity.value}-granular crawler should have a replay handler")
    if facts.dead_letter and not facts.ledger:
        problems.append(f"{row.module}: enqueues dead letters without recording a run")
    if facts.replay and not facts.dead_letter:
        problems.append(f"{row.module}: replay is registered but the crawler enqueues no dead letters")
    if row.fully_adopted and design is None:
        problems.append(f"{row.module}: closes the whole chain but has no declared design facts")
    return problems


def build_matrix() -> AdoptionMatrix:
    """Classify every crawler module and collect the drift found on the way.

    Returns:
        The matrix, with drift messages attached.

    """
    rows: list[CrawlerRow] = []
    drift: list[str] = []
    advisories: list[str] = []
    for module in discover_modules():
        row = CrawlerRow(facts=scan_module(module), design=DECLARED.get(module))
        rows.append(row)
        drift.extend(verify_row(row))
        advisories.extend(advise_row(row))

    present = set(discover_modules())
    drift.extend(
        f"{module}: declared design for a module that does not exist" for module in DECLARED if module not in present
    )
    drift.extend(verify_priority_order(rows))

    return AdoptionMatrix(rows=tuple(rows), drift=tuple(drift), advisories=tuple(advisories))


def verify_priority_order(rows: list[CrawlerRow], order: tuple[str, ...] = PRIORITY_ORDER) -> list[str]:
    """Return the ways the declared migration order no longer points at work.

    A priority entry naming an adopted crawler is worse than an empty tuple: the
    report still looks deliberate while sending an operator at finished work, and
    nothing else in the matrix would say so. Both halves are checked -- an adopted
    name and a name that is not a crawler at all.

    The order is a parameter rather than read from the module so the check can be
    exercised against orders nobody would declare, which is the only way to prove
    it fires at all.
    """
    by_module = {row.module: row for row in rows}
    problems: list[str] = []
    for module in order:
        row = by_module.get(module)
        if row is None:
            problems.append(f"{module}: declared migration priority but no such crawler")
            continue
        if row.fully_adopted:
            problems.append(f"{module}: declared migration priority but is already adopted")
            continue
        # A declared entry overrides the computed order, so it must not invert the
        # rule it is meant to express. Naming a crawler that feeds nothing while a
        # crawler feeding many is left waiting sends an operator to the least
        # damaging work on the board, which is the opposite of what a priority
        # list is for. Only the declared entries are compared: an undeclared
        # crawler is simply ordered by the axis.
        loudest = max(
            (other for other in rows if other.module not in order),
            key=lambda other: other.facts.upstream_dependents,
            default=None,
        )
        better = loudest.facts.upstream_dependents if loudest is not None else 0
        if loudest is not None and row.facts.upstream_dependents < better:
            problems.append(
                f"{module}: declared migration priority but feeds {row.facts.upstream_dependents} downstream "
                f"modules while {loudest.module} feeds {loudest.facts.upstream_dependents}",
            )
    return problems


def render_markdown(matrix: AdoptionMatrix) -> str:
    """Render the matrix as a markdown table with a drift section.

    Args:
        matrix: The matrix to render.

    Returns:
        Markdown text.

    """
    header = "| crawler | transport | empty | unit | fallback | snapshot | ledger | DLQ | replay |"
    divider = "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
    lines = [header, divider]
    for row in sorted(matrix.rows, key=lambda item: (not item.fully_adopted, item.module)):
        facts = row.facts
        design = row.design
        cells = "| `{module}` | {transport} | {empty} | {unit} | {fallback} | {snap} | {ledger} | {dlq} | {replay} |"
        lines.append(
            cells.format(
                module=module_name(row),
                transport="+".join(t.value for t in transports_of(facts)) or "-",
                empty=(design.empty.value if design else "-"),
                unit=(design.granularity.value if design else "-"),
                fallback=(design.fallback.value if design else "-"),
                snap=_mark(present=facts.snapshot),
                ledger=_mark(present=facts.ledger),
                dlq=_mark(present=facts.dead_letter),
                replay=_mark(present=facts.replay),
            ),
        )

    lines.append("")
    adopted = module_names(matrix.adopted())
    lines.append(f"**Fully adopted ({len(adopted)})**: " + ", ".join(f"`{name}`" for name in adopted))
    lines.append("")
    lines.append("**Migration order** (widest upstream impact first, then fewest satisfied axes; the gap is named):")
    for position, row in enumerate(matrix.roadmap(), start=1):
        gaps = ", ".join(row.remaining_axes)
        suffix = f" -- {gaps}" if gaps else ""
        lines.append(f"{position}. `{module_name(row)}`{suffix}")
    if matrix.advisories:
        lines.append("")
        lines.append("**Advisories**")
        lines.extend(f"- {message}" for message in matrix.advisories)
    if matrix.drift:
        lines.append("")
        lines.append("**Drift**")
        lines.extend(f"- {message}" for message in matrix.drift)
    return "\n".join(lines)


def _mark(*, present: bool) -> str:
    """Return a table cell for a boolean fact."""
    return "Y" if present else "-"


def module_name(row: CrawlerRow) -> str:
    return row.module


def module_names(rows: tuple[CrawlerRow, ...]) -> tuple[str, ...]:
    return tuple(row.module for row in rows)


__all__ = [
    "DECLARED",
    "PRIORITY_ORDER",
    "REPLAY_HANDLERS",
    "REPLAY_MODULES",
    "AdoptionMatrix",
    "CrawlerRow",
    "DesignFacts",
    "EmptySemantics",
    "Fallback",
    "Granularity",
    "ModuleFacts",
    "Transport",
    "advise_row",
    "build_matrix",
    "discover_modules",
    "render_markdown",
    "scan_module",
    "verify_priority_order",
    "verify_row",
]
