"""Adoption matrix write attribution: where a crawler's rows actually land.

A crawler may write through its own repository, through a helper it calls, or
through a repository it hands rows to. This module follows those paths and
reports what it could and could not resolve, on top of
:mod:`src.crawlers.adoption_scanning`.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from functools import cache

from src.crawlers.adoption_scanning import (
    _crawler_instances,
    _crawler_instances_here,
    _crawler_results,
    _expanded_carried,
    _handed_result,
    _is_a_writer,
    _is_write_call,
    _iter_source_files,
    _model_reader_files,
    _models_owned_by,
    _parse_or_none,
    _produced_names,
    _rows_built_with,
    _scopes,
    written_models,
)


def upstream_reader_files(module: str) -> frozenset[str]:
    """Return the distinct modules that read what ``module`` feeds.

    Args:
        module: Crawler module name.

    Returns:
        Repository-relative paths of the readers. A reader that imports several
        of the crawler's tables appears once.

    """
    by_model = _model_reader_files()
    readers: set[str] = set()
    for model in written_models(module):
        readers |= by_model.get(model, frozenset())
    return frozenset(readers)


@dataclass(frozen=True)
class Attribution:
    """What a crawler's upstream impact could and could not be measured from.

    ``upstream_dependents`` alone cannot tell "nothing reads this" from "the
    write could not be resolved". The two call for opposite responses -- one is a
    measurement, the other a gap in the analysis -- and they arrived here with
    the same value, so a roadmap could send an operator after a crawler whose
    readers were simply never found.

    That first division is between crawlers. This one is between the callers of
    a crawler that resolves no table, and they are the same mistake one level
    down: a caller that hands its rows to a writer the analysis could not follow
    and a caller that persists nothing both used to appear in one list. The first
    is a gap in the attribution; the second is the crawler working as intended,
    and answering them the same way sends an operator to a smoke check.

    ``unresolved_callers`` does not say *why* the destination could not be
    resolved. It could be a file, a table behind a dialect branch, or a writer
    this scan cannot follow -- determining that is a separate question from
    whether there is one, and the answer here is honest about stopping short of
    it rather than guessing.
    """

    module: str
    models: frozenset[str]
    reader_files: frozenset[str]
    unresolved_callers: tuple[str, ...]
    non_persisting_callers: tuple[str, ...] = ()

    @property
    def attributed(self) -> bool:
        """Return whether at least one writer resolved to a table."""
        return bool(self.models)

    @property
    def readers(self) -> int:
        """Return how many distinct modules read the resolved tables."""
        return len(self.reader_files)


@cache
def attribution_of(module: str) -> Attribution:
    """Return the measured attribution for one crawler.

    Args:
        module: Crawler module name.

    Returns:
        The resolved tables, the modules reading them, the callers whose write
        could not be resolved, and the callers that persisted nothing.

    """
    models = written_models(module)
    readers = upstream_reader_files(module)
    unresolved, non_persisting = _callers_by_intent(module)
    return Attribution(
        module=module,
        models=models,
        reader_files=readers,
        unresolved_callers=tuple(sorted(unresolved)),
        non_persisting_callers=tuple(sorted(non_persisting)),
    )


def _callers_by_intent(module: str) -> tuple[set[str], set[str]]:
    """Split the callers of a crawler by what they did with its rows.

    The criterion is the handoff, not the import. A crawler whose own tables are
    resolved elsewhere was previously reported against every module that merely
    imports it, which produced a list of readers for a write nobody made -- and
    for a crawler that persists nothing at all, it was the *only* list it had, so
    a smoke check that fetches and asserts read the same as a pipeline that lost
    its rows.

    A caller that asked the crawler to persist its own rows is excluded from
    both lists. Those rows were not handed anywhere by the caller:
    ``run_daily_update`` reads back the ticket prices it just saved only to count
    them, and the table the rows reached is already attributed to the crawler
    that filled it. Counting that as an untraced write claims a write was missed
    when the write had in fact been resolved.

    Returns:
        The callers whose write could not be resolved, and the callers that
        persisted nothing at all.

    """
    unresolved: set[str] = set()
    non_persisting: set[str] = set()
    for path in _iter_source_files():
        tree = _parse_or_none(path)
        if tree is None:
            continue
        symbols = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == f"src.crawlers.{module}"
            for alias in node.names
        }
        if not symbols or not _produced_names(tree, symbols):
            continue
        if _asked_crawler_to_save(tree, symbols) or _models_owned_by(path, module):
            continue
        if _hands_rows_to_a_writer(tree, symbols):
            unresolved.add(str(path))
        else:
            non_persisting.add(str(path))
    return unresolved, non_persisting


def _hands_rows_to_a_writer(tree: ast.Module, symbols: set[str]) -> bool:
    """Return whether a caller passes its rows to something that writes.

    Uses the same scope walk and the same :func:`_is_a_writer` judgement that
    :func:`_models_owned_by` applies, so the two cannot disagree about what a
    write is: a caller this reports as untraced is one whose write the
    attribution path also had the chance to resolve, and a writer to a file
    rather than a table counts as a write whose destination is unknown.
    """
    instances = _crawler_instances(tree, symbols)
    if not instances:
        # The caller uses the crawler as a helper rather than a fetcher, so the
        # rows it builds have no bound result name to follow.
        return bool(_rows_built_with(tree, symbols))
    for scope in _scopes(tree):
        results = _crawler_results(scope, instances)
        if not results:
            continue
        carried = _expanded_carried(scope, results)
        if any(
            isinstance(node, ast.Call) and _is_a_writer(node) and _handed_result(node, carried)
            for node in ast.walk(scope)
        ):
            return True
    return False


def _asked_crawler_to_save(tree: ast.Module, symbols: set[str]) -> bool:
    """Return whether a caller turned on the crawler's own persistence.

    Read from the call that produced the result, not from the crawler's source:
    the flag is the caller's decision, and a crawler that supports saving is
    not thereby saving. A caller that sets it has already accounted for the
    write the rows will reach.

    Asked per scope, because one name serves several crawlers in these callers.
    ``crawl_p0_data`` binds ``crawler`` to the roster, event and ticket crawlers
    in three functions, and a whole-file question is answered by whichever of
    them set ``save`` -- so a crawler that was never asked to persist came away
    exempt, and an exemption is precisely what must not be inherited.
    """
    return any(_scope_asked_to_save(scope, symbols) for scope in _scopes(tree))


def _scope_asked_to_save(scope: ast.AST, symbols: set[str]) -> bool:
    """Return whether one scope turned on the crawler's own persistence."""
    instances = _crawler_instances_here(scope, symbols)
    if not instances:
        return False

    def calls_the_crawler(call: ast.AST) -> bool:
        return (
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Attribute)
            and isinstance(call.func.value, ast.Name)
            and call.func.value.id in instances
        )

    for node in ast.walk(scope):
        if not isinstance(node, ast.Call) or not calls_the_crawler(node):
            continue
        # A caller that names the save decision -- whether a literal ``save=True``
        # or the CLI flag it forwards -- has already accounted for the write, so
        # it is not a path the analysis failed to follow. Reading only the
        # literal treated ``save=args.save`` as if it were unknown, when the
        # unknown is resolved the moment the flag is set.
        if any(keyword.arg == "save" for keyword in node.keywords):
            return True
        # An explicit write call on the crawler itself is the caller driving the
        # crawler's persistence -- ``crawler.save_to_db(records)`` persists the
        # rows it just crawled, through the crawler's own method. That is the
        # same shape as a ``save=True`` argument: the caller decided where the
        # write goes, so it is not an untraced path.
        if isinstance(node.func, ast.Attribute) and _is_write_call(node.func.attr):
            return True
    return False


def _is_literal_true(keyword: ast.keyword) -> bool:
    """Return whether a keyword literally asks for ``True``.

    Only a literal counts. ``save=save`` forwards whatever the caller was given,
    so reading it as an instruction to persist would exempt every caller that
    offers a ``--save`` flag -- including the ones that spend most of their time
    without it. The literal is the claim the crawler will act on.
    """
    return keyword.arg == "save" and isinstance(keyword.value, ast.Constant) and keyword.value.value is True


def upstream_dependents_of(module: str) -> int:
    """Return how many non-crawler modules read the data ``module`` feeds.

    Args:
        module: Crawler module name.

    Returns:
        The number of distinct modules reading the tables the crawler writes.
        Zero for a crawler nothing downstream depends on.

    """
    return len(upstream_reader_files(module))
