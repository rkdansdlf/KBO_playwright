"""Target database resolution, option DTOs, and write-guard validation for RAG index builds."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlsplit, urlunsplit

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


@dataclass(frozen=True, slots=True)
class BuildTargets:
    """Describe the source and index targets for one RAG build."""

    source_db: str
    sparse_index_db: str
    vector_db: str
    target_environment: str
    write_enabled: bool

    def display(self) -> dict[str, object]:
        """Return targets with credentials removed."""
        return {
            "source_db": _redact_url(self.source_db),
            "sparse_index_db": _redact_url(self.sparse_index_db),
            "vector_db": _redact_url(self.vector_db),
            "target_environment": self.target_environment,
            "write_enabled": self.write_enabled,
        }

    def urls(self) -> frozenset[str]:
        """Return every distinct database URL this build will open.

        A build can reach up to three stores, and they overlap: the sparse
        index may live in the same database as the vector store, so
        ``sparse_index_db`` and ``vector_db`` can be the same URL. De-duplicating
        matters because the scheduler probes this set before taking a tier lock,
        and a repeated entry would mean paying for the same query twice.

        Read off the resolved targets rather than recomputed from the
        environment: the resolution has real precedence (``PGVECTOR_TEST_URL``
        beats ``PGVECTOR_URL``) and a second implementation of those rules would
        eventually disagree with the build it is meant to describe.
        """
        return frozenset(url for url in (self.source_db, self.sparse_index_db, self.vector_db) if url)


@dataclass(frozen=True, slots=True)
class IncrementalSelectionOptions:
    """Describe target state used by content-aware candidate selection."""

    source_table: str | None = None
    vector_session: Session | None = None
    desired_index_version: str | None = None
    desired_embedding_fingerprint: str | None = None
    include_healthy: bool = False
    repair_legacy_fingerprint: bool = False
    vector_key_presence: bool = False
    content_presence: bool = False
    play_presence: bool = False


@dataclass(frozen=True, slots=True)
class BuildSourceOptions:
    """Describe source traversal and incremental filtering options."""

    season: int | None = None
    limit: int | None = None
    offset: int = 0
    skip_existing: bool = False
    desired_embedding_fingerprint: str | None = None
    repair_legacy_fingerprint: bool = False
    vector_key_presence: bool = False
    content_presence: bool = False
    play_presence: bool = False
    exclude_ids: frozenset[str] = frozenset()


def _redact_url(url: str | None) -> str:
    """Remove credentials from a database URL for logs and reports."""
    if not url:
        return ""
    try:
        parsed = urlsplit(url)
        if not parsed.scheme:
            return url
        host = parsed.hostname or ""
        if parsed.port is not None:
            host = f"{host}:{parsed.port}"
        return urlunsplit((parsed.scheme, host, parsed.path, parsed.query, parsed.fragment))
    except ValueError:
        return "<redacted-invalid-url>"


def _provider_target_errors(
    embedding_mode: str,
    target_environment: str,
    vector_url: str,
) -> list[str]:
    """Return provider and vector target validation errors."""
    errors: list[str] = []
    if not vector_url:
        errors.append("PGVECTOR_URL or PGVECTOR_TEST_URL is required for the vector target")
    if embedding_mode == "deterministic" and target_environment != "staging":
        errors.append("deterministic embedding requires RAG_TARGET_ENV=staging")
    if embedding_mode == "configured" and not os.getenv("OPENROUTER_API_KEY"):
        errors.append("configured embedding requires OPENROUTER_API_KEY")
    return errors


def _index_target_errors(source_url: str, sparse_url: str, vector_url: str) -> list[str]:
    """Return cross-database target separation and dialect errors."""
    errors: list[str] = []
    if sparse_url and _redact_url(source_url) == _redact_url(sparse_url):
        errors.append("source and sparse index targets must be different")
    if sparse_url and vector_url and _redact_url(sparse_url) == _redact_url(vector_url):
        errors.append("sparse index and vector targets must be different")
    if sparse_url and not urlsplit(sparse_url).scheme.startswith("postgres"):
        errors.append("RAG_INDEX_DB_URL must target PostgreSQL for staging writes")
    return errors


def _sparse_vector_target_errors(vector_url: str) -> list[str]:
    """Return errors for the effective sparse/vector target shape."""
    if not vector_url:
        return ["sparse index targets require PGVECTOR_URL or PGVECTOR_TEST_URL"]
    if not vector_url.lower().startswith("postgres"):
        return ["sparse index targets require a PostgreSQL vector URL"]
    return []


def _write_target_errors(
    source_url: str,
    sparse_url: str,
    vector_url: str,
    target_environment: str,
) -> list[str]:
    """Return write-target safety errors for a non-dry-run build.

    The environment and the engine are separate questions; what must not
    separate is the opt-in, which every production write still needs.

    A production build may leave ``RAG_INDEX_DB_URL`` unset, meaning the sparse
    index lives in the target database -- which is where it lives today, inside
    the operational database next to the rows it indexes. Staging keeps the
    stricter rule: a staging build must name its own sparse store, so an
    experiment cannot default into the operational one.
    """
    errors: list[str] = []
    if not sparse_url and target_environment != "production":
        errors.append("non-dry-run staging builds require an explicit RAG_INDEX_DB_URL")
    if target_environment not in {"staging", "production"}:
        errors.append("non-dry-run builds require RAG_TARGET_ENV=staging or production")
    if os.getenv("RAG_INDEX_ALLOW_WRITE") != "1":
        errors.append("non-dry-run builds require RAG_INDEX_ALLOW_WRITE=1")
    if target_environment == "production" and os.getenv("RAG_INDEX_ALLOW_PRODUCTION_WRITE") != "1":
        errors.append("production builds require RAG_INDEX_ALLOW_PRODUCTION_WRITE=1")
    errors.extend(_index_target_errors(source_url, sparse_url, vector_url))
    return errors


#: Environment variables that can point a RAG build at a database other than
#: ``DATABASE_URL``. A build resolves its source from
#: :data:`SOURCE_URL_ENV_VARS`, its sparse store from
#: :data:`RAG_INDEX_URL_ENV_VAR`, and its vector store from
#: :data:`VECTOR_URL_ENV_VARS` -- so a single-store deployment is not the only
#: shape, and anything asking "which databases will this touch?" has to resolve
#: rather than assume the default.
SOURCE_URL_ENV_VARS = ("RAG_SOURCE_DB_URL",)
RAG_INDEX_URL_ENV_VAR = "RAG_INDEX_DB_URL"
VECTOR_URL_ENV_VARS = ("PGVECTOR_TEST_URL", "PGVECTOR_URL")


def planned_rag_target_urls(*, embedding_mode: str = "planning") -> frozenset[str]:
    """Return the databases a build would open, without validating the write guards.

    The scheduler asks this *before* taking a tier lock, so it needs the answer
    without the exceptions that a real build raises. Resolution happens through
    :func:`_resolve_build_targets` in dry-run mode for exactly that reason: the
    precedence between the vector variables is not something to restate here,
    because a second implementation is a second opinion that eventually disagrees
    with the build it claims to describe.

    A configuration the build would reject still reports the operational
    database rather than nothing. Failing closed here would skip the job and
    leave the operator with silence instead of the guard's own message. The one
    exception is a deployment with **no dense target at all**, which reports
    nothing: the build cannot start, so there is no database for the gate to
    protect, and naming one would only let the job take a tier lock to fail on a
    precondition it could have read before acquiring it.
    """
    # Imported here for the same reason `main` does it: `src.db.engine` builds
    # the operational engine at import time, and this module is imported by the
    # scheduler on every job tick purely to answer "which databases would a build
    # touch".
    from src.db.engine import DATABASE_URL

    resolved = _resolve_target_databases()
    if not resolved.vector_db:
        # No dense target at all: no vector URL, so the build stops on this
        # precondition inside ``main`` and there is nothing for a scheduler to
        # open. Naming the operational database instead would let the job take a
        # tier lock only to fail on a check it could have read beforehand.
        return frozenset()

    try:
        targets = _resolve_build_targets(
            os.getenv(SOURCE_URL_ENV_VARS[0]) or DATABASE_URL,
            target_db_url=DATABASE_URL,
            embedding_mode=embedding_mode,
            dry_run=True,
        )
    except ValueError, TypeError:
        # A configuration the build will reject anyway. Reporting the
        # operational database keeps the gate honest -- the job still has to
        # read before its own guard rejects the write -- and reporting nothing
        # would let a broken deployment look like a reachable one.
        return frozenset({DATABASE_URL})

    # ``BuildTargets`` omits ``target_db_url`` when a separate sparse store is
    # configured, but the build opens the operational database regardless,
    # through the shared engine and the vector-backend checks in ``main``. The
    # union is what the gate needs: under-reporting a database the job touches
    # is exactly the hole this function exists to close.
    return targets.urls() | {DATABASE_URL}


@dataclass(frozen=True, slots=True)
class ResolvedTargetDatabases:
    """Where a build would read and write, before any guard runs.

    Split out of :func:`_resolve_build_targets` because the scheduler has to
    answer "does this deployment have a dense target at all?" without the
    write guards, and asking a question of a function whose job is to enforce
    them means either duplicating the precedence or triggering the guards.
    """

    sparse_index_db: str
    configured_vector_url: str
    vector_db: str


def _resolve_target_databases() -> ResolvedTargetDatabases:
    """Resolve the sparse and vector stores for a build.

    The precedence between the vector environment variables is defined once, here,
    because a second implementation is a second opinion that eventually disagrees
    with the build it claims to describe.
    """
    configured_sparse_url = os.getenv(RAG_INDEX_URL_ENV_VAR, "")
    configured_vector_url = next((os.getenv(name, "") for name in VECTOR_URL_ENV_VARS if os.getenv(name)), "")
    vector_db = configured_vector_url
    return ResolvedTargetDatabases(
        sparse_index_db=configured_sparse_url,
        configured_vector_url=configured_vector_url,
        vector_db=vector_db,
    )


def _resolve_build_targets(
    source_db_url: str,
    *,
    target_db_url: str | None = None,
    embedding_mode: str,
    dry_run: bool,
) -> BuildTargets:
    """Resolve and validate explicit source, sparse, and vector build targets."""
    target_db_url = target_db_url or source_db_url
    resolved = _resolve_target_databases()
    configured_sparse_url = resolved.sparse_index_db
    configured_vector_url = resolved.configured_vector_url
    vector_db = resolved.vector_db
    target_environment = os.getenv("RAG_TARGET_ENV", "").strip().lower()
    errors = _provider_target_errors(embedding_mode, target_environment, vector_db)
    if not dry_run:
        errors.extend(_sparse_vector_target_errors(configured_vector_url))
        errors.extend(
            _write_target_errors(
                source_db_url,
                configured_sparse_url,
                vector_db,
                target_environment,
            )
        )
    if errors:
        details = "; ".join(errors)
        error_message = f"RAG target guard failed: {details}"
        raise ValueError(error_message)
    return BuildTargets(
        source_db=source_db_url,
        sparse_index_db=configured_sparse_url or target_db_url,
        vector_db=vector_db,
        target_environment=target_environment,
        write_enabled=not dry_run,
    )
