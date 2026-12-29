"""Restore detection: an external ledger of expected database state.

The 2026-12-13 incident is the motivating case. ``bega_prod`` was silently
restored to a 2026-11-02 snapshot, so repairs applied on 12-03..12-10 vanished.
Nothing *failed*: the database was internally consistent, it was just older.
The only signal that caught it was a human spot-checking a repaired value.

This module keeps the expected state **outside** the database, because a
ledger stored in the database it describes is restored together with it and
therefore cannot witness the restore. It answers one question:

    Does the database still look like the state an operator last trusted?

It deliberately does **not** answer "is the database correct", and it never
repairs anything. Its outputs are verdicts:

``MATCH``
    Every primary signal equals or has advanced past the trusted value.
``ROLLBACK_SUSPECTED``
    A primary signal went backwards, or an approved repair fingerprint is
    gone, with no explicit explanation on record.
``EXPLAINED``
    The regressions are each covered by an approval recorded in the ledger.
``UNKNOWN``
    Signals were unavailable or ambiguous. Never treated as a match.
``IDENTITY_MISMATCH``
    The cluster/database is not the one the ledger was written for.

Signal hierarchy matters. ``MAX(id)`` regression is a *secondary* clue: only
append-only tables can be trusted to never shrink, while ordinary row counts
fall for legitimate reasons (cleanup, deletes). An approved repair
fingerprint is stronger than any counter: ids can keep growing while the
repaired values are gone, which is exactly what a restore-then-replay looks
like.

The three documents are kept apart on purpose:

* ``observed_state`` -- what the last observation saw. Updated freely.
* ``trusted_state`` -- what an operator last accepted. Only ``observe``
  promotes it, and only from a non-suspect verdict unless ``--approve``
  records an explicit override.
* ``repair_history`` -- append-only approvals of individual repairs with
  their evidence digest.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import inspect, text
from sqlalchemy.engine import Connection

from src.db.sql_identifier import UnsafeIdentifierError, quote_identifier
from src.utils.durable_json import (
    DurableJsonError,
    FileLock,
    atomic_write_json,
    payload_checksum,
    read_json_strict,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
LEDGER_ENV_VAR = "KBO_STATE_LEDGER_PATH"
ENVIRONMENT_ENV_VAR = "KBO_STATE_ENVIRONMENT"
DEFAULT_LEDGER_ROOT = Path(__file__).resolve().parents[2] / "data" / "state_ledger"
MAX_HISTORY_ENTRIES = 100

VERDICT_MATCH = "MATCH"
VERDICT_ROLLBACK = "ROLLBACK_SUSPECTED"
VERDICT_EXPLAINED = "EXPLAINED"
VERDICT_UNKNOWN = "UNKNOWN"
VERDICT_IDENTITY_MISMATCH = "IDENTITY_MISMATCH"

EXIT_CODES = {
    VERDICT_MATCH: 0,
    VERDICT_EXPLAINED: 0,
    VERDICT_ROLLBACK: 1,
    VERDICT_UNKNOWN: 2,
    VERDICT_IDENTITY_MISMATCH: 3,
}

#: How a marker's direction is judged.
KIND_APPEND_ONLY = "append_only"
KIND_SCHEMA = "schema"
KIND_ROW_COUNT = "row_count"

#: How a fingerprint's direction is judged.
FINGERPRINT_INVARIANT = "invariant"
"""A repaired value: any change means the repair is no longer present."""

FINGERPRINT_DEFECT_BASELINE = "defect_baseline"
"""A known defect backlog: a decrease is progress, an increase is a regression."""

#: Delta classifications.
DELTA_MATCH = "match"
DELTA_REGRESSION = "regression"
DELTA_SECONDARY = "secondary_downgrade"
DELTA_UNAVAILABLE = "unavailable"
DELTA_CONTRACT = "contract_changed"

#: Distinguishes "key absent" from "key present with a measured NULL".
_MISSING = object()


class LedgerError(RuntimeError):
    """The ledger cannot be used safely for this operation."""


class LedgerIdentityMismatchError(LedgerError):
    """The database is not the one the ledger describes."""


class LedgerGenerationConflictError(LedgerError):
    """Another writer advanced the ledger between read and write."""


@dataclass(frozen=True)
class MarkerSpec:
    """One measurable database signal.

    Attributes:
        key: Stable ledger key, e.g. ``correction_audit_trail.max_id``.
        table: Source table.
        column: Aggregated column (``MAX(col)`` or ``COUNT(*)``).
        kind: One of :data:`KIND_APPEND_ONLY`, :data:`KIND_SCHEMA`,
            :data:`KIND_ROW_COUNT`.

    """

    key: str
    table: str
    column: str
    kind: str


#: Append-only tables: their MAX(id) can only grow. A regression here is a
#: strong restore signal, unlike a plain row count.
APPEND_ONLY_MARKERS: tuple[MarkerSpec, ...] = (
    MarkerSpec("correction_audit_trail.max_id", "correction_audit_trail", "id", KIND_APPEND_ONLY),
    MarkerSpec("crawl_execution_runs.max_id", "crawl_execution_runs", "id", KIND_APPEND_ONLY),
    MarkerSpec("rag_chunks.max_id", "rag_chunks", "id", KIND_APPEND_ONLY),
    MarkerSpec("game.max_id", "game", "id", KIND_APPEND_ONLY),
    MarkerSpec("crawl_dead_letters.max_id", "crawl_dead_letters", "id", KIND_APPEND_ONLY),
    MarkerSpec("notification_incidents.max_id", "notification_incidents", "id", KIND_APPEND_ONLY),
    MarkerSpec("notification_deliveries.max_id", "notification_deliveries", "id", KIND_APPEND_ONLY),
)

#: Schema contract: a regression means old migrations are back in place.
SCHEMA_MARKERS: tuple[MarkerSpec, ...] = (
    MarkerSpec("schema_migrations.max_version", "schema_migrations", "version", KIND_SCHEMA),
)

#: Secondary signals only. A decrease is a hint, never proof.
ROW_COUNT_MARKERS: tuple[MarkerSpec, ...] = (
    MarkerSpec("game.row_count", "game", "id", KIND_ROW_COUNT),
    MarkerSpec("rag_chunks.row_count", "rag_chunks", "id", KIND_ROW_COUNT),
)


@dataclass(frozen=True)
class FingerprintSpec:
    """A named value that a repair is expected to leave behind.

    Fingerprints are the signal a restore cannot hide by replaying new rows:
    the counters keep increasing while the repaired value is gone.
    """

    name: str
    description: str
    sql: str
    direction: str = FINGERPRINT_INVARIANT


DEFAULT_FINGERPRINTS: tuple[FingerprintSpec, ...] = (
    FingerprintSpec(
        "pitching_hbp_2026_regular",
        "2026 regular-season pitching HBP after the bbhp correction (expected 838).",
        "select coalesce(sum(g.hit_batters),0) from game_pitching_stats g "
        "join game m on m.game_id=g.game_id join kbo_seasons s on s.season_id=m.season_id "
        "where s.season_year=2026 and s.league_type_code='0'",
    ),
    FingerprintSpec(
        "batting_walks_2024_regular",
        "2024 regular-season batting walks after the Naver re-collection (expected 5262).",
        "select coalesce(sum(g.walks),0) from game_batting_stats g "
        "join game m on m.game_id=g.game_id join kbo_seasons s on s.season_id=m.season_id "
        "where s.season_year=2024 and s.league_type_code='0'",
    ),
    FingerprintSpec(
        "allstar_season_rows",
        "All-star seasons classified with league_type_code 6 (13 after the 12-07 repair).",
        "select count(*) from kbo_seasons where league_type_code='6'",
    ),
    FingerprintSpec(
        "allstar_rag_chunks_code6",
        "RAG chunks of all-star games carrying league_type_code 6 (190 after the 12-10 repair).",
        "select count(*) from rag_chunks where league_type_code='6'",
    ),
    FingerprintSpec(
        "null_player_id_pitching",
        "Game pitching rows without a player_id (a known backlog, not a repaired value).",
        "select count(*) from game_pitching_stats where player_id is null",
        FINGERPRINT_DEFECT_BASELINE,
    ),
    FingerprintSpec(
        "psb_2026_walks_hbp_null",
        "2026 season batting rows missing walks or hbp (0 after the 12-04 write-path fix).",
        "select count(*) from player_season_batting where season=2026 and (walks is null or hbp is null)",
    ),
)


@dataclass
class Delta:
    """Difference between a trusted and an observed signal."""

    key: str
    kind: str
    trusted: Any
    observed: Any
    classification: str
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable form."""
        return {
            "key": self.key,
            "kind": self.kind,
            "trusted": self.trusted,
            "observed": self.observed,
            "classification": self.classification,
            "detail": self.detail,
        }

    @property
    def signature(self) -> str:
        """Return the stable key an explanation must cover."""
        return f"{self.key}:{self.classification}"


@dataclass
class Verdict:
    """Outcome of comparing observed state with trusted state."""

    verdict: str
    deltas: list[Delta] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    unexplained: list[Delta] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        """Return the CLI exit code for this verdict."""
        return EXIT_CODES[self.verdict]

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable form."""
        return {
            "verdict": self.verdict,
            "exit_code": self.exit_code,
            "deltas": [delta.to_dict() for delta in self.deltas],
            "unexplained": [delta.signature for delta in self.unexplained],
            "warnings": list(self.warnings),
        }


@dataclass
class ObservedState:
    """Signals read from the database at one moment."""

    observed_at: str
    identity: dict[str, Any]
    markers: dict[str, Any]
    contract: dict[str, Any]
    fingerprints: dict[str, Any]
    unavailable: list[str] = field(default_factory=list)
    marker_specs: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable form."""
        return {
            "observed_at": self.observed_at,
            "identity": self.identity,
            "markers": self.markers,
            "marker_specs": self.marker_specs,
            "contract": self.contract,
            "fingerprints": self.fingerprints,
            "unavailable": list(self.unavailable),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> ObservedState:
        """Rebuild from a ledger document."""
        return cls(
            observed_at=str(payload.get("observed_at", "")),
            identity=dict(payload.get("identity") or {}),
            markers=dict(payload.get("markers") or {}),
            contract=dict(payload.get("contract") or {}),
            fingerprints=dict(payload.get("fingerprints") or {}),
            unavailable=list(payload.get("unavailable") or []),
            marker_specs=dict(payload.get("marker_specs") or {}),
        )


@dataclass
class LedgerDocument:
    """The on-disk ledger: observed, trusted, and repair history kept apart."""

    generation: int
    identity: dict[str, Any]
    trusted_state: dict[str, Any]
    observed_state: dict[str, Any] = field(default_factory=dict)
    repair_history: list[dict[str, Any]] = field(default_factory=list)
    explanations: list[dict[str, Any]] = field(default_factory=list)
    history: list[dict[str, Any]] = field(default_factory=list)
    schema_version: int = SCHEMA_VERSION
    checksum: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Return the document, checksum recomputed over the current payload."""
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "generation": self.generation,
            "identity": self.identity,
            "trusted_state": self.trusted_state,
            "observed_state": self.observed_state,
            "repair_history": self.repair_history,
            "explanations": self.explanations,
            "history": self.history,
        }
        payload["checksum"] = payload_checksum(payload)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> LedgerDocument:
        """Validate and rebuild a ledger document.

        Raises:
            DurableJsonError: The document is corrupted or of an unsupported
                schema. It is never replaced with a default.

        """
        version = payload.get("schema_version")
        if version != SCHEMA_VERSION:
            msg = f"unsupported ledger schema_version={version!r} (expected {SCHEMA_VERSION})"
            raise DurableJsonError(msg)
        stored = payload.get("checksum")
        if not isinstance(stored, str) or stored != payload_checksum(payload):
            msg = "ledger checksum does not match its contents (corrupted or hand-edited)"
            raise DurableJsonError(msg)
        for key in ("generation", "identity", "trusted_state"):
            if key not in payload:
                msg = f"ledger is missing required field {key!r}"
                raise DurableJsonError(msg)
        return cls(
            generation=int(payload["generation"]),
            identity=dict(payload["identity"]),
            trusted_state=dict(payload["trusted_state"]),
            observed_state=dict(payload.get("observed_state") or {}),
            repair_history=list(payload.get("repair_history") or []),
            explanations=list(payload.get("explanations") or []),
            history=list(payload.get("history") or []),
            schema_version=int(version),
            checksum=stored,
        )


def utc_now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def ledger_path_for(database: str, root: Path | None = None) -> Path:
    """Resolve the ledger path for ``database``.

    An explicit ``KBO_STATE_LEDGER_PATH`` wins so an operator can keep the
    ledger on a separate volume from the checkout.
    """
    override = os.getenv(LEDGER_ENV_VAR)
    if override:
        return Path(override)
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", database or "unknown")
    return (root or DEFAULT_LEDGER_ROOT) / f"{safe}.json"


def _quoted(identifier: str) -> str:
    """Quote a SQL identifier after validating it is a plain name."""
    try:
        return quote_identifier(identifier)
    except UnsafeIdentifierError as exc:
        msg = f"unsafe SQL identifier {identifier!r}"
        raise LedgerError(msg) from exc


def _scalar(value: object) -> object:
    """Normalise a DB scalar into something JSON can round-trip."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


def _run_scalar(session: Session, sql: str) -> object:
    """Execute a scalar query inside a savepoint so a failure cannot poison the session."""
    with session.begin_nested():
        return _scalar(session.execute(text(sql)).scalar())


def _table_exists(session: Session, table: str) -> bool:
    """Return whether ``table`` exists in the session's database."""
    return inspect(session.connection()).has_table(table)


def collect_markers(session: Session, specs: Iterable[MarkerSpec]) -> tuple[dict[str, Any], list[str]]:
    """Read each marker, reporting instead of raising when one is unavailable.

    Args:
        session: Open session (read-only usage).
        specs: Marker definitions.

    Returns:
        A tuple ``(markers, unavailable)``. Unavailable markers are named so a
        caller can never mistake a permission error for a match.

    """
    markers: dict[str, Any] = {}
    unavailable: list[str] = []
    for spec in specs:
        if not _table_exists(session, spec.table):
            unavailable.append(spec.key)
            continue
        aggregate = "count(*)" if spec.kind == KIND_ROW_COUNT else f"max({_quoted(spec.column)})"
        sql = f"select {aggregate} from {_quoted(spec.table)}"  # noqa: S608 - identifiers are validated and quoted
        try:
            markers[spec.key] = _run_scalar(session, sql)
        except Exception as exc:  # noqa: BLE001 - a missing grant is data, not a crash
            session.rollback()
            logger.warning("marker %s unavailable: %s", spec.key, type(exc).__name__)
            unavailable.append(spec.key)
    return markers, unavailable


def collect_identity(session: Session, *, environment: str, backup_lineage: str | None = None) -> dict[str, Any]:
    """Describe the database this session points at.

    ``system_identifier`` binds the ledger to one physical cluster; a rehearsal
    cluster started with ``initdb`` has a different one, so a rehearsal can
    never be mistaken for production even when the database name is reused.
    """
    bind = session.get_bind()
    dialect = bind.dialect.name
    identity: dict[str, Any] = {
        "database": getattr(bind.engine.url if isinstance(bind, Connection) else bind.url, "database", None),
        "dialect": dialect,
        "environment": environment,
        "backup_lineage": backup_lineage,
        "system_identifier": None,
        "server_version": None,
    }
    if dialect == "postgresql":
        with session.begin_nested():
            identity["system_identifier"] = _scalar(
                session.execute(text("select system_identifier::text from pg_control_system()")).scalar()
            )
        with session.begin_nested():
            identity["server_version"] = _scalar(session.execute(text("show server_version")).scalar())
    return identity


def collect_index_contract(session: Session) -> dict[str, Any]:
    """Describe the RAG ANN index contract and pgvector version.

    A missing or changed index is a schema regression: the 11-28 incident
    showed that migration history alone does not prove an index exists.
    """
    bind = session.get_bind()
    if bind.dialect.name != "postgresql":
        return {"supported": False}
    contract: dict[str, Any] = {"supported": True, "extension": None, "indexes": {}}
    with session.begin_nested():
        contract["extension"] = _scalar(
            session.execute(text("select extversion from pg_extension where extname='vector'")).scalar()
        )
    rows = session.execute(
        text(
            "select i.relname as index_name, am.amname as method, opc.opcname as opclass, "
            "i.reloptions as options, t.relname as table_name "
            "from pg_index x "
            "join pg_class i on i.oid = x.indexrelid "
            "join pg_class t on t.oid = x.indrelid "
            "join pg_am am on am.oid = i.relam "
            "join pg_opclass opc on opc.oid = x.indclass[0] "
            "where am.amname in ('ivfflat','hnsw') order by i.relname"
        )
    ).all()
    indexes = {
        row.index_name: {
            "table": row.table_name,
            "method": row.method,
            "opclass": row.opclass,
            "options": sorted(row.options or []),
        }
        for row in rows
    }
    contract["indexes"] = indexes
    return contract


def collect_fingerprints(
    session: Session,
    specs: Sequence[FingerprintSpec] = DEFAULT_FINGERPRINTS,
) -> tuple[dict[str, Any], list[str]]:
    """Read each fingerprint, naming the ones that cannot be evaluated."""
    values: dict[str, Any] = {}
    unavailable: list[str] = []
    for spec in specs:
        try:
            values[spec.name] = _run_scalar(session, spec.sql)
        except Exception as exc:  # noqa: BLE001 - missing tables/grants are reported
            session.rollback()
            logger.warning("fingerprint %s unavailable: %s", spec.name, type(exc).__name__)
            unavailable.append(f"fingerprint:{spec.name}")
    return values, unavailable


def collect_observed_state(
    session: Session,
    *,
    environment: str = "unspecified",
    marker_specs: Sequence[MarkerSpec] | None = None,
    fingerprint_specs: Sequence[FingerprintSpec] | None = None,
    backup_lineage: str | None = None,
) -> ObservedState:
    """Read every configured signal from the database.

    The spec arguments default to the module registries but are resolved at
    call time (not bound as default values) so a caller -- or a test -- can
    supply a narrower registry without patching globals.
    """
    specs = (
        tuple(marker_specs) if marker_specs is not None else (*APPEND_ONLY_MARKERS, *SCHEMA_MARKERS, *ROW_COUNT_MARKERS)
    )
    prints = tuple(fingerprint_specs) if fingerprint_specs is not None else DEFAULT_FINGERPRINTS
    markers, unavailable_markers = collect_markers(session, specs)
    fingerprints, unavailable_fingerprints = collect_fingerprints(session, prints)
    contract = collect_index_contract(session)
    identity = collect_identity(session, environment=environment, backup_lineage=backup_lineage)
    unavailable = [*unavailable_markers, *unavailable_fingerprints]
    if not contract.get("supported"):
        unavailable.append("index_contract")
    return ObservedState(
        observed_at=utc_now(),
        identity=identity,
        markers=markers,
        contract=contract,
        fingerprints=fingerprints,
        unavailable=unavailable,
        marker_specs={spec.key: spec.kind for spec in specs},
    )


def _as_int(value: object) -> int | None:
    """Interpret a marker as an integer when it clearly is one."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value)
    return None


def _compare_marker(spec: MarkerSpec, trusted: object, observed: object) -> Delta:
    """Classify one marker's movement against its trusted value.

    ``None`` means "the aggregate was measured and is empty", which is
    different from "could not measure" (that case never reaches here -- the
    marker is absent from the collected mapping). So a trusted value that
    becomes ``None`` is a regression, while ``None`` to ``None`` is a match.
    """
    t, o = _as_int(trusted), _as_int(observed)
    if spec.kind == KIND_ROW_COUNT:
        if t is None or o is None:
            result = Delta(spec.key, spec.kind, trusted, observed, DELTA_UNAVAILABLE, "non-numeric row count")
        elif o < t:
            result = Delta(
                spec.key, spec.kind, trusted, observed, DELTA_SECONDARY, "row count decreased (secondary signal)"
            )
        else:
            result = Delta(spec.key, spec.kind, trusted, observed, DELTA_MATCH)
        return result
    if trusted is None and observed is None:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_MATCH, "no rows recorded yet")
    elif trusted is None:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_MATCH, "first value appeared")
    elif observed is None:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_REGRESSION, "marker vanished (table emptied)")
    elif t is None or o is None:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_UNAVAILABLE, "non-numeric marker")
    elif o < t:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_REGRESSION, "marker moved backwards")
    else:
        result = Delta(spec.key, spec.kind, trusted, observed, DELTA_MATCH)
    return result


def _compare_contract(trusted: dict[str, Any], observed: dict[str, Any]) -> Delta:
    """Compare ANN index contracts, treating a removed/changed index as a regression."""
    key = "index_contract"
    if not trusted.get("supported") or not observed.get("supported"):
        return Delta(key, "contract", trusted, observed, DELTA_UNAVAILABLE, "pgvector contract not measurable here")
    trusted_indexes = dict(trusted.get("indexes") or {})
    observed_indexes = dict(observed.get("indexes") or {})
    problems: list[str] = []
    if trusted.get("extension") != observed.get("extension"):
        problems.append(f"pgvector {trusted.get('extension')} -> {observed.get('extension')}")
    for name, spec in trusted_indexes.items():
        if name not in observed_indexes:
            problems.append(f"index {name} disappeared")
        elif observed_indexes[name] != spec:
            problems.append(f"index {name} changed: {spec} -> {observed_indexes[name]}")
    if problems:
        return Delta(key, "contract", trusted, observed, DELTA_REGRESSION, "; ".join(problems))
    if set(observed_indexes) - set(trusted_indexes):
        return Delta(key, "contract", trusted, observed, DELTA_MATCH, "new ANN index added")
    return Delta(key, "contract", trusted, observed, DELTA_MATCH)


def _compare_fingerprint(name: str, trusted: object, observed: object, direction: str = FINGERPRINT_INVARIANT) -> Delta:
    """Compare a repair fingerprint with its approved value.

    The fingerprint must still hold even when the ids kept growing.

    As with markers, ``None`` is a measured empty value. Only an absent key
    (``observed is _MISSING``) means unmeasurable.

    A ``defect_baseline`` fingerprint is a known backlog, not a repaired value:
    a decrease is progress and an increase is the regression. Measured values
    only -- a non-numeric fingerprint keeps the invariant judgement.
    """
    key = f"fingerprint:{name}"
    if observed is _MISSING:
        return Delta(key, "fingerprint", trusted, None, DELTA_UNAVAILABLE, "not measurable")
    if trusted == observed:
        return Delta(key, "fingerprint", trusted, observed, DELTA_MATCH)
    if trusted is None:
        return Delta(key, "fingerprint", trusted, observed, DELTA_MATCH, "first value appeared")
    if direction == FINGERPRINT_DEFECT_BASELINE and (
        isinstance(trusted, int | float)
        and isinstance(observed, int | float)
        and not isinstance(trusted, bool)
        and not isinstance(observed, bool)
    ):
        if observed < trusted:
            return Delta(key, "fingerprint", trusted, observed, DELTA_MATCH, "defect backlog decreased: progress")
        return Delta(key, "fingerprint", trusted, observed, DELTA_REGRESSION, "defect backlog increased")
    return Delta(
        key,
        "fingerprint",
        trusted,
        observed,
        DELTA_REGRESSION,
        "approved repair value is no longer present",
    )


def compare_states(
    trusted: ObservedState,
    observed: ObservedState,
    *,
    explanations: Sequence[dict[str, Any]] = (),
) -> Verdict:
    """Compare observed with trusted state and produce a verdict.

    Args:
        trusted: Last accepted state.
        observed: State read now.
        explanations: Approval records from the ledger. Each must carry a
            ``signature`` matching a delta's :attr:`Delta.signature`.

    Returns:
        The verdict. Identity differences are reported before any data
        comparison, because comparing two databases is meaningless.

    A ``backup_lineage`` supplied on the observed state is compared against the
    trusted lineage. None means "not asserted" (an ordinary check without
    ``--backup-lineage``), so existing ledgers without lineage keep matching.
    A different non-null lineage is a regression, not an identity mismatch:
    the same cluster can be restored from another backup, and operators must
    still be able to explain or approve that transition.

    """
    if trusted.identity.get("database") != observed.identity.get("database") or trusted.identity.get(
        "system_identifier"
    ) != observed.identity.get("system_identifier"):
        delta = Delta(
            "identity",
            "identity",
            {
                "database": trusted.identity.get("database"),
                "system_identifier": trusted.identity.get("system_identifier"),
            },
            {
                "database": observed.identity.get("database"),
                "system_identifier": observed.identity.get("system_identifier"),
            },
            DELTA_REGRESSION,
            "database or cluster identity differs",
        )
        return Verdict(VERDICT_IDENTITY_MISMATCH, [delta], unexplained=[delta])

    deltas: list[Delta] = []
    trusted_lineage = trusted.identity.get("backup_lineage")
    observed_lineage = observed.identity.get("backup_lineage")
    if observed_lineage is not None:
        if observed_lineage == trusted_lineage:
            deltas.append(Delta("backup_lineage", "identity", trusted_lineage, observed_lineage, DELTA_MATCH))
        elif trusted_lineage is None:
            deltas.append(
                Delta(
                    "backup_lineage",
                    "identity",
                    trusted_lineage,
                    observed_lineage,
                    DELTA_MATCH,
                    "first backup lineage recorded",
                )
            )
        else:
            deltas.append(
                Delta(
                    "backup_lineage",
                    "identity",
                    trusted_lineage,
                    observed_lineage,
                    DELTA_REGRESSION,
                    "backup lineage differs (state may descend from a different backup)",
                )
            )
    known = {spec.key: spec for spec in (*APPEND_ONLY_MARKERS, *SCHEMA_MARKERS, *ROW_COUNT_MARKERS)}
    marker_kinds = dict(trusted.marker_specs) or {key: spec.kind for key, spec in known.items()}
    for key, kind in marker_kinds.items():
        spec = known.get(key) or MarkerSpec(key, "", "", kind)
        if key in trusted.markers and key in observed.markers:
            deltas.append(_compare_marker(spec, trusted.markers[key], observed.markers[key]))
        else:
            deltas.append(
                Delta(
                    key,
                    kind,
                    trusted.markers.get(key),
                    observed.markers.get(key),
                    DELTA_UNAVAILABLE,
                )
            )
    deltas.append(_compare_contract(trusted.contract, observed.contract))
    directions = {spec.name: spec.direction for spec in DEFAULT_FINGERPRINTS}
    for name, value in trusted.fingerprints.items():
        deltas.append(
            _compare_fingerprint(
                name,
                value,
                observed.fingerprints.get(name, _MISSING),
                directions.get(name, FINGERPRINT_INVARIANT),
            )
        )

    explained = {str(item.get("signature")) for item in explanations if item.get("signature")}
    regressions = [d for d in deltas if d.classification == DELTA_REGRESSION]
    unexplained = [d for d in regressions if d.signature not in explained]
    unavailable = [d for d in deltas if d.classification == DELTA_UNAVAILABLE]
    warnings = [f"{d.key}: {d.detail}" for d in deltas if d.classification == DELTA_SECONDARY]

    if regressions:
        verdict = VERDICT_ROLLBACK if unexplained else VERDICT_EXPLAINED
    elif unavailable:
        verdict = VERDICT_UNKNOWN
    else:
        verdict = VERDICT_MATCH
    return Verdict(verdict, deltas, warnings=warnings, unexplained=unexplained)


def load_ledger(path: Path | str) -> LedgerDocument | None:
    """Load the ledger, or ``None`` when it does not exist yet.

    A corrupted file raises; it is never replaced with a fresh document.
    """
    target = Path(path)
    if not target.exists():
        return None
    return LedgerDocument.from_dict(read_json_strict(target))


def save_ledger(path: Path | str, document: LedgerDocument, *, expected_generation: int | None = None) -> str:
    """Persist the ledger atomically under the writer lock.

    Args:
        path: Ledger document.
        document: New content. Its ``generation`` must be one higher than the
            stored one.
        expected_generation: Generation the caller read. When given, a
            concurrent writer that already advanced the file causes
            :class:`LedgerGenerationConflictError` instead of silent overwrite.

    Returns:
        SHA-256 of the written file.

    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(target.with_suffix(target.suffix + ".lock")):
        current = load_ledger(target)
        current_generation = current.generation if current else 0
        if expected_generation is not None and current_generation != expected_generation:
            msg = f"ledger {target} moved from generation {expected_generation} to {current_generation}"
            raise LedgerGenerationConflictError(msg)
        if document.generation <= current_generation:
            msg = f"new generation {document.generation} must exceed stored {current_generation}"
            raise LedgerGenerationConflictError(msg)
        return atomic_write_json(target, document.to_dict())


@dataclass
class ObserveResult:
    """Outcome of an ``observe`` call."""

    verdict: Verdict
    path: Path
    ledger_sha256: str | None
    promoted: bool
    generation: int
    observed: ObservedState

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable form."""
        payload = self.verdict.to_dict()
        payload.update(
            {
                "path": str(self.path),
                "ledger_sha256": self.ledger_sha256,
                "promoted": self.promoted,
                "generation": self.generation,
                "observed_at": self.observed.observed_at,
            }
        )
        return payload


def observe(  # noqa: PLR0913 - keyword-only options keep the CLI mapping direct
    session: Session,
    *,
    path: Path | str | None = None,
    environment: str = "unspecified",
    approve: bool = False,
    reason: str | None = None,
    dry_run: bool = False,
    backup_lineage: str | None = None,
    marker_specs: Sequence[MarkerSpec] | None = None,
    fingerprint_specs: Sequence[FingerprintSpec] | None = None,
) -> ObserveResult:
    """Record the current state, promoting it to trusted only when safe.

    Promotion rules:
      * no ledger yet -- this explicit command creates generation 1;
      * ``MATCH`` -- promote;
      * ``EXPLAINED`` -- promote only with ``approve``;
      * ``ROLLBACK_SUSPECTED`` / ``UNKNOWN`` / ``IDENTITY_MISMATCH`` -- never
        promote without ``approve`` plus a recorded reason.

    ``observed_state`` is refreshed regardless, because it is not trusted
    state and losing it would hide the evidence of the suspect condition.

    When ``backup_lineage`` is omitted, an existing trusted lineage is carried
    forward so a routine observation cannot silently erase it.
    """
    observed = collect_observed_state(
        session,
        environment=environment,
        backup_lineage=backup_lineage,
        marker_specs=marker_specs,
        fingerprint_specs=fingerprint_specs,
    )
    target = Path(path) if path else ledger_path_for(str(observed.identity.get("database") or "unknown"))
    existing = load_ledger(target)

    if existing is None:
        verdict = Verdict(VERDICT_MATCH, warnings=["no prior ledger: this observation becomes the first trusted state"])
        promoted = True
        generation = 1
        document = LedgerDocument(
            generation=generation,
            identity=observed.identity,
            trusted_state=observed.to_dict(),
            observed_state=observed.to_dict(),
            history=[
                {"generation": generation, "event": "observe", "verdict": verdict.verdict, "at": observed.observed_at}
            ],
        )
        if approve and reason:
            document.history[-1]["reason"] = reason
        sha = None if dry_run else save_ledger(target, document, expected_generation=0)
        return ObserveResult(verdict, target, sha, promoted, generation, observed)

    trusted = ObservedState.from_dict(existing.trusted_state)
    trusted_lineage = trusted.identity.get("backup_lineage")
    if backup_lineage is None and trusted_lineage is not None:
        observed.identity["backup_lineage"] = trusted_lineage
    verdict = compare_states(trusted, observed, explanations=existing.explanations)
    may_promote = verdict.verdict == VERDICT_MATCH or bool(
        approve
        and reason
        and verdict.verdict
        in {
            VERDICT_EXPLAINED,
            VERDICT_ROLLBACK,
            VERDICT_UNKNOWN,
        }
    )
    generation = existing.generation + 1
    document = LedgerDocument(
        generation=generation,
        identity=observed.identity,
        trusted_state=observed.to_dict() if may_promote else existing.trusted_state,
        observed_state=observed.to_dict(),
        repair_history=existing.repair_history,
        explanations=existing.explanations,
        history=[
            *existing.history,
            {
                "generation": generation,
                "event": "observe",
                "verdict": verdict.verdict,
                "promoted": may_promote,
                "at": observed.observed_at,
                **({"reason": reason} if reason else {}),
            },
        ][-MAX_HISTORY_ENTRIES:],
    )
    sha = None if dry_run else save_ledger(target, document, expected_generation=existing.generation)
    return ObserveResult(verdict, target, sha, may_promote, generation, observed)


@dataclass
class CheckResult:
    """Outcome of a read-only ``check`` call."""

    verdict: Verdict
    path: Path
    observed: ObservedState
    trusted_generation: int | None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable form."""
        payload = self.verdict.to_dict()
        payload.update(
            {
                "path": str(self.path),
                "trusted_generation": self.trusted_generation,
                "observed_at": self.observed.observed_at,
                "observed": self.observed.to_dict(),
            }
        )
        return payload


def check(  # noqa: PLR0913 - keyword-only options mirror the CLI mapping
    session: Session,
    *,
    path: Path | str | None = None,
    environment: str = "unspecified",
    backup_lineage: str | None = None,
    marker_specs: Sequence[MarkerSpec] | None = None,
    fingerprint_specs: Sequence[FingerprintSpec] | None = None,
) -> CheckResult:
    """Compare the database against the ledger without writing anything.

    ``backup_lineage`` is optional: when omitted, the trusted lineage is not
    asserted and cannot by itself produce a mismatch.
    """
    observed = collect_observed_state(
        session,
        environment=environment,
        backup_lineage=backup_lineage,
        marker_specs=marker_specs,
        fingerprint_specs=fingerprint_specs,
    )
    target = Path(path) if path else ledger_path_for(str(observed.identity.get("database") or "unknown"))
    existing = load_ledger(target)
    if existing is None:
        verdict = Verdict(
            VERDICT_UNKNOWN,
            warnings=[f"no ledger at {target}: run `state observe` to establish a trusted baseline"],
        )
        return CheckResult(verdict, target, observed, None)
    trusted = ObservedState.from_dict(existing.trusted_state)
    verdict = compare_states(trusted, observed, explanations=existing.explanations)
    return CheckResult(verdict, target, observed, existing.generation)


def record_repair(  # noqa: PLR0913 - keyword-only fields mirror the ledger entry
    *,
    path: Path | str,
    name: str,
    value: object,
    evidence_path: Path | str,
    reason: str,
    approval: str,
) -> LedgerDocument:
    """Approve one repair fingerprint in the trusted state.

    The evidence file is hashed, not copied: the ledger records *what* was
    approved and the digest of the supporting artifact.
    """
    target = Path(path)
    existing = load_ledger(target)
    if existing is None:
        msg = f"no ledger at {target}: observe first so a repair has a state to attach to"
        raise LedgerError(msg)
    evidence = Path(evidence_path)
    digest = hashlib.sha256(evidence.read_bytes()).hexdigest()
    generation = existing.generation + 1
    trusted = dict(existing.trusted_state)
    fingerprints = dict(trusted.get("fingerprints") or {})
    fingerprints[name] = value
    trusted["fingerprints"] = fingerprints
    document = LedgerDocument(
        generation=generation,
        identity=existing.identity,
        trusted_state=trusted,
        observed_state=existing.observed_state,
        repair_history=[
            *existing.repair_history,
            {
                "name": name,
                "value": value,
                "approved_at": utc_now(),
                "approval": approval,
                "reason": reason,
                "evidence_path": str(evidence),
                "evidence_sha256": digest,
            },
        ],
        explanations=existing.explanations,
        history=[
            *existing.history,
            {"generation": generation, "event": "record_repair", "name": name, "at": utc_now()},
        ][-MAX_HISTORY_ENTRIES:],
    )
    save_ledger(target, document, expected_generation=existing.generation)
    return document


def record_explanation(
    *,
    path: Path | str,
    signature: str,
    reason: str,
    approval: str,
) -> LedgerDocument:
    """Record why one specific regression signature is expected.

    This is the only way a regression becomes ``EXPLAINED``; a matching
    numeric value is never enough on its own.
    """
    target = Path(path)
    existing = load_ledger(target)
    if existing is None:
        msg = f"no ledger at {target}: observe first"
        raise LedgerError(msg)
    generation = existing.generation + 1
    document = LedgerDocument(
        generation=generation,
        identity=existing.identity,
        trusted_state=existing.trusted_state,
        observed_state=existing.observed_state,
        repair_history=existing.repair_history,
        explanations=[
            *existing.explanations,
            {"signature": signature, "reason": reason, "approval": approval, "recorded_at": utc_now()},
        ],
        history=[
            *existing.history,
            {"generation": generation, "event": "explain", "signature": signature, "at": utc_now()},
        ][-MAX_HISTORY_ENTRIES:],
    )
    save_ledger(target, document, expected_generation=existing.generation)
    return document
