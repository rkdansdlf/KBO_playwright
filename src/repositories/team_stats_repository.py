"""Repositories for team-level season statistics."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.db.engine import Engine, SessionLocal, get_database_type  # noqa: F401
from src.models.team_stats import TeamSeasonBatting, TeamSeasonPitching
from src.repositories.dialect_upsert import upsert_model_by_unique_keys

if TYPE_CHECKING:
    from collections.abc import Iterator

    from sqlalchemy.orm import Session


#: Ceiling on the bind parameters a single statement may carry.
#:
#: PostgreSQL's frontend/backend protocol carries the parameter count as an
#: int16, so a statement binding more than 65535 values is rejected with
#: "number of parameters must be between 0 and 65535". A multi-row VALUES upsert
#: binds every column of every row, and a season's rankings are thousands of
#: rows wide enough to cross that line -- which is how ``rebuild_rankings`` died
#: mid-pipeline. The limit is a property of the statement, not of the row count,
#: so batching has to be derived from the row width.
MAX_BIND_PARAMETERS = 65_535


class BaseStatsUpsertRepository:
    """Shared UPSERT helpers for stat tables."""

    def __init__(
        self,
        session: Session,
        model: type[TeamSeasonBatting | TeamSeasonPitching],
        unique_keys: list[str],
    ) -> None:
        """Initialize a new instance.

        Args:
            session: Session.
            model: Model.
            unique_keys: Unique Keys.

        """
        self.model = model
        self.session = session

        self.unique_keys = unique_keys
        self.dialect = session.get_bind().dialect.name

    def upsert_many(self, records: list[dict[str, Any]]) -> int:
        """Insert or update many.

        Args:
            records: Records.
            records: Records.
            records: Records.

        Returns:
            Integer result.

        """
        if not records:
            return 0

        # Filter fields that exist in the model to avoid CompileError
        cleaned = [self._filter_model_fields(self._filter_none(record)) for record in records]
        # PostgreSQL rejects multi-VALUES upserts whose rows repeat a conflict
        # target within one statement (SQLite applies them sequentially instead).
        # Deduplicate by unique keys, keeping the last occurrence.
        deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
        for payload in cleaned:
            deduped[tuple(payload.get(key) for key in self.unique_keys)] = payload
        cleaned = list(deduped.values())
        db_type = get_database_type()

        try:
            if db_type == "sqlite":
                self.session.execute(text("PRAGMA foreign_keys = OFF"))

            if self.dialect == "oracle":
                for payload in cleaned:
                    upsert_model_by_unique_keys(self.session, self.model, payload, self.unique_keys)
            else:
                self._execute_grouped_upserts(cleaned)

            return len(cleaned)
        finally:
            if db_type == "sqlite":
                self.session.execute(text("PRAGMA foreign_keys = ON"))

    def _execute_grouped_upserts(self, payloads: list[dict[str, Any]]) -> None:
        """Send records as batched multi-row upserts, one run per column key-set.

        Records are grouped by the columns they actually carry so a shape can
        share a statement instead of costing one statement per record.
        """
        groups: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
        for payload in payloads:
            groups[tuple(sorted(payload.keys()))].append(payload)

        for group in groups.values():
            if len(group) == 1:
                # A single record needs no VALUES list; the plain upsert carries
                # the same shape in one row.
                self.session.execute(self._build_insert_stmt(group[0]))
                continue
            for batch in self._batched(group):
                self.session.execute(self._build_bulk_insert_stmt(batch))

    def _batched(self, payloads: list[dict[str, Any]]) -> Iterator[list[dict[str, Any]]]:
        """Split same-shaped payloads into statements that fit the parameter ceiling.

        Args:
            payloads: Payloads sharing one column key-set.

        Yields:
            Consecutive slices whose row count times column count stays within
            :data:`MAX_BIND_PARAMETERS`.

        """
        per_row = max(1, len(payloads[0]))
        batch_size = max(1, MAX_BIND_PARAMETERS // per_row)
        if len(payloads) <= batch_size:
            yield payloads
            return
        for start in range(0, len(payloads), batch_size):
            yield payloads[start : start + batch_size]

    def _filter_model_fields(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Filter out keys that are not present in the model's columns.

        Args:
            payload: Payload.
            payload: Payload.

        """
        model_columns = self.model.__table__.columns.keys()

        return {k: v for k, v in payload.items() if k in model_columns}

    def _build_insert_stmt(self, payload: dict[str, Any]) -> text | str:  # noqa: PLR0911
        if self.dialect == "sqlite":
            stmt = sqlite_insert(self.model).values(**payload)
            update_dict = {k: v for k, v in payload.items() if k not in self.unique_keys}
            if not update_dict:
                return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
            return stmt.on_conflict_do_update(
                index_elements=self.unique_keys,
                set_=update_dict,
            )

        if self.dialect == "postgresql":
            stmt = pg_insert(self.model).values(**payload)
            update_dict = {k: stmt.excluded[k] for k in payload if k not in self.unique_keys}
            if not update_dict:
                return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
            return stmt.on_conflict_do_update(
                index_elements=self.unique_keys,
                set_=update_dict,
            )

        if self.dialect == "mysql":
            stmt = mysql_insert(self.model).values(**payload)
            update_dict = {k: stmt.inserted[k] for k in payload if k not in self.unique_keys}
            if not update_dict:
                update_dict = {key: stmt.inserted[key] for key in self.unique_keys}
            return stmt.on_duplicate_key_update(**update_dict)

        # Fallback: rely on merge semantics (slower but portable)
        stmt = sqlite_insert(self.model).values(**payload)
        update_dict = {k: v for k, v in payload.items() if k not in self.unique_keys}
        if not update_dict:
            return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
        return stmt.on_conflict_do_update(
            index_elements=self.unique_keys,
            set_=update_dict,
        )

    def _build_bulk_insert_stmt(self, payloads: list[dict[str, Any]]) -> text | str:  # noqa: PLR0911
        """Build a multi-row upsert statement for a list of records sharing the same key-set."""
        if self.dialect == "sqlite":
            stmt = sqlite_insert(self.model).values(payloads)
            first = payloads[0]
            update_dict = {k: stmt.excluded[k] for k in first if k not in self.unique_keys}
            if not update_dict:
                return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
            return stmt.on_conflict_do_update(
                index_elements=self.unique_keys,
                set_=update_dict,
            )

        if self.dialect == "postgresql":
            stmt = pg_insert(self.model).values(payloads)
            update_dict = {k: stmt.excluded[k] for k in payloads[0] if k not in self.unique_keys}
            if not update_dict:
                return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
            return stmt.on_conflict_do_update(
                index_elements=self.unique_keys,
                set_=update_dict,
            )

        if self.dialect == "mysql":
            stmt = mysql_insert(self.model).values(payloads)
            update_dict = {k: stmt.inserted[k] for k in payloads[0] if k not in self.unique_keys}
            if not update_dict:
                update_dict = {key: stmt.inserted[key] for key in self.unique_keys}
            return stmt.on_duplicate_key_update(**update_dict)

        # Fallback
        stmt = sqlite_insert(self.model).values(payloads)
        first = payloads[0]
        update_dict = {k: stmt.excluded[k] for k in first if k not in self.unique_keys}
        if not update_dict:
            return stmt.on_conflict_do_nothing(index_elements=self.unique_keys)
        return stmt.on_conflict_do_update(
            index_elements=self.unique_keys,
            set_=update_dict,
        )

    @staticmethod
    def _filter_none(payload: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in payload.items() if v is not None}


class TeamSeasonBattingRepository(BaseStatsUpsertRepository):
    """upsert logic for team-level batting aggregates."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.

        """
        super().__init__(session, TeamSeasonBatting, ["team_id", "season", "league"])


class TeamSeasonPitchingRepository(BaseStatsUpsertRepository):
    """upsert logic for team-level pitching aggregates."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.

        """
        super().__init__(session, TeamSeasonPitching, ["team_id", "season", "league"])
