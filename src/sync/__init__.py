"""Shared table metadata for the SQLite synchronization paths.

The Oracle ADB writer and its orchestration engine were removed: the
operational store is PostgreSQL and the remaining Oracle surface is the
migration chain and the read-only connection probe
(``migrations/oracle/``, ``src/cli/sync/apply_oracle_migrations.py``).
``table_dag`` stays because the PostgreSQL sync uses the same table registry.
"""

from __future__ import annotations

from src.sync.table_dag import TABLE_META_BY_NAME, TABLE_REGISTRY, SyncStrategy, TableMeta, get_tables_by_level

__all__ = [
    "TABLE_META_BY_NAME",
    "TABLE_REGISTRY",
    "SyncStrategy",
    "TableMeta",
    "get_tables_by_level",
]
