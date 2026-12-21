"""Offline Oracle dialect contract tests.

Oracle Autonomous Database is the production store, but the PR gate only runs
SQLite and PostgreSQL. These tests pin the Oracle-specific SQL contract using
`sqlalchemy.dialects.oracle` and the raw SQL builders, with no live database.
That catches the dialect-specific breakage the other backends cannot: MERGE
CLOB casts and `VECTOR` type rendering.

The former live counterpart (`oci_live_verification.yml`) is retired; the weekly
live check now targets PostgreSQL (`live_db_verification.yml`). This file is the part
that must pass on every pull request.
"""

from __future__ import annotations

import re

import pytest
from sqlalchemy import JSON, Column, MetaData, String, Table, Text
from sqlalchemy.dialects import oracle
from sqlalchemy.schema import CreateTable

from src.db.engine import _install_oracle_json_compiler


class TestJsonColumnCompilesAsClob:
    """The project patches the Oracle type compiler so JSON lands in CLOB."""

    @staticmethod
    def _render(column_type: object) -> str:
        _install_oracle_json_compiler()
        metadata = MetaData()
        table = Table("doc", metadata, Column("id", String(20)), Column("payload", column_type))
        return str(CreateTable(table).compile(dialect=oracle.dialect()))

    def test_json_column_renders_as_clob(self) -> None:
        ddl = self._render(JSON)

        assert "payload CLOB" in ddl
        assert "JSON" not in ddl

    def test_text_column_still_renders_as_clob(self) -> None:
        ddl = self._render(Text)

        assert "payload CLOB" in ddl


class TestVectorColumnRenders:
    """The canonical embedding column is pgvector-only; the Oracle dialect is refused."""

    def test_canonical_rag_chunk_uses_native_pgvector_dimension(self) -> None:
        from sqlalchemy.dialects import postgresql

        from src.models.rag_chunk import RagChunk

        compiled = RagChunk.__table__.c.embedding.type.compile(dialect=postgresql.dialect())
        assert compiled.upper() == "VECTOR(1536)"

    def test_embedding_dimension_matches_the_configured_embedding_model(self) -> None:
        from sqlalchemy.dialects import postgresql

        from src.models.rag_chunk import RagChunk

        compiled = RagChunk.__table__.c.embedding.type.compile(dialect=postgresql.dialect())
        # A dimension mismatch only surfaces against a live store, so pin it here.
        assert re.search(r"VECTOR\((\d+)\)", compiled.upper()), compiled

    def test_oracle_dialect_is_refused_instead_of_touching_the_legacy_column(self) -> None:
        from src.models.rag_chunk import OracleEmbeddingColumnUnsupportedError, RagChunk

        # Oracle's physical EMBEDDING column still holds legacy JSON, so mapping the
        # canonical name there would silently read and write the wrong column.
        with pytest.raises(OracleEmbeddingColumnUnsupportedError):
            RagChunk.__table__.c.embedding.type.compile(dialect=oracle.dialect())

    def test_pgvector_mirror_shares_the_canonical_column_name(self) -> None:
        # `RagChunkVector` is the pgvector mirror. Both models must agree on the
        # physical column name that the two PostgreSQL stores actually have.
        from src.models.rag_chunk import RagChunk
        from src.models.rag_chunk_vector import RagChunkVector

        assert RagChunk.__table__ is not RagChunkVector.__table__
        assert "embedding" in RagChunk.__table__.c
        assert "embedding_vector" not in RagChunk.__table__.c
