from __future__ import annotations

from unittest.mock import patch

import pytest
import contextlib
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.db.engine import Engine
from src.repositories.ranking_repository import RankingRepository


@pytest.fixture
def engine():
    return create_engine("sqlite:///:memory:")


@pytest.fixture
def session(engine):
    from src.models.base import Base

    Base.metadata.create_all(bind=engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    return Session()


class TestRankingRepository:
    def test_save_rankings(self, session):
        repo = RankingRepository(session)
        rankings = [
            {
                "season": 2025,
                "metric": "avg",
                "entity_id": "1",
                "entity_label": "홍길동",
                "entity_type": "PLAYER",
                "value": 0.350,
                "rank": 1,
                "source": "CRAWLER",
            },
        ]
        count = repo.save_rankings(rankings)
        assert count == 1

    def test_save_rankings_empty(self, session):
        repo = RankingRepository(session)
        assert repo.save_rankings([]) == 0

    def test_save_rankings_upsert(self, session):
        repo = RankingRepository(session)
        r = {
            "season": 2025,
            "metric": "avg",
            "entity_id": "1",
            "entity_label": "홍길동",
            "entity_type": "PLAYER",
            "value": 0.300,
            "rank": 5,
            "source": "CRAWLER",
        }
        repo.save_rankings([r])
        r["value"] = 0.400
        r["rank"] = 1
        repo.save_rankings([r])
        from src.models.rankings import StatRanking

        record = session.query(StatRanking).filter_by(season=2025, metric="avg", entity_id="1").first()
        assert record.value == 0.400
        assert record.rank == 1


def _ranking_row(index: int) -> dict:
    """Build one ranking payload with the full column set ``save_rankings`` writes."""
    return {
        "season": 2025,
        "metric": "avg",
        "entity_id": str(index),
        "entity_label": f"player-{index}",
        "entity_type": "PLAYER",
        "team_id": "LG",
        "value": 0.300,
        "rank": index + 1,
        "is_tie": False,
        "source": "CRAWLER",
        "extra": {"index": index},
    }


def _executed_inserts(session) -> list:
    """Return only the INSERT statements a mocked session was asked to execute."""
    from sqlalchemy.sql.dml import Insert

    return [call.args[0] for call in session.execute.call_args_list if isinstance(call.args[0], Insert)]


def _bound_parameter_counts(statements: list) -> list[int]:
    """Count the bind parameters each statement would send to PostgreSQL."""
    from sqlalchemy.dialects import postgresql

    return [len(stmt.compile(dialect=postgresql.dialect()).params) for stmt in statements]


class TestSaveRankingsBindParameterCeiling:
    """A season's rankings must not be sent as one statement.

    ``rebuild_rankings`` died with "number of parameters must be between 0 and
    65535" because every ranking row of a season was bound into a single
    multi-row VALUES upsert. The ceiling is on parameters, not rows, so the
    batching has to follow the row width.
    """

    @patch("src.repositories.team_stats_repository.get_database_type", return_value="postgresql")
    def test_a_group_past_the_ceiling_is_split_across_statements(self, _db_type):
        from unittest.mock import MagicMock

        from src.repositories.team_stats_repository import MAX_BIND_PARAMETERS

        session = MagicMock()
        session.get_bind.return_value.dialect.name = "postgresql"

        columns_per_row = len(_ranking_row(0))
        rows = (MAX_BIND_PARAMETERS // columns_per_row) + 43

        saved = RankingRepository(session).save_rankings([_ranking_row(i) for i in range(rows)])

        statements = _executed_inserts(session)
        counts = _bound_parameter_counts(statements)
        assert saved == rows
        assert len(statements) > 1, "one statement was still sent for the whole season"
        assert max(counts) <= MAX_BIND_PARAMETERS, f"a statement bound {max(counts)} parameters"

    @patch("src.repositories.team_stats_repository.get_database_type", return_value="postgresql")
    def test_splitting_loses_no_rows(self, _db_type):
        from unittest.mock import MagicMock

        from src.repositories.team_stats_repository import MAX_BIND_PARAMETERS

        session = MagicMock()
        session.get_bind.return_value.dialect.name = "postgresql"

        columns_per_row = len(_ranking_row(0))
        rows = (MAX_BIND_PARAMETERS // columns_per_row) * 2 + 7

        RankingRepository(session).save_rankings([_ranking_row(i) for i in range(rows)])

        total_bound = sum(_bound_parameter_counts(_executed_inserts(session)))
        assert total_bound == rows * columns_per_row

    @patch("src.repositories.team_stats_repository.get_database_type", return_value="postgresql")
    def test_a_group_under_the_ceiling_still_takes_one_statement(self, _db_type):
        from unittest.mock import MagicMock

        session = MagicMock()
        session.get_bind.return_value.dialect.name = "postgresql"

        RankingRepository(session).save_rankings([_ranking_row(i) for i in range(500)])

        assert len(_executed_inserts(session)) == 1, "batching degraded a small group into many statements"

    def test_the_ceiling_matches_the_postgresql_protocol_limit(self):
        from src.repositories.team_stats_repository import MAX_BIND_PARAMETERS

        assert MAX_BIND_PARAMETERS == 65535
