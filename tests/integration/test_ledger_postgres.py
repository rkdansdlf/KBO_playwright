"""PostgreSQL integration for the state ledger and the repair ledger.

Runs only against an explicitly isolated database (``KBO_E2E_DATABASE_URL``),
never against ``DATABASE_URL``. The SQLite contract tests already cover the
logic; this file proves the same contracts against a real PostgreSQL server:
real identity (``pg_control_system``), real transactions, real second
connections for independent verification.

When the URL is absent the tests skip. A skip is *not* a pass: the phase report
states whether this integration was actually executed.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from src.services import state_ledger
from src.services.repair_ledger import RepairChange, RepairLedger, RepairManifest

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from sqlalchemy.engine import Engine

pytestmark = pytest.mark.integration

PROBE_TABLE = "ledger_it_probe"
REPAIR_TABLE = "ledger_it_repair"
GUARD = "KBO_ALLOW_LEDGER_IT"


def _pg_url() -> str | None:
    url = os.getenv("KBO_E2E_DATABASE_URL") or ""
    return url if url.startswith("postgresql") else None


@pytest.fixture
def engine() -> Iterator[Engine]:
    url = _pg_url()
    if not url:
        pytest.skip("KBO_E2E_DATABASE_URL (isolated PostgreSQL) not configured")
    eng = create_engine(url, pool_pre_ping=True)
    yield eng
    with eng.begin() as conn:
        conn.execute(text(f"drop table if exists {PROBE_TABLE}"))
        conn.execute(text(f"drop table if exists {REPAIR_TABLE}"))
    eng.dispose()


class TestStateLedgerOnPostgres:
    def test_rollback_is_detected_through_a_real_cluster(self, engine: Engine, tmp_path: Path) -> None:
        with engine.begin() as conn:
            conn.execute(text(f"create table {PROBE_TABLE} (id integer primary key, value integer)"))
            conn.execute(text(f"insert into {PROBE_TABLE} values (1, 838)"))
        specs = (state_ledger.MarkerSpec("probe.max_id", PROBE_TABLE, "id", state_ledger.KIND_APPEND_ONLY),)
        fingerprints = (
            state_ledger.FingerprintSpec("probe_value", "repair value", f"select max(value) from {PROBE_TABLE}"),
        )
        path = tmp_path / "ledger.json"
        with Session(engine) as session:
            first = state_ledger.observe(
                session, path=path, environment="rehearsal", marker_specs=specs, fingerprint_specs=fingerprints
            )
            assert first.verdict.verdict == state_ledger.VERDICT_MATCH
            assert first.observed.identity["system_identifier"]
            with engine.begin() as conn:
                conn.execute(text(f"insert into {PROBE_TABLE} values (2, 838)"))
            grown = state_ledger.check(session, path=path, marker_specs=specs, fingerprint_specs=fingerprints)
            assert grown.verdict.verdict == state_ledger.VERDICT_MATCH
            with engine.begin() as conn:
                conn.execute(text(f"update {PROBE_TABLE} set value = 0"))
                conn.execute(text(f"insert into {PROBE_TABLE} values (3, 0)"))
            regressed = state_ledger.check(session, path=path, marker_specs=specs, fingerprint_specs=fingerprints)
            assert regressed.verdict.verdict == state_ledger.VERDICT_ROLLBACK
            assert "fingerprint:probe_value" in {delta.key for delta in regressed.verdict.unexplained}


class TestRepairLedgerOnPostgres:
    def test_apply_then_restore_is_refused(self, engine: Engine, tmp_path: Path) -> None:
        with engine.begin() as conn:
            conn.execute(text(f"create table {REPAIR_TABLE} (id integer primary key, wins integer)"))
            conn.execute(text(f"insert into {REPAIR_TABLE} values (1, 5)"))
        manifest = RepairManifest(
            repair_id="it:repair",
            target=REPAIR_TABLE,
            scope="id=1",
            changes=(RepairChange("1:wins", 5, 10),),
        )
        ledger = RepairLedger(tmp_path / "repairs", lock_timeout=5)

        def probe() -> dict[str, object]:
            with engine.connect() as conn:
                return {"1:wins": conn.execute(text(f"select wins from {REPAIR_TABLE} where id = 1")).scalar()}

        def backup() -> Path:
            path = tmp_path / "backup.csv"
            path.write_text("id,wins\n1,5\n", encoding="utf-8")
            return path

        def apply() -> int:
            with engine.begin() as conn:
                conn.execute(text(f"update {REPAIR_TABLE} set wins = 10 where id = 1"))
            return 1

        def verify() -> bool:
            with engine.connect() as conn:
                return conn.execute(text(f"select wins from {REPAIR_TABLE} where id = 1")).scalar() == 10

        def run() -> object:
            return ledger.execute(
                manifest,
                probe=probe,
                backup=backup,
                apply=apply,
                verify=verify,
                apply_requested=True,
                guard_env=GUARD,
                environ={GUARD: "1"},
            )

        first = run()
        assert first.status == "APPLIED_VERIFIED"  # type: ignore[attr-defined]
        second = run()
        assert second.status == "ALREADY_APPLIED"  # type: ignore[attr-defined]
        with engine.begin() as conn:
            conn.execute(text(f"update {REPAIR_TABLE} set wins = 5 where id = 1"))
        restored = run()
        assert restored.status == "REFUSED_UNKNOWN"  # type: ignore[attr-defined]
