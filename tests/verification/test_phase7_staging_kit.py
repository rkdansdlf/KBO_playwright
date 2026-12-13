"""Contract and unit tests for the Phase 7 isolated staging automation kit."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.verification import phase7_staging_verify as p7

ROOT = Path(__file__).resolve().parents[2]
STAGING_COMPOSE = ROOT / "docker-compose.staging.yml"
STAGING_ENV_EXAMPLE = ROOT / "docker" / "staging.env.example"
IMAGE_LOCK_DOC = ROOT / "Docs" / "references" / "COMPOSE_IMAGE_LOCK.md"

DIGEST_PATTERN = re.compile(r"@sha256:[0-9a-f]{64}$")


def _load_staging() -> dict:
    return yaml.safe_load(STAGING_COMPOSE.read_text(encoding="utf-8"))


def _env_items(service: dict) -> list[str]:
    env = service.get("environment", {})
    if isinstance(env, dict):
        return [f"{key}={value}" for key, value in env.items()]
    return [str(item) for item in env]


def _make_valid_config(
    tmp_path: Path, *, dry_run: bool = False, unresolved_date: str | None = None
) -> p7.StagingConfig:
    secret = "SuperSecretStagingPw_9988"
    return p7.StagingConfig(
        environment="staging",
        target_date="20260415",
        target_year=2026,
        backup_dir=tmp_path / "backup",
        main_sqlalchemy_dsn=(
            f"postgresql+psycopg://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging"
            "?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5"
        ),
        rag_sqlalchemy_dsn=(
            f"postgresql+psycopg://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_staging"
            "?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5"
        ),
        main_cli_dsn=f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging",
        rag_cli_dsn=f"postgresql://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_staging",
        restore_admin_dsn=f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/postgres",
        restore_main_dsn=f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging_restore_verify",
        restore_rag_dsn=f"postgresql://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_restore_verify",
        backend_url="http://127.0.0.1:18080",
        ai_url="http://127.0.0.1:18001",
        frontend_url="http://127.0.0.1:13000",
        unresolved_date=unresolved_date,
        dry_run=dry_run,
    )


class TestStagingComposeContract:
    def test_every_external_image_has_digest_and_matches_lock_doc(self) -> None:
        doc = _load_staging()
        lock = IMAGE_LOCK_DOC.read_text(encoding="utf-8")
        for name, svc in doc.get("services", {}).items():
            image = svc.get("image")
            if not image:
                assert "build" in svc, f"{name} must specify build or pinned image"
                continue
            match = DIGEST_PATTERN.search(image)
            assert match is not None, f"{name}: image missing sha256 digest ({image})"
            digest = match.group(0).lstrip("@")
            assert digest in lock, f"{name}: digest {digest} missing from {IMAGE_LOCK_DOC.name}"

    def test_published_ports_are_loopback_bound_and_browserless_is_internal(self) -> None:
        doc = _load_staging()
        services = doc["services"]
        assert "ports" not in services["browserless"], "browserless must stay internal to bega-staging-net"
        for name, svc in services.items():
            for port in svc.get("ports", []):
                spec = str(port)
                assert spec.startswith("${BEGA_STAGING_BIND_ADDR:-127.0.0.1}:"), f"{name}: {spec}"
                assert not spec.startswith("0.0.0.0"), f"{name}: {spec}"

    def test_no_production_environment_or_prod_db_defaults(self) -> None:
        raw = STAGING_COMPOSE.read_text(encoding="utf-8")
        non_comment = "\n".join(line for line in raw.splitlines() if not line.lstrip().startswith("#"))
        assert "bega_prod" not in non_comment
        assert "kbo_rag}" not in non_comment
        doc = _load_staging()
        for name, svc in doc["services"].items():
            env_text = "\n".join(_env_items(svc))
            assert "ENVIRONMENT=production" not in env_text, name
            assert "APP_ENV=production" not in env_text, name

    def test_no_ms_playwright_volume_mount(self) -> None:
        doc = _load_staging()
        for name, svc in doc["services"].items():
            for vol in svc.get("volumes", []):
                assert "/ms-playwright" not in str(vol), name

    def test_required_secrets_fail_closed(self) -> None:
        raw = STAGING_COMPOSE.read_text(encoding="utf-8")
        for secret_var in ("STAGING_DB_PASSWORD:?", "STAGING_AI_INTERNAL_TOKEN:?", "STAGING_JWT_SECRET:?"):
            assert secret_var in raw

    def test_service_names_ports_and_runtime_contracts(self) -> None:
        doc = _load_staging()
        services = doc["services"]
        assert "backend" in services
        assert any(str(p).endswith(":8080") for p in services["backend"]["ports"])
        assert "ai-chatbot" in services
        assert any(str(p).endswith(":8001") for p in services["ai-chatbot"]["ports"])

        ai_env = services["ai-chatbot"]["environment"]
        assert ai_env["AI_INGEST_WORKER_ENABLED"] == "false"
        assert ai_env["RAG_BACKEND"] == "postgres"

        crawler_env = services["crawler-runner"]["environment"]
        assert "keepalives=1" in crawler_env["DATABASE_URL"]
        assert "keepalives=1" in crawler_env["PGVECTOR_URL"]

    def test_staging_dbs_use_pgvector_image(self) -> None:
        doc = _load_staging()
        services = doc["services"]
        for name in ("staging-main-db", "staging-rag-db"):
            assert services[name]["image"].startswith("pgvector/pgvector:pg16@sha256:"), name

    def test_staging_env_example_exists_without_real_credentials(self) -> None:
        assert STAGING_ENV_EXAMPLE.exists()
        content = STAGING_ENV_EXAMPLE.read_text(encoding="utf-8")
        assert "ENVIRONMENT=staging" in content
        assert "replace-with-strong-staging-db-password" in content
        assert "bega_prod" in content  # only in warning comment; verify not used in DSN
        dsn_lines = [line for line in content.splitlines() if "_DSN=" in line and not line.startswith("#")]
        assert dsn_lines
        for line in dsn_lines:
            assert "bega_prod" not in line
            assert not line.endswith("/kbo_rag")


class TestPhase7StagingVerify:
    @pytest.mark.parametrize(
        ("field_name", "bad_value", "expected_fragment"),
        [
            ("environment", "production", "production"),
            (
                "main_sqlalchemy_dsn",
                "postgresql+psycopg://u:p@127.0.0.1:5432/bega_prod?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5",
                "bega_prod",
            ),
            (
                "rag_sqlalchemy_dsn",
                "postgresql+psycopg://u:p@127.0.0.1:5433/kbo_rag?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5",
                "kbo_rag",
            ),
            (
                "main_sqlalchemy_dsn",
                "postgresql+psycopg://u:p@127.0.0.1:15432/bega_staging",
                "keepalives=1",
            ),
            (
                "main_cli_dsn",
                "postgresql+psycopg://u:p@127.0.0.1:15432/bega_staging",
                "driver suffix",
            ),
        ],
    )
    def test_guardrails_reject_unsafe_config(
        self,
        tmp_path: Path,
        field_name: str,
        bad_value: str,
        expected_fragment: str,
    ) -> None:
        base = _make_valid_config(tmp_path)
        bad_cfg = p7.StagingConfig(**{**base.__dict__, field_name: bad_value})
        errors = p7.validate_staging_config(bad_cfg)
        assert errors, f"expected guardrail error for {field_name}"
        assert any(expected_fragment in err for err in errors), errors

    def test_dry_run_executes_zero_subprocesses_and_redacts_secrets(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        def _fail_subprocess(*_args, **_kwargs):
            raise AssertionError("subprocess.run must not be called during --dry-run")

        monkeypatch.setattr(subprocess, "run", _fail_subprocess)

        secret = "SuperSecretStagingPw_9988"
        argv = [
            "--all",
            "--dry-run",
            "--json",
            "--backup-dir",
            str(tmp_path / "bkp"),
            "--main-sqlalchemy-dsn",
            f"postgresql+psycopg://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5",
            "--rag-sqlalchemy-dsn",
            f"postgresql+psycopg://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_staging?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5",
            "--main-cli-dsn",
            f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging",
            "--rag-cli-dsn",
            f"postgresql://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_staging",
            "--restore-admin-dsn",
            f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/postgres",
            "--restore-main-dsn",
            f"postgresql://bega_staging_user:{secret}@127.0.0.1:15432/bega_staging_restore_verify",
            "--restore-rag-dsn",
            f"postgresql://bega_staging_user:{secret}@127.0.0.1:15433/kbo_rag_restore_verify",
            "--backend-url",
            "http://127.0.0.1:18080",
            "--ai-url",
            "http://127.0.0.1:18001",
            "--frontend-url",
            "http://127.0.0.1:13000",
        ]
        exit_code = p7.main(argv)
        out = capsys.readouterr().out
        assert exit_code == p7.EXIT_OK
        assert secret not in out
        payload = json.loads(out)
        assert payload["verdict"] == "DRY_RUN"
        assert [s["stage"] for s in payload["stages"]] == list(p7.ALL_STAGES)
        assert all(s["status"] == "DRY_RUN" for s in payload["stages"])

    def test_missing_binaries_return_blocked_exit_3(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        monkeypatch.setattr(p7.shutil, "which", lambda _name: None)
        cfg = _make_valid_config(tmp_path)
        res = p7.run_preflight(cfg)
        assert res.status == "BLOCKED"

        exit_code = p7.main(
            [
                "--stages",
                "preflight",
                "--json",
                "--backup-dir",
                str(tmp_path / "bkp"),
                "--main-sqlalchemy-dsn",
                cfg.main_sqlalchemy_dsn,
                "--main-cli-dsn",
                cfg.main_cli_dsn,
                "--rag-cli-dsn",
                cfg.rag_cli_dsn,
            ]
        )
        out = capsys.readouterr().out
        assert exit_code == p7.EXIT_BLOCKED
        assert json.loads(out)["verdict"] == "BLOCKED"

    def test_diff_manifests_and_verdict_rules(self) -> None:
        before = "game_status:COMPLETED|10\ngame_total|10\n"
        assert p7.diff_manifests(before, before) == []
        diff = p7.diff_manifests(before, "game_status:COMPLETED|9\ngame_total|10\n")
        assert diff

        partial_pass = [p7.StageResult("preflight", "PASS", "ok")]
        assert p7.compute_release_verdict(partial_pass, dry_run=False) == "NO-GO"

        all_pass = [p7.StageResult(stage, "PASS", "ok") for stage in p7.ALL_STAGES]
        assert p7.compute_release_verdict(all_pass, dry_run=False) == "GO"

        with_blocked = [*all_pass[:-1], p7.StageResult("restore-drill", "BLOCKED", "missing")]
        assert p7.compute_release_verdict(with_blocked, dry_run=False) == "BLOCKED"

        with_fail = [p7.StageResult("preflight", "FAIL", "boom"), *all_pass[1:]]
        assert p7.compute_release_verdict(with_fail, dry_run=False) == "NO-GO"

    def test_service_contracts_validates_unresolved_missing_and_rejects_score_leak(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = _make_valid_config(tmp_path, unresolved_date="20260416")

        def _ok_fetch(url: str, *, timeout: float = 10.0) -> tuple[int, object]:
            if url.endswith("/actuator/health"):
                return 200, {"status": "UP"}
            if "date=2026-04-16" in url:
                return 200, [
                    {
                        "gameId": "20260416LGOB0",
                        "gameStatus": "UNRESOLVED_MISSING",
                        "gameStatusKr": "결과 확인 중",
                        "homeScore": None,
                        "awayScore": None,
                    }
                ]
            return 200, {"status": "ok"}

        monkeypatch.setattr(p7, "fetch_json", _ok_fetch)
        ok_res = p7.run_service_contracts(cfg)
        assert ok_res.status == "PASS", ok_res.summary

        def _leaked_score_fetch(url: str, *, timeout: float = 10.0) -> tuple[int, object]:
            if "date=2026-04-16" in url:
                return 200, [
                    {
                        "gameId": "20260416LGOB0",
                        "gameStatus": "UNRESOLVED_MISSING",
                        "gameStatusKr": "결과 확인 중",
                        "homeScore": 0,
                        "awayScore": 0,
                    }
                ]
            return _ok_fetch(url, timeout=timeout)

        monkeypatch.setattr(p7, "fetch_json", _leaked_score_fetch)
        fail_res = p7.run_service_contracts(cfg)
        assert fail_res.status == "FAIL"
        assert "homeScore" in fail_res.summary

    def test_restore_drill_always_cleans_up_temp_dbs_even_when_pg_restore_fails(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = _make_valid_config(tmp_path)
        cfg.backup_dir.mkdir(parents=True, exist_ok=True)
        main_dump = cfg.backup_dir / "bega_staging.dump"
        rag_dump = cfg.backup_dir / "kbo_rag_staging.dump"
        main_dump.write_bytes(b"dummy-main-dump")
        rag_dump.write_bytes(b"dummy-rag-dump")
        (cfg.backup_dir / "SHA256SUMS").write_text(
            f"{p7._sha256_file(main_dump)}  {main_dump.name}\n{p7._sha256_file(rag_dump)}  {rag_dump.name}\n",
            encoding="utf-8",
        )
        (cfg.backup_dir / "main_pre_manifest.txt").write_text("game_total|1\n", encoding="utf-8")
        (cfg.backup_dir / "rag_pre_manifest.txt").write_text("rag_chunks_total|1\n", encoding="utf-8")

        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")
        invoked: list[list[str]] = []

        def _fake_subprocess(cmd: list[str], **_kwargs) -> subprocess.CompletedProcess[str]:
            invoked.append(cmd)
            if cmd[0] == "pg_restore":
                return subprocess.CompletedProcess(cmd, 1, "", "simulated restore failure")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_subprocess)
        res = p7.run_restore_drill(cfg)
        assert res.status == "FAIL"
        assert "simulated restore failure" in res.details["main_stderr"]
        assert "simulated restore failure" in res.details["rag_stderr"]

        tail_sql = [" ".join(c) for c in invoked[-2:]]
        assert any(f"DROP DATABASE IF EXISTS {p7.RESTORE_MAIN_DB_NAME};" in item for item in tail_sql)
        assert any(f"DROP DATABASE IF EXISTS {p7.RESTORE_RAG_DB_NAME};" in item for item in tail_sql)

    def test_restore_drill_targets_split_rag_server_for_create_and_drop(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = _make_valid_config(tmp_path)
        cfg.backup_dir.mkdir(parents=True, exist_ok=True)
        main_dump = cfg.backup_dir / "bega_staging.dump"
        rag_dump = cfg.backup_dir / "kbo_rag_staging.dump"
        main_dump.write_bytes(b"dummy-main-dump")
        rag_dump.write_bytes(b"dummy-rag-dump")
        (cfg.backup_dir / "SHA256SUMS").write_text(
            f"{p7._sha256_file(main_dump)}  {main_dump.name}\n{p7._sha256_file(rag_dump)}  {rag_dump.name}\n",
            encoding="utf-8",
        )
        (cfg.backup_dir / "main_pre_manifest.txt").write_text("game_total|1\n", encoding="utf-8")
        (cfg.backup_dir / "rag_pre_manifest.txt").write_text("rag_chunks_total|1\n", encoding="utf-8")

        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")
        invoked: list[list[str]] = []

        def _ok_subprocess(cmd: list[str], **_kwargs) -> subprocess.CompletedProcess[str]:
            invoked.append(cmd)
            if cmd[0] == "psql" and "UNION ALL" in cmd[-1]:
                if "game_total" in cmd[-1]:
                    return subprocess.CompletedProcess(cmd, 0, "game_total|1\n", "")
                return subprocess.CompletedProcess(cmd, 0, "rag_chunks_total|1\n", "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _ok_subprocess)
        res = p7.run_restore_drill(cfg)
        assert res.status == "PASS", res.summary

        main_creates = [c for c in invoked if c[0] == "psql" and f"CREATE DATABASE {p7.RESTORE_MAIN_DB_NAME};" in c[-1]]
        rag_creates = [c for c in invoked if c[0] == "psql" and f"CREATE DATABASE {p7.RESTORE_RAG_DB_NAME};" in c[-1]]
        rag_drops = [
            c for c in invoked if c[0] == "psql" and f"DROP DATABASE IF EXISTS {p7.RESTORE_RAG_DB_NAME};" in c[-1]
        ]
        assert main_creates and "127.0.0.1:15432/postgres" in main_creates[0][1]
        assert rag_creates and "127.0.0.1:15433/postgres" in rag_creates[0][1]
        assert len(rag_drops) >= 2 and all("127.0.0.1:15433/postgres" in c[1] for c in rag_drops)

    def test_run_migrations_passes_database_url_env_override(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = _make_valid_config(tmp_path)
        calls: list[tuple[list[str], str | None]] = []

        def _ok_run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            calls.append((cmd, kwargs.get("env", {}).get("DATABASE_URL")))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _ok_run)
        res = p7.run_migrations(cfg)
        assert res.status == "PASS", res.summary
        assert len(calls) == 3
        for cmd, db_url in calls:
            assert "src.cli.apply_postgres_migrations" in cmd
            assert db_url == cfg.main_sqlalchemy_dsn
