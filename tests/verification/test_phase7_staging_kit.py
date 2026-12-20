"""Contract and unit tests for the Phase 7 isolated staging automation kit."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import urllib.error
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts.verification import phase7_staging_verify as p7

ROOT = Path(__file__).resolve().parents[2]
STAGING_COMPOSE = ROOT / "docker-compose.staging.yml"
STAGING_ENV_EXAMPLE = ROOT / "docker" / "staging.env.example"
IMAGE_LOCK_DOC = ROOT / "Docs" / "references" / "COMPOSE_IMAGE_LOCK.md"
REHEARSAL_WORKFLOW = ROOT / ".github" / "workflows" / "phase7_staging_rehearsal.yml"

DIGEST_PATTERN = re.compile(r"@sha256:[0-9a-f]{64}$")


def _load_staging() -> dict:
    return yaml.safe_load(STAGING_COMPOSE.read_text(encoding="utf-8"))


def _env_items(service: dict) -> list[str]:
    env = service.get("environment", {})
    if isinstance(env, dict):
        return [f"{key}={value}" for key, value in env.items()]
    return [str(item) for item in env]


def _make_valid_config(
    tmp_path: Path,
    *,
    dry_run: bool = False,
    unresolved_date: str | None = None,
    secret: str | None = None,
    bega_ai_dir: Path | None = None,
) -> p7.StagingConfig:
    resolved_secret = "SuperSecretStagingPw_9988" if secret is None else secret
    auth = f"bega_staging_user:{resolved_secret}@" if resolved_secret else "bega_staging_user@"
    return p7.StagingConfig(
        environment="staging",
        target_date="20260415",
        target_year=2026,
        backup_dir=tmp_path / "backup",
        main_sqlalchemy_dsn=(
            f"postgresql+psycopg://{auth}127.0.0.1:15432/bega_staging"
            "?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5"
        ),
        rag_sqlalchemy_dsn=(
            f"postgresql+psycopg://{auth}127.0.0.1:15433/kbo_rag_staging"
            "?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5"
        ),
        main_cli_dsn=f"postgresql://{auth}127.0.0.1:15432/bega_staging",
        rag_cli_dsn=f"postgresql://{auth}127.0.0.1:15433/kbo_rag_staging",
        restore_admin_dsn=f"postgresql://{auth}127.0.0.1:15432/postgres",
        restore_main_dsn=f"postgresql://{auth}127.0.0.1:15432/bega_staging_restore_verify",
        restore_rag_dsn=f"postgresql://{auth}127.0.0.1:15433/kbo_rag_restore_verify",
        backend_url="http://127.0.0.1:18080",
        ai_url="http://127.0.0.1:18001",
        frontend_url="http://127.0.0.1:13000",
        bega_ai_dir=bega_ai_dir,
        unresolved_date=unresolved_date,
        dry_run=dry_run,
    )


class _FakeHTTPResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> _FakeHTTPResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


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

        seen_urls: list[str] = []

        def _ok_fetch(url: str, *, timeout: float = 10.0, expect_json: bool = True) -> tuple[int, object]:
            seen_urls.append(url)
            if url.endswith("/actuator/health/readiness"):
                return 200, {"status": "UP"}
            if "/api/kbo/schedule?date=2026-04-16" in url:
                return 200, [
                    {
                        "gameId": "20260416LGOB0",
                        "gameStatus": "UNRESOLVED_MISSING",
                        "gameStatusKr": "결과 확인 중",
                        "homeScore": None,
                        "awayScore": None,
                    }
                ]
            return (200, {"status": "ok"}) if expect_json else (200, "healthy")

        monkeypatch.setattr(p7, "fetch_json", _ok_fetch)
        ok_res = p7.run_service_contracts(cfg)
        assert ok_res.status == "PASS", ok_res.summary
        assert any(u.endswith("/actuator/health/readiness") for u in seen_urls)
        assert any(u.endswith("/api/kbo/schedule?date=2026-04-15") for u in seen_urls)
        assert any(u.endswith("/api/kbo/rankings/2026") for u in seen_urls)
        assert any(u.endswith("/api/kbo/schedule?date=2026-04-16") for u in seen_urls)
        assert not any("/api/home/games" in u or "seasonYear=" in u for u in seen_urls)

        def _leaked_score_fetch(url: str, *, timeout: float = 10.0, expect_json: bool = True) -> tuple[int, object]:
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
            return _ok_fetch(url, timeout=timeout, expect_json=expect_json)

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

    def test_fetch_json_plain_text_and_http_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen_accepts: list[str | None] = []

        def _fake_urlopen(req, timeout: float = 10.0):
            seen_accepts.append(req.get_header("Accept"))
            if req.full_url.endswith("/fail"):
                raise urllib.error.HTTPError(
                    req.full_url,
                    500,
                    "Internal Server Error",
                    hdrs=None,  # type: ignore[arg-type]
                    fp=io.BytesIO(b"upstream down"),
                )
            return _FakeHTTPResponse(200, b"healthy")

        monkeypatch.setattr(p7.urllib.request, "urlopen", _fake_urlopen)

        status, body = p7.fetch_json("http://127.0.0.1:13000/health", expect_json=False)
        assert status == 200
        assert body == "healthy"
        assert seen_accepts[-1] != "application/json"

        err_status, err_body = p7.fetch_json("http://127.0.0.1:13000/fail", expect_json=False)
        assert err_status == 500
        assert err_body == "upstream down"

    def test_run_service_contracts_frontend_plain_text_and_500(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg = _make_valid_config(tmp_path)
        frontend_status = {"code": 200}

        def _fake_urlopen(req, timeout: float = 10.0):
            url = req.full_url
            if url == "http://127.0.0.1:13000/health":
                assert req.get_header("Accept") != "application/json"
                if frontend_status["code"] != 200:
                    raise urllib.error.HTTPError(
                        url,
                        frontend_status["code"],
                        "Error",
                        hdrs=None,  # type: ignore[arg-type]
                        fp=io.BytesIO(b"nginx 500"),
                    )
                return _FakeHTTPResponse(200, b"healthy")
            assert req.get_header("Accept") == "application/json"
            if url.endswith("/actuator/health/readiness"):
                return _FakeHTTPResponse(200, json.dumps({"status": "UP"}).encode("utf-8"))
            return _FakeHTTPResponse(200, json.dumps({"status": "ok"}).encode("utf-8"))

        monkeypatch.setattr(p7.urllib.request, "urlopen", _fake_urlopen)

        pass_res = p7.run_service_contracts(cfg)
        assert pass_res.status == "PASS", pass_res.summary

        frontend_status["code"] = 500
        fail_res = p7.run_service_contracts(cfg)
        assert fail_res.status == "FAIL"
        assert "frontend_health" in fail_res.summary
        assert "500" in fail_res.summary

    def test_run_preflight_pgvector_tuples_only_check(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        cfg = _make_valid_config(tmp_path)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")
        rag_stdout = {"value": "kbo_rag_staging|0.8.0\n"}
        recorded_cmds: list[list[str]] = []

        def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            recorded_cmds.append(cmd)
            if cmd[0] == "psql" and any("pg_extension" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, rag_stdout["value"], "")
            return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)

        pass_res = p7.run_preflight(cfg)
        assert pass_res.status == "PASS", pass_res.summary
        pgvector_cmds = [c for c in recorded_cmds if c[0] == "psql" and any("pg_extension" in arg for arg in c)]
        assert len(pgvector_cmds) == 1
        assert "-At" in pgvector_cmds[0]

        rag_stdout["value"] = ""
        fail_res = p7.run_preflight(cfg)
        assert fail_res.status == "FAIL"
        assert fail_res.summary == "pgvector extension missing in staging RAG DB"

    @pytest.mark.parametrize(
        ("dsn", "expected_clean", "expected_pw"),
        [
            (
                "postgresql://bega_user:p%40ss%3Aw%2Frd@127.0.0.1:15432/bega_staging?sslmode=require",
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require",
                "p@ss:w/rd",
            ),
            (
                "postgresql+psycopg://bega_user:p%40ss%3Aw%2Frd@[2001:db8::1]:15432/bega_staging?keepalives=1",
                "postgresql+psycopg://bega_user@[2001:db8::1]:15432/bega_staging?keepalives=1",
                "p@ss:w/rd",
            ),
            (
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require",
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require",
                None,
            ),
            (
                "postgresql://127.0.0.1:15432/bega_staging",
                "postgresql://127.0.0.1:15432/bega_staging",
                None,
            ),
            (
                "postgresql://:p%40ss@127.0.0.1:15432/bega_staging",
                "postgresql://127.0.0.1:15432/bega_staging",
                "p@ss",
            ),
            (
                "postgresql://bega_user:@127.0.0.1:15432/bega_staging",
                "postgresql://bega_user:@127.0.0.1:15432/bega_staging",
                None,
            ),
            (
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?password=p%40ss%3Aw%2Frd",
                "postgresql://bega_user@127.0.0.1:15432/bega_staging",
                "p@ss:w/rd",
            ),
            (
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require&password=p%40ss%3Aw%2Frd&connect_timeout=5&application_name=kbo",
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require&connect_timeout=5&application_name=kbo",
                "p@ss:w/rd",
            ),
            (
                "postgresql://bega_user:ui%40pw@127.0.0.1:15432/bega_staging?sslmode=require&password=q%40pw&connect_timeout=5",
                "postgresql://bega_user@127.0.0.1:15432/bega_staging?sslmode=require&connect_timeout=5",
                "ui@pw",
            ),
        ],
    )
    def test_split_dsn_password(self, dsn: str, expected_clean: str, expected_pw: str | None) -> None:
        clean, pw = p7.split_dsn_password(dsn)
        assert clean == expected_clean
        assert pw == expected_pw

    def test_split_dsn_password_invalid_url_does_not_leak_raw_dsn(self) -> None:
        bad_dsn = "postgresql://bega_user:SuperSecret@[::1/bega_staging"
        with pytest.raises(ValueError) as exc_info:
            p7.split_dsn_password(bad_dsn)
        assert "SuperSecret" not in str(exc_info.value)
        assert bad_dsn not in str(exc_info.value)

    def test_no_passwords_in_argv_and_pgpassword_in_env_across_stages(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        encoded_pw = "p%40ss%3Aw%2Frd"
        decoded_pw = "p@ss:w/rd"
        bega_ai_dir = tmp_path / "bega_AI"
        (bega_ai_dir / "scripts").mkdir(parents=True)
        (bega_ai_dir / "scripts" / "migrate_ai_runtime_schema.sh").write_text("#!/usr/bin/env bash\n", encoding="utf-8")

        cfg = _make_valid_config(tmp_path, secret=encoded_pw, bega_ai_dir=bega_ai_dir)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")
        monkeypatch.delenv("PGPASSWORD", raising=False)

        calls: list[tuple[list[str], dict[str, str]]] = []

        def _fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            calls.append((list(cmd), dict(kwargs.get("env") or {})))
            if cmd[0] == "pg_dump":
                for arg in cmd:
                    if arg.startswith("--file="):
                        Path(arg.removeprefix("--file=")).write_bytes(b"dump-bytes")
            if cmd[0] == "psql" and any("pg_extension" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, "kbo_rag_staging|0.8.0\n", "")
            if cmd[0] == "psql" and any("information_schema.columns" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, "is_active\nindex_status\n", "")
            if cmd[0] == "psql" and any("game_total" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, "game_total|1\n", "")
            if cmd[0] == "psql" and any("rag_chunks_total" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, "rag_chunks_total|1\n", "")
            return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)

        results = [
            p7.run_preflight(cfg),
            p7.run_backup(cfg),
            p7.run_migrations(cfg),
            p7.run_crawl_idempotency(cfg),
            p7.run_rag_audit(cfg),
            p7.run_restore_drill(cfg),
        ]
        for res in results:
            assert res.status == "PASS", f"{res.stage}: {res.summary}"
            for cmd_preview in res.commands:
                assert encoded_pw not in cmd_preview, (res.stage, cmd_preview)
                assert decoded_pw not in cmd_preview, (res.stage, cmd_preview)

        assert calls
        psql_calls = [entry for entry in calls if entry[0][0] == "psql"]
        pg_dump_calls = [entry for entry in calls if entry[0][0] == "pg_dump"]
        pg_restore_dbname_calls = [
            entry
            for entry in calls
            if entry[0][0] == "pg_restore" and any(arg.startswith("--dbname=") for arg in entry[0])
        ]
        bash_calls = [entry for entry in calls if entry[0][0] == "bash"]
        migrate_calls = [
            entry for entry in calls if "-m" in entry[0] and "src.cli.apply_postgres_migrations" in entry[0]
        ]

        assert psql_calls
        assert pg_dump_calls
        assert pg_restore_dbname_calls
        assert bash_calls
        assert migrate_calls

        for cmd, env in calls:
            joined = " ".join(cmd)
            assert encoded_pw not in joined, cmd
            assert decoded_pw not in joined, cmd
            if cmd[0] in {"psql", "pg_dump"} or (
                cmd[0] == "pg_restore" and any(a.startswith("--dbname=") for a in cmd)
            ):
                assert env.get("PGPASSWORD") == decoded_pw, cmd
            if cmd[0] == "bash":
                assert env.get("PGPASSWORD") == decoded_pw, cmd
                ai_url = env.get("AI_SCHEMA_DB_URL", "")
                assert encoded_pw not in ai_url and decoded_pw not in ai_url
            if "-m" in cmd and "src.cli.apply_postgres_migrations" in cmd:
                assert env.get("PGPASSWORD") == decoded_pw, cmd
                db_url = env.get("DATABASE_URL", "")
                assert encoded_pw not in db_url and decoded_pw not in db_url

    def test_passwordless_dsn_preserves_existing_pgpassword(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg = _make_valid_config(tmp_path, secret="")
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")
        monkeypatch.setenv("PGPASSWORD", "from-pgpass-env")

        seen_envs: list[dict[str, str]] = []

        def _fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            seen_envs.append(dict(kwargs.get("env") or {}))
            if cmd[0] == "psql" and any("pg_extension" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 0, "kbo_rag_staging|0.8.0\n", "")
            return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)
        assert p7.run_preflight(cfg).status == "PASS"
        assert all(env.get("PGPASSWORD") == "from-pgpass-env" for env in seen_envs)

        monkeypatch.delenv("PGPASSWORD", raising=False)
        seen_envs.clear()
        assert p7.run_preflight(cfg).status == "PASS"
        assert all("PGPASSWORD" not in env for env in seen_envs)

    def test_stderr_sanitization_redacts_dsns_and_raw_secrets(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        encoded_pw = "p%40ss%3Aw%2Frd"
        decoded_pw = "p@ss:w/rd"
        cfg = _make_valid_config(tmp_path, secret=encoded_pw)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")

        leaky_stderr = (
            f"connection failed for postgresql://bega_staging_user:{encoded_pw}@127.0.0.1:15432/bega_staging "
            f"(raw={decoded_pw} enc={encoded_pw})"
        )

        def _failing_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 1, "", leaky_stderr)

        monkeypatch.setattr(p7.subprocess, "run", _failing_run)

        for runner in (
            p7.run_preflight,
            p7.run_backup,
            p7.run_migrations,
            p7.run_crawl_idempotency,
            p7.run_rag_audit,
        ):
            res = runner(cfg)
            assert res.status == "FAIL"
            stderr_entries = res.details.get("stderr", [])
            assert stderr_entries, f"expected stderr entries for {res.stage}"
            joined = "\n".join(stderr_entries)
            assert encoded_pw not in joined, res.stage
            assert decoded_pw not in joined, res.stage
            assert "postgresql://127.0.0.1:15432/bega_staging" in joined
            assert "***" in joined

    def test_sanitize_stderr_text_preserves_non_pg_schemes_punct_and_encoded_variants(self, tmp_path: Path) -> None:
        base = _make_valid_config(tmp_path, secret="p%40ss%3aw%2frd")
        cfg = p7.StagingConfig(
            **{
                **base.__dict__,
                "rag_cli_dsn": "postgresql://rag_user:ui%40pw@127.0.0.1:15433/kbo_rag_staging?password=q%40pw",
            }
        )
        raw_stderr = (
            "see https://docs.example.com/a?b=1 and HTTPS://STATUS.EXAMPLE.COM/check "
            "and file:///var/log/pg.sql and unix:///var/run/pg/.s.PGSQL.5432; "
            "'postgresql://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging' "
            '"postgresql://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging", '
            "`postgresql://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging` "
            "[postgresql://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging] "
            "{postgresql://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging} "
            "(POSTGRESQL+psycopg://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging); "
            "postgres://bega_staging_user:p%40ss%3aw%2frd@127.0.0.1:15432/bega_staging: "
            "upper=p%40ss%3Aw%2Frd lower=p%40ss%3aw%2frd decoded=p@ss:w/rd "
            "both_ui=ui@pw both_q=q@pw both_q_enc=q%40pw"
        )
        sanitized = p7.sanitize_stderr_text(raw_stderr, cfg)

        assert "https://docs.example.com/a?b=1" in sanitized
        assert "HTTPS://STATUS.EXAMPLE.COM/check" in sanitized
        assert "file:///var/log/pg.sql" in sanitized
        assert "unix:///var/run/pg/.s.PGSQL.5432" in sanitized
        assert "'postgresql://127.0.0.1:15432/bega_staging'" in sanitized
        assert '"postgresql://127.0.0.1:15432/bega_staging",' in sanitized
        assert "`postgresql://127.0.0.1:15432/bega_staging`" in sanitized
        assert "[postgresql://127.0.0.1:15432/bega_staging]" in sanitized
        assert "{postgresql://127.0.0.1:15432/bega_staging}" in sanitized
        assert "(POSTGRESQL+psycopg://127.0.0.1:15432/bega_staging);" in sanitized
        assert "postgres://127.0.0.1:15432/bega_staging:" in sanitized
        for leaked in ("p%40ss%3Aw%2Frd", "p%40ss%3aw%2frd", "p@ss:w/rd", "ui@pw", "q@pw", "q%40pw"):
            assert leaked not in sanitized

    def test_run_migrations_bega_ai_column_verification(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        bega_ai_dir = tmp_path / "bega_AI"
        (bega_ai_dir / "scripts").mkdir(parents=True)
        (bega_ai_dir / "scripts" / "migrate_ai_runtime_schema.sh").write_text("#!/usr/bin/env bash\n", encoding="utf-8")
        cfg = _make_valid_config(tmp_path, bega_ai_dir=bega_ai_dir)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")

        col_stdout = {"value": "is_active\nindex_status\n"}
        col_queries: list[list[str]] = []

        def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "psql" and any("information_schema.columns" in arg for arg in cmd):
                col_queries.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, col_stdout["value"], "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)

        pass_res = p7.run_migrations(cfg)
        assert pass_res.status == "PASS", pass_res.summary
        assert len(col_queries) == 1
        assert "-At" in col_queries[0]
        assert "column_name IN ('is_active','index_status')" in col_queries[0][-1]

        col_stdout["value"] = "index_status\n"
        missing_active = p7.run_migrations(cfg)
        assert missing_active.status == "FAIL"
        assert "is_active" in missing_active.summary

        col_stdout["value"] = ""
        empty_res = p7.run_migrations(cfg)
        assert empty_res.status == "FAIL"
        assert "is_active" in empty_res.summary
        assert "index_status" in empty_res.summary

    def test_rehearsal_workflow_contract_and_missing_report_handling(self, tmp_path: Path) -> None:
        raw_text = REHEARSAL_WORKFLOW.read_text(encoding="utf-8")
        assert "ALTER TABLE rag_chunks" not in raw_text

        workflow = yaml.safe_load(raw_text)
        steps = workflow["jobs"]["staging-rehearsal"]["steps"]
        step_names = [s.get("name") or s.get("uses") for s in steps]

        root_idx = step_names.index("actions/checkout@v7")
        ai_idx = step_names.index("Checkout bega_AI")
        bootstrap_idx = step_names.index("Bootstrap ephemeral staging schemas")
        assert root_idx < ai_idx < bootstrap_idx

        ai_step = steps[ai_idx]
        assert ai_step["uses"] == "actions/checkout@v7"
        assert ai_step["with"] == {
            "repository": "rkdansdlf/bega_AI",
            "ref": "${{ inputs.bega_ai_ref }}",
            "path": "bega_AI",
            "persist-credentials": False,
        }

        # PyYAML parses the bare `on` key as boolean True.
        triggers = workflow.get("on", workflow.get(True))
        ref_input = triggers["workflow_dispatch"]["inputs"]["bega_ai_ref"]
        assert ref_input["required"] is True
        assert re.fullmatch(r"[0-9a-f]{40}", ref_input["default"])

        validate_idx = step_names.index("Validate bega_AI ref")
        verify_idx = step_names.index("Verify bega_AI checkout SHA")
        assert validate_idx < ai_idx < verify_idx < bootstrap_idx
        validate_run = steps[validate_idx]["run"]
        assert "${{ inputs" not in validate_run
        assert steps[validate_idx]["env"]["BEGA_AI_REF"] == "${{ inputs.bega_ai_ref }}"
        verify_run = steps[verify_idx]["run"]
        assert "git -C bega_AI rev-parse HEAD" in verify_run
        assert "GITHUB_STEP_SUMMARY" in verify_run

        rehearsal_step = next(s for s in steps if s.get("name") == "Run Phase 7 4-stage PG16 + pgvector rehearsal")
        run_script = rehearsal_step["run"]
        assert "--bega-ai-dir bega_AI" in run_script
        assert "REHEARSAL_RC=\"${REHEARSAL_RC}\" python - <<'PY'" in run_script

        match = re.search(r"python - <<'PY'\n(.*?)\nPY", run_script, flags=re.DOTALL)
        assert match is not None
        heredoc_code = match.group(1)

        missing_proc = subprocess.run(
            [sys.executable, "-c", heredoc_code],
            cwd=tmp_path,
            env={"REHEARSAL_RC": "2"},
            capture_output=True,
            text=True,
            check=False,
        )
        assert missing_proc.returncode != 0
        combined_missing = missing_proc.stdout + missing_proc.stderr
        assert "FAIL: rehearsal report not found" in combined_missing
        assert "phase7_staging_verify exit code: 2" in combined_missing
        assert "Traceback" not in combined_missing

        report_path = tmp_path / "logs" / "phase7_rehearsal_report.json"
        report_path.parent.mkdir(parents=True)
        report_path.write_text("{not-valid-json", encoding="utf-8")
        bad_json_proc = subprocess.run(
            [sys.executable, "-c", heredoc_code],
            cwd=tmp_path,
            env={"REHEARSAL_RC": "1", "STAGING_DB_PASSWORD_CHECK": "dummy-secret"},
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad_json_proc.returncode != 0
        combined_bad = bad_json_proc.stdout + bad_json_proc.stderr
        assert "invalid rehearsal report JSON" in combined_bad
        assert "phase7_staging_verify exit code: 1" in combined_bad
        assert "Traceback" not in combined_bad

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

    @pytest.mark.parametrize(
        "rag_restore_dsn",
        [
            "postgresql://rag_admin:rag%40secret%2F1@127.0.0.1:15433/kbo_rag_restore_verify",
        ],
    )
    def test_restore_drill_split_derived_admin_dsn_uses_pgpassword_and_clean_argv(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        rag_restore_dsn: str,
    ) -> None:
        encoded_rag_pw = "rag%40secret%2F1"
        decoded_rag_pw = "rag@secret/1"
        base = _make_valid_config(tmp_path)
        cfg = p7.StagingConfig(**{**base.__dict__, "restore_rag_dsn": rag_restore_dsn})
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
        monkeypatch.delenv("PGPASSWORD", raising=False)
        calls: list[tuple[list[str], dict[str, str]]] = []

        def _ok_subprocess(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            calls.append((list(cmd), dict(kwargs.get("env") or {})))
            if cmd[0] == "psql" and "UNION ALL" in cmd[-1]:
                if "game_total" in cmd[-1]:
                    return subprocess.CompletedProcess(cmd, 0, "game_total|1\n", "")
                return subprocess.CompletedProcess(cmd, 0, "rag_chunks_total|1\n", "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _ok_subprocess)
        res = p7.run_restore_drill(cfg)
        assert res.status == "PASS", res.summary

        derived_admin_calls = [
            (cmd, env) for cmd, env in calls if cmd[0] == "psql" and "127.0.0.1:15433/postgres" in cmd[1]
        ]
        assert len(derived_admin_calls) >= 3
        for cmd, env in derived_admin_calls:
            joined = " ".join(cmd)
            assert encoded_rag_pw not in joined
            assert decoded_rag_pw not in joined
            assert env.get("PGPASSWORD") == decoded_rag_pw
            assert cmd[1].startswith("postgresql://rag_admin@127.0.0.1:15433/postgres")

        for preview in res.commands:
            assert encoded_rag_pw not in preview
            assert decoded_rag_pw not in preview

    def test_run_migrations_passes_database_url_env_override(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        cfg = _make_valid_config(tmp_path)
        expected_clean_dsn, expected_pw = p7.split_dsn_password(cfg.main_sqlalchemy_dsn)
        assert expected_pw is not None
        monkeypatch.delenv("PGPASSWORD", raising=False)
        calls: list[tuple[list[str], dict[str, str]]] = []

        def _ok_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            calls.append((list(cmd), dict(kwargs.get("env") or {})))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _ok_run)
        res = p7.run_migrations(cfg)
        assert res.status == "PASS", res.summary
        assert len(calls) == 3
        for cmd, env in calls:
            assert "src.cli.apply_postgres_migrations" in cmd
            assert expected_clean_dsn in cmd
            assert all(expected_pw not in arg for arg in cmd)
            assert env.get("DATABASE_URL") == expected_clean_dsn
            assert expected_pw not in (env.get("DATABASE_URL") or "")
            assert env.get("PGPASSWORD") == expected_pw

    @staticmethod
    def _seed_restore_backup_dir(cfg: p7.StagingConfig) -> None:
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

    def test_restore_drill_prep_failure_sanitizes_stderr_secrets(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        encoded_pw = "p%40ss%3Aw%2Frd"
        decoded_pw = "p@ss:w/rd"
        cfg = _make_valid_config(tmp_path, secret=encoded_pw)
        self._seed_restore_backup_dir(cfg)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")

        leaky_prep_stderr = (
            f"psql: error: connection to postgresql://bega_staging_user:{encoded_pw}@127.0.0.1:15432/postgres "
            f"failed during CREATE DATABASE (raw={decoded_pw} enc={encoded_pw})"
        )

        def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "psql" and any("CREATE DATABASE" in arg for arg in cmd):
                return subprocess.CompletedProcess(cmd, 1, "", leaky_prep_stderr)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)
        res = p7.run_restore_drill(cfg)
        assert res.status == "FAIL"
        stderr_entries = res.details.get("stderr", [])
        assert stderr_entries
        joined = "\n".join(stderr_entries)
        assert encoded_pw not in joined
        assert decoded_pw not in joined
        assert "postgresql://127.0.0.1:15432/postgres" in joined
        assert "***" in joined

    def test_restore_drill_pg_restore_failure_sanitizes_stderr_secrets(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        encoded_pw = "p%40ss%3Aw%2Frd"
        decoded_pw = "p@ss:w/rd"
        cfg = _make_valid_config(tmp_path, secret=encoded_pw)
        self._seed_restore_backup_dir(cfg)
        monkeypatch.setattr(p7.shutil, "which", lambda name: f"/usr/bin/{name}")

        def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "pg_restore":
                target_port, target_db = (
                    ("15433", p7.RESTORE_RAG_DB_NAME)
                    if any(p7.RESTORE_RAG_DB_NAME in arg for arg in cmd)
                    else ("15432", p7.RESTORE_MAIN_DB_NAME)
                )
                leaky_stderr = (
                    f"pg_restore: error: connection to postgresql://bega_staging_user:{encoded_pw}@127.0.0.1:{target_port}/{target_db} "
                    f"failed (raw={decoded_pw} enc={encoded_pw})"
                )
                return subprocess.CompletedProcess(cmd, 1, "", leaky_stderr)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        monkeypatch.setattr(p7.subprocess, "run", _fake_run)
        res = p7.run_restore_drill(cfg)
        assert res.status == "FAIL"
        assert res.details["main_rc"] == 1
        assert res.details["rag_rc"] == 1
        main_stderr = res.details["main_stderr"]
        rag_stderr = res.details["rag_stderr"]
        for err in (main_stderr, rag_stderr):
            assert encoded_pw not in err
            assert decoded_pw not in err
            assert "***" in err
        assert f"postgresql://127.0.0.1:15432/{p7.RESTORE_MAIN_DB_NAME}" in main_stderr
        assert f"postgresql://127.0.0.1:15433/{p7.RESTORE_RAG_DB_NAME}" in rag_stderr
