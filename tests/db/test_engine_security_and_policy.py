"""Tests for credential-safe DB URL logging and strict environment DB fallback policy."""

from __future__ import annotations

import logging
from unittest.mock import patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.config.dto import DatabaseConfig, EnvironmentType
from src.config.manager import ConfigManager
from src.db import engine as engine_mod
from src.db import vector_engine as vector_mod
from src.db.engine import DatabaseConfigurationError, resolve_database_url
from src.db.url_sanitizer import EMPTY_DATABASE_URL, UNPARSEABLE_DATABASE_URL, sanitize_database_url


class TestSanitizeDatabaseUrl:
    def test_strips_credentials_and_query_params_from_postgres_url(self) -> None:
        raw = (
            "postgresql+psycopg://kbo_admin:s3cr3t_pw@100.108.105.65:5432/bega_prod"
            "?keepalives=1&sslmode=require&password=extra_secret"
        )
        sanitized = sanitize_database_url(raw)
        assert sanitized == "postgresql+psycopg://100.108.105.65:5432/bega_prod"
        assert "kbo_admin" not in sanitized
        assert "s3cr3t_pw" not in sanitized
        assert "extra_secret" not in sanitized
        assert "?" not in sanitized

    def test_strips_credentials_from_oracle_url(self) -> None:
        sanitized = sanitize_database_url("oracle+oracledb://KBO_APP:oracle_pw@TNS_ALIAS?service_name=prod")
        assert sanitized == "oracle+oracledb://TNS_ALIAS"
        assert "oracle_pw" not in sanitized
        assert "KBO_APP" not in sanitized

    def test_preserves_sqlite_path_without_query(self) -> None:
        assert sanitize_database_url("sqlite:///./data/kbo_dev.db?mode=ro") == "sqlite:///./data/kbo_dev.db"
        assert sanitize_database_url("sqlite:///:memory:") == "sqlite:///:memory:"

    def test_handles_empty_and_unparseable_urls_without_leaking_input(self) -> None:
        assert sanitize_database_url(None) == EMPTY_DATABASE_URL
        assert sanitize_database_url("") == EMPTY_DATABASE_URL
        assert sanitize_database_url("not-a-valid-url://secret_token") == UNPARSEABLE_DATABASE_URL
        assert "secret_token" not in sanitize_database_url("not-a-valid-url://secret_token")


class TestDatabaseLogRedaction:
    def test_init_db_never_logs_credentials_or_query_secrets(self, caplog: pytest.LogCaptureFixture) -> None:
        secret_url = "postgresql+psycopg://db_user:top_secret_pw_999@100.108.105.65:5432/bega_prod?token=tok_xyz"
        with (
            patch.object(engine_mod, "DATABASE_URL", secret_url),
            patch("src.models.base.Base.metadata.create_all"),
            patch.object(engine_mod, "_ensure_player_batting_team_code_column"),
            patch.object(engine_mod, "_ensure_source_capture_columns"),
            patch.object(engine_mod, "_ensure_relay_full_hash_column"),
            patch.object(engine_mod, "_ensure_player_basic_status_columns"),
            patch.object(engine_mod, "_ensure_game_core_tables"),
            patch.object(engine_mod, "_ensure_game_status_column"),
            patch.object(engine_mod, "_ensure_game_identity_columns"),
            patch.object(engine_mod, "_ensure_stat_recalc_view"),
            caplog.at_level(logging.INFO, logger="src.db.engine"),
        ):
            engine_mod.init_db()

        assert "top_secret_pw_999" not in caplog.text
        assert "db_user" not in caplog.text
        assert "tok_xyz" not in caplog.text
        assert "dialect=postgresql" in caplog.text
        assert "100.108.105.65:5432/bega_prod" in caplog.text

    def test_vector_engine_failure_log_masks_credentials(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr(vector_mod, "PGVECTOR_URL", "postgresql://u1:v3ct0r_pw@10.0.0.5:5432/kbo_rag?ssl=1")
        with (
            patch("src.db.vector_engine.create_engine", side_effect=SQLAlchemyError("boom")),
            caplog.at_level(logging.ERROR, logger="src.db.vector_engine"),
        ):
            assert vector_mod._create_vector_engine() is None

        assert "v3ct0r_pw" not in caplog.text
        assert "u1:" not in caplog.text
        assert "10.0.0.5:5432/kbo_rag" in caplog.text

    def test_database_config_to_dict_masks_password_and_query(self) -> None:
        cfg = DatabaseConfig(url="postgresql://user:p@ssword!@db.internal:5432/kbo?token=secret")
        masked = cfg.to_dict(mask=True)["url"]
        assert "p@ssword!" not in masked
        assert "secret" not in masked
        assert "db.internal:5432/kbo" in masked


class TestResolveDatabaseUrlPolicy:
    @pytest.mark.parametrize("env_name", ["production", "prod", "staging", "stage"])
    def test_strict_env_rejects_missing_database_url(self, env_name: str) -> None:
        with pytest.raises(DatabaseConfigurationError, match="DATABASE_URL must be explicitly set"):
            resolve_database_url({"ENVIRONMENT": env_name})

    @pytest.mark.parametrize("env_name", ["production", "staging"])
    def test_strict_env_rejects_sqlite_url(self, env_name: str) -> None:
        with pytest.raises(DatabaseConfigurationError, match="SQLite DATABASE_URL is not allowed"):
            resolve_database_url({"ENVIRONMENT": env_name, "DATABASE_URL": "sqlite:///./data/kbo_dev.db"})

    @pytest.mark.parametrize("env_name", ["production", "staging"])
    def test_strict_env_accepts_postgres_url(self, env_name: str) -> None:
        url = "postgresql+psycopg://u:p@host:5432/bega_prod"
        assert resolve_database_url({"ENVIRONMENT": env_name, "DATABASE_URL": url}) == url

    def test_strict_env_ignores_rag_test_db_url_when_database_url_missing(self) -> None:
        with pytest.raises(DatabaseConfigurationError, match="DATABASE_URL must be explicitly set"):
            resolve_database_url({"ENVIRONMENT": "production", "RAG_TEST_DB_URL": "postgresql://u:p@h/test"})

    @pytest.mark.parametrize("env_name", ["test", "testing"])
    def test_test_env_requires_explicit_test_db_url(self, env_name: str) -> None:
        with pytest.raises(DatabaseConfigurationError, match="DATABASE_URL or RAG_TEST_DB_URL"):
            resolve_database_url({"ENVIRONMENT": env_name})
        assert (
            resolve_database_url({"ENVIRONMENT": env_name, "RAG_TEST_DB_URL": "sqlite:///:memory:"})
            == "sqlite:///:memory:"
        )

    @pytest.mark.parametrize("env_name", ["", "local", "development", "dev", "ci"])
    def test_development_and_local_allow_sqlite_fallback(self, env_name: str) -> None:
        env = {"ENVIRONMENT": env_name} if env_name else {}
        assert resolve_database_url(env) == "sqlite:///./data/kbo_dev.db"

    def test_kbo_env_fallback_is_honored(self) -> None:
        with pytest.raises(DatabaseConfigurationError):
            resolve_database_url({"KBO_ENV": "production"})

    @pytest.mark.parametrize("typo_env", ["prodution", "prd", "live", "stage-kr", "unknown"])
    def test_unrecognized_or_typo_environment_fails_closed(self, typo_env: str) -> None:
        with pytest.raises(DatabaseConfigurationError, match="Unrecognized ENVIRONMENT"):
            resolve_database_url({"ENVIRONMENT": typo_env})
        with pytest.raises(DatabaseConfigurationError, match="Unrecognized ENVIRONMENT"):
            resolve_database_url({"ENVIRONMENT": typo_env, "DATABASE_URL": "postgresql://u:p@h/db"})


class TestAdditionalCredentialRedactionPaths:
    def test_db_healthcheck_sanitizes_credentials_and_query_params(self, caplog: pytest.LogCaptureFixture) -> None:
        from unittest.mock import MagicMock

        from sqlalchemy.engine import make_url

        from src.cli.reports import db_healthcheck

        mock_conn = MagicMock()
        mock_conn.execute.return_value.scalar_one.return_value = 1
        mock_engine = MagicMock()
        mock_engine.url = make_url("postgresql+psycopg://admin:secret_hc_pw@db.prod:5432/bega?token=hc_tok")
        mock_engine.connect.return_value.__enter__.return_value = mock_conn
        mock_inspector = MagicMock()
        mock_inspector.get_table_names.return_value = []

        with (
            patch.object(db_healthcheck, "Engine", mock_engine),
            patch.object(db_healthcheck, "inspect", return_value=mock_inspector),
            caplog.at_level(logging.INFO, logger=db_healthcheck.logger.name),
        ):
            db_healthcheck.main([])

        assert "secret_hc_pw" not in caplog.text
        assert "admin" not in caplog.text
        assert "hc_tok" not in caplog.text
        assert "db.prod:5432/bega" in caplog.text

    def test_repair_historical_pitching_sanitizes_target_url_on_connect_error(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        from scripts.maintenance import repair_historical_season_pitching as mod

        secret_url = "postgresql+psycopg://svc:repair_secret_99@db.prod:5432/bega?sslmode=require"
        with (
            patch.object(mod, "create_engine", side_effect=SQLAlchemyError("conn refused")),
            caplog.at_level(logging.ERROR, logger=mod.logger.name),
            pytest.raises(SQLAlchemyError),
        ):
            mod.repair_pitching_season_records(db_url=secret_url)

        assert "repair_secret_99" not in caplog.text
        assert "svc:" not in caplog.text
        assert "db.prod:5432/bega" in caplog.text


class TestConfigManagerStrictEnvironments:
    @pytest.mark.parametrize("target", [EnvironmentType.PRODUCTION, EnvironmentType.STAGING])
    def test_validate_environment_rejects_sqlite_in_prod_and_staging(
        self,
        monkeypatch: pytest.MonkeyPatch,
        target: EnvironmentType,
    ) -> None:
        monkeypatch.setenv("DATABASE_URL", "sqlite:///./data/kbo_dev.db")
        report = ConfigManager.validate_environment(target_env=target)
        assert report.is_valid is False
        assert any("non-SQLite" in key for key in report.missing_required_keys)
        assert any("SQLite" in warning for warning in report.warnings)
