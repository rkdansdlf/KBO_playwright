"""Automated Phase 7 isolated staging verification and recovery drill runner."""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qs, quote, unquote, urlparse, urlsplit, urlunparse, urlunsplit

from src.db.url_sanitizer import sanitize_database_url

logger = logging.getLogger(__name__)

StageStatus = Literal["PASS", "FAIL", "BLOCKED", "SKIPPED", "DRY_RUN"]

ALL_STAGES: tuple[str, ...] = (
    "preflight",
    "backup",
    "migrations",
    "crawl-idempotency",
    "rag-audit",
    "service-contracts",
    "restore-drill",
)

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_INVALID = 2
EXIT_BLOCKED = 3

FORBIDDEN_DB_NAMES: frozenset[str] = frozenset({"bega_prod", "kbo_rag", "prod", "production"})
REQUIRED_KEEPALIVE_PARAMS: tuple[str, ...] = (
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
)
RESTORE_MAIN_DB_NAME = "bega_staging_restore_verify"
RESTORE_RAG_DB_NAME = "kbo_rag_restore_verify"

MAIN_MANIFEST_SQL = (
    "SELECT 'game_total', COUNT(*) FROM game "
    "UNION ALL "
    "SELECT 'game_status:' || COALESCE(game_status, 'NULL'), COUNT(*) FROM game GROUP BY 1 "
    "UNION ALL "
    "SELECT 'kbo_seasons_total', COUNT(*) FROM kbo_seasons "
    "ORDER BY 1;"
)
RAG_MANIFEST_SQL = (
    "SELECT 'rag_chunks_total', COUNT(*) FROM rag_chunks "
    "UNION ALL "
    "SELECT 'rag_active:' || COALESCE(is_active::text, 'NULL'), COUNT(*) FROM rag_chunks GROUP BY 1 "
    "ORDER BY 1;"
)


class StagingGuardError(ValueError):
    """Raised when staging configuration violates production isolation guardrails."""


@dataclass(frozen=True)
class StageResult:
    """Structured outcome of a single Phase 7 staging verification stage."""

    stage: str
    status: StageStatus
    summary: str
    commands: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StagingConfig:
    """Configuration for the isolated Phase 7 staging verification runner."""

    environment: str
    target_date: str
    target_year: int
    backup_dir: Path
    main_sqlalchemy_dsn: str
    rag_sqlalchemy_dsn: str
    main_cli_dsn: str
    rag_cli_dsn: str
    restore_admin_dsn: str
    restore_main_dsn: str
    restore_rag_dsn: str
    backend_url: str
    ai_url: str
    frontend_url: str
    bega_ai_dir: Path | None = None
    bega_backend_dir: Path | None = None
    unresolved_date: str | None = None
    dry_run: bool = False
    python_executable: str = sys.executable


def _format_iso_date(raw_date: str) -> str:
    cleaned = raw_date.strip()
    if len(cleaned) == 8 and cleaned.isdigit():
        return f"{cleaned[:4]}-{cleaned[4:6]}-{cleaned[6:8]}"
    return cleaned


def _extract_db_name(dsn: str) -> str:
    return urlparse(dsn).path.lstrip("/").split("/")[0].lower()


def _validate_single_dsn(
    label: str,
    dsn: str,
    *,
    require_keepalives: bool,
    reject_driver_suffix: bool,
) -> list[str]:
    errors: list[str] = []
    parsed = urlparse(dsn)
    scheme = parsed.scheme.lower()
    if not scheme:
        return [f"{label}: missing URL scheme ({sanitize_database_url(dsn)})"]

    if reject_driver_suffix and "+" in scheme:
        errors.append(
            f"{label}: libpq CLI DSN must use postgresql:// without driver suffix ({sanitize_database_url(dsn)})"
        )
    if not scheme.startswith("postgres"):
        errors.append(f"{label}: expected PostgreSQL scheme ({sanitize_database_url(dsn)})")

    db_name = _extract_db_name(dsn)
    if not db_name:
        errors.append(f"{label}: missing database name ({sanitize_database_url(dsn)})")
    elif db_name in FORBIDDEN_DB_NAMES or "prod" in db_name:
        errors.append(f"{label}: refuses production-like database name '{db_name}' ({sanitize_database_url(dsn)})")

    if require_keepalives:
        query = parse_qs(parsed.query)
        missing = [param for param in REQUIRED_KEEPALIVE_PARAMS if not query.get(param)]
        if query.get("keepalives") != ["1"] or missing:
            errors.append(
                f"{label}: SQLAlchemy DSN requires keepalives=1 and {REQUIRED_KEEPALIVE_PARAMS} ({sanitize_database_url(dsn)})"
            )
    return errors


def validate_staging_config(config: StagingConfig) -> list[str]:
    """Validate staging guardrails and return a list of violation messages."""
    errors: list[str] = []
    env_lower = config.environment.strip().lower()
    if not env_lower:
        errors.append("ENVIRONMENT must be set explicitly (e.g., staging)")
    elif env_lower in {"prod", "production"} or "prod" in env_lower:
        errors.append(f"Refusing to run against production environment '{config.environment}'")

    try:
        datetime.strptime(config.target_date, "%Y%m%d")
    except ValueError:
        errors.append(f"TARGET_DATE must be YYYYMMDD, got '{config.target_date}'")

    if config.unresolved_date:
        try:
            date.fromisoformat(_format_iso_date(config.unresolved_date))
        except ValueError:
            errors.append(f"unresolved_date must be YYYY-MM-DD or YYYYMMDD, got '{config.unresolved_date}'")

    dsn_checks: tuple[tuple[str, str, bool, bool], ...] = (
        ("main_sqlalchemy_dsn", config.main_sqlalchemy_dsn, True, False),
        ("rag_sqlalchemy_dsn", config.rag_sqlalchemy_dsn, True, False),
        ("main_cli_dsn", config.main_cli_dsn, False, True),
        ("rag_cli_dsn", config.rag_cli_dsn, False, True),
        ("restore_admin_dsn", config.restore_admin_dsn, False, True),
        ("restore_main_dsn", config.restore_main_dsn, False, True),
        ("restore_rag_dsn", config.restore_rag_dsn, False, True),
    )
    for label, dsn, req_keepalive, reject_suffix in dsn_checks:
        if dsn:
            errors.extend(
                _validate_single_dsn(
                    label,
                    dsn,
                    require_keepalives=req_keepalive,
                    reject_driver_suffix=reject_suffix,
                )
            )
    return errors


def ensure_valid_staging_config(config: StagingConfig) -> None:
    """Raise StagingGuardError if any staging guardrail fails."""
    errors = validate_staging_config(config)
    if errors:
        raise StagingGuardError("; ".join(errors))


_DSN_TOKEN_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s\"'<>]+")
_PG_SCHEME_RE = re.compile(r"^(?:postgres|postgresql(?:\+[a-zA-Z0-9_.-]+)?)$", re.IGNORECASE)
_DSN_TRAILING_PUNCT = ",.;:)]}'\"`"


def _is_pg_dsn(value: str) -> bool:
    if "://" not in value:
        return False
    scheme = value.split("://", 1)[0]
    return bool(_PG_SCHEME_RE.match(scheme))


def _strip_userinfo_password(netloc: str) -> tuple[str, str | None, str | None]:
    if not netloc or "@" not in netloc:
        return netloc, None, None
    userinfo, hostport = netloc.rsplit("@", 1)
    if ":" not in userinfo:
        return netloc, None, None
    user, _, raw_pw = userinfo.partition(":")
    if not raw_pw:
        return netloc, None, None
    clean_netloc = f"{user}@{hostport}" if user else hostport
    return clean_netloc, unquote(raw_pw), raw_pw


def _strip_query_password(query: str) -> tuple[str, str | None, list[str]]:
    if not query:
        return query, None, []
    kept_params: list[str] = []
    raw_passwords: list[str] = []
    query_pw: str | None = None
    removed = False
    for item in query.split("&"):
        key, sep, raw_val = item.partition("=")
        if sep == "=" and (key == "password" or unquote(key) == "password"):
            removed = True
            if raw_val:
                raw_passwords.append(raw_val)
                query_pw = unquote(raw_val)
        else:
            kept_params.append(item)
    return ("&".join(kept_params) if removed else query), query_pw, raw_passwords


def _parse_dsn_credentials(dsn: str) -> tuple[str, str | None, tuple[str, ...]]:
    """Extract (clean_dsn, effective_decoded_password, raw_password_tokens) from a DSN."""
    if not dsn or "://" not in dsn:
        return dsn, None, ()
    try:
        parts = urlsplit(dsn)
    except ValueError:
        msg = f"Invalid database URL: {sanitize_database_url(dsn)}"
        raise ValueError(msg) from None

    new_netloc, userinfo_pw, raw_userinfo_pw = _strip_userinfo_password(parts.netloc)
    new_query, query_pw, raw_query_pws = _strip_query_password(parts.query)

    raw_secrets = ([raw_userinfo_pw] if raw_userinfo_pw else []) + raw_query_pws
    effective_pw = userinfo_pw if userinfo_pw is not None else query_pw
    clean_dsn = urlunsplit((parts.scheme, new_netloc, parts.path, new_query, parts.fragment))
    return clean_dsn, effective_pw, tuple(raw_secrets)


def split_dsn_password(dsn: str) -> tuple[str, str | None]:
    """Split a PostgreSQL DSN into (dsn_without_password, decoded_password_or_none)."""
    clean_dsn, password, _ = _parse_dsn_credentials(dsn)
    return clean_dsn, password


def _extract_config_secrets(config: StagingConfig) -> list[str]:
    secrets: set[str] = set()
    dsns = (
        config.main_sqlalchemy_dsn,
        config.rag_sqlalchemy_dsn,
        config.main_cli_dsn,
        config.rag_cli_dsn,
        config.restore_admin_dsn,
        config.restore_main_dsn,
        config.restore_rag_dsn,
    )
    for dsn in dsns:
        if not dsn:
            continue
        _, _, raw_passwords = _parse_dsn_credentials(dsn)
        for raw_pw in raw_passwords:
            decoded = unquote(raw_pw)
            for candidate in (raw_pw, decoded, quote(decoded, safe="")):
                if candidate:
                    secrets.add(candidate)
    return sorted(secrets, key=len, reverse=True)


def sanitize_stderr_text(text: str, config: StagingConfig) -> str:
    """Redact credentials from DSN tokens and raw secrets in subprocess stderr."""

    def _replace_dsn(match: re.Match[str]) -> str:
        token = match.group(0)
        if not _is_pg_dsn(token):
            return token
        core = token.rstrip(_DSN_TRAILING_PUNCT)
        suffix = token[len(core) :]
        return f"{sanitize_database_url(core)}{suffix}"

    sanitized = _DSN_TOKEN_RE.sub(_replace_dsn, text)
    for secret in _extract_config_secrets(config):
        sanitized = sanitized.replace(secret, "***")
    return sanitized.strip()


def _format_failure_stderr(failures: list[subprocess.CompletedProcess[str]], config: StagingConfig) -> list[str]:
    return [sanitize_stderr_text(f.stderr, config) for f in failures if f.stderr and f.stderr.strip()]


def _pg_env_overrides(password: str | None, extra: dict[str, str] | None = None) -> dict[str, str] | None:
    merged: dict[str, str] = dict(extra) if extra else {}
    if password is not None:
        merged["PGPASSWORD"] = password
    return merged or None


def sanitize_command_preview(parts: list[str]) -> str:
    """Format a shell command list with any embedded database URLs sanitized."""
    sanitized_parts: list[str] = []
    for part in parts:
        if "://" in part and not part.startswith(("http://", "https://", "ws://", "wss://")):
            if "=" in part and part.index("=") < part.index("://"):
                key, _, val = part.partition("=")
                sanitized_parts.append(f"{key}={sanitize_database_url(val)}")
            else:
                sanitized_parts.append(sanitize_database_url(part))
        else:
            sanitized_parts.append(part)
    return " ".join(sanitized_parts)


def missing_cli_binaries(binaries: tuple[str, ...] = ("psql", "pg_dump", "pg_restore")) -> list[str]:
    """Return required external CLI tools that are missing on PATH."""
    return [name for name in binaries if shutil.which(name) is None]


def diff_manifests(before: str, after: str) -> list[str]:
    """Return unified diff lines between two manifest text snapshots."""
    return list(
        difflib.unified_diff(
            before.splitlines(),
            after.splitlines(),
            fromfile="pre_manifest",
            tofile="restored_manifest",
            lineterm="",
        )
    )


def compute_release_verdict(results: list[StageResult], *, dry_run: bool) -> str:
    """Compute final Phase 7 release verdict from stage results."""
    if dry_run:
        return "DRY_RUN"
    if not results:
        return "NO-GO"
    if any(r.status == "FAIL" for r in results):
        return "NO-GO"
    if any(r.status == "BLOCKED" for r in results):
        return "BLOCKED"
    executed = {r.stage for r in results}
    if executed == set(ALL_STAGES) and all(r.status == "PASS" for r in results):
        return "GO"
    return "NO-GO"


def _run_cmd(
    cmd: list[str],
    *,
    config: StagingConfig,
    recorded_commands: list[str],
    env_overrides: dict[str, str] | None = None,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    recorded_commands.append(sanitize_command_preview(cmd))
    if config.dry_run:
        return subprocess.CompletedProcess(cmd, 0, "", "")
    env = os.environ.copy()
    env["ENVIRONMENT"] = config.environment
    if env_overrides:
        env.update(env_overrides)
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, check=False)


def _run_psql(
    dsn: str,
    sql: str,
    *,
    config: StagingConfig,
    recorded_commands: list[str],
    tuples_only: bool = False,
) -> subprocess.CompletedProcess[str]:
    clean_dsn, password = split_dsn_password(dsn)
    cmd = ["psql", clean_dsn, "-v", "ON_ERROR_STOP=1"]
    if tuples_only:
        cmd.extend(["-At", "-F", "|"])
    cmd.extend(["-c", sql])
    return _run_cmd(
        cmd,
        config=config,
        recorded_commands=recorded_commands,
        env_overrides=_pg_env_overrides(password),
    )


def _run_pg_dump(
    dsn: str,
    dump_path: Path,
    *,
    config: StagingConfig,
    recorded_commands: list[str],
) -> subprocess.CompletedProcess[str]:
    clean_dsn, password = split_dsn_password(dsn)
    cmd = ["pg_dump", "--format=custom", "--no-owner", "--no-privileges", f"--file={dump_path}", clean_dsn]
    return _run_cmd(
        cmd,
        config=config,
        recorded_commands=recorded_commands,
        env_overrides=_pg_env_overrides(password),
    )


def _run_pg_restore(
    dsn: str,
    dump_path: Path,
    *,
    config: StagingConfig,
    recorded_commands: list[str],
) -> subprocess.CompletedProcess[str]:
    clean_dsn, password = split_dsn_password(dsn)
    cmd = [
        "pg_restore",
        "--no-owner",
        "--no-privileges",
        "--exit-on-error",
        f"--dbname={clean_dsn}",
        str(dump_path),
    ]
    return _run_cmd(
        cmd,
        config=config,
        recorded_commands=recorded_commands,
        env_overrides=_pg_env_overrides(password),
    )


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify_sha256_manifest(manifest_path: Path, base_dir: Path) -> list[str]:
    mismatches: list[str] = []
    for raw_line in manifest_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split(maxsplit=1)
        if len(parts) != 2:
            mismatches.append(f"malformed line: {line}")
            continue
        expected_hash, rel_name = parts[0], parts[1].lstrip("*")
        target = base_dir / rel_name
        if not target.exists():
            mismatches.append(f"missing dump: {target}")
            continue
        actual = _sha256_file(target)
        if actual != expected_hash:
            mismatches.append(f"{rel_name}: expected {expected_hash}, got {actual}")
    return mismatches


def fetch_json(url: str, *, timeout: float = 10.0, expect_json: bool = True) -> tuple[int, Any]:
    """Perform an HTTP GET and return (status_code, decoded_json_or_text)."""
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"}:
        msg = f"Unsupported URL scheme: {url}"
        raise ValueError(msg)
    accept = "application/json" if expect_json else "text/plain, */*"
    req = urllib.request.Request(url, headers={"Accept": accept}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="strict" if expect_json else "replace")
            if not expect_json:
                return resp.status, body
            return resp.status, json.loads(body) if body.strip() else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if not expect_json:
            return exc.code, body
        try:
            payload = json.loads(body) if body.strip() else {}
        except json.JSONDecodeError:
            payload = {"raw": body}
        return exc.code, payload


def _blocked_missing_bins(stage: str, bins: tuple[str, ...]) -> StageResult | None:
    missing = missing_cli_binaries(bins)
    if missing:
        return StageResult(
            stage=stage,
            status="BLOCKED",
            summary=f"Missing required host binaries: {', '.join(missing)}",
            details={"missing_binaries": missing},
        )
    return None


def _blocked_missing_dsns(stage: str, pairs: list[tuple[str, str]]) -> StageResult | None:
    missing = [name for name, val in pairs if not val]
    if missing:
        return StageResult(
            stage=stage,
            status="BLOCKED",
            summary=f"Missing required staging DSNs: {', '.join(missing)}",
            details={"missing_dsns": missing},
        )
    return None


def run_preflight(config: StagingConfig) -> StageResult:
    """Validate host tooling, strict KBO config, and PostgreSQL/pgvector connectivity."""
    cmds: list[str] = []
    if not config.dry_run:
        if blocked := _blocked_missing_bins("preflight", ("psql", "pg_dump", "pg_restore")):
            return blocked
        if blocked := _blocked_missing_dsns(
            "preflight",
            [
                ("STAGING_MAIN_SQLALCHEMY_DSN", config.main_sqlalchemy_dsn),
                ("STAGING_MAIN_CLI_DSN", config.main_cli_dsn),
                ("STAGING_RAG_CLI_DSN", config.rag_cli_dsn),
            ],
        ):
            return blocked

    cfg_proc = _run_cmd(
        [config.python_executable, "-m", "src.cli.kbo", "config", "--env", config.environment, "--strict", "--json"],
        config=config,
        recorded_commands=cmds,
        env_overrides={"DATABASE_URL": config.main_sqlalchemy_dsn},
    )
    main_proc = _run_psql(
        config.main_cli_dsn,
        "SELECT current_database(), version();",
        config=config,
        recorded_commands=cmds,
    )
    rag_proc = _run_psql(
        config.rag_cli_dsn,
        "SELECT current_database(), extversion FROM pg_extension WHERE extname = 'vector';",
        config=config,
        recorded_commands=cmds,
        tuples_only=True,
    )
    if config.dry_run:
        return StageResult("preflight", "DRY_RUN", "Preflight command plan validated", cmds)

    failures = [p for p in (cfg_proc, main_proc, rag_proc) if p.returncode != 0]
    if failures:
        return StageResult(
            "preflight",
            "FAIL",
            "Preflight command(s) failed",
            cmds,
            {"stderr": _format_failure_stderr(failures, config)},
        )
    if not rag_proc.stdout.strip():
        return StageResult("preflight", "FAIL", "pgvector extension missing in staging RAG DB", cmds)
    return StageResult("preflight", "PASS", "Host binaries, kbo config, and staging DBs verified", cmds)


def run_backup(config: StagingConfig) -> StageResult:
    """Capture pre-mutation row manifests and pg_dump custom archives for Main and RAG DBs."""
    cmds: list[str] = []
    if not config.dry_run:
        if blocked := _blocked_missing_bins("backup", ("psql", "pg_dump", "pg_restore")):
            return blocked
        if blocked := _blocked_missing_dsns(
            "backup",
            [("STAGING_MAIN_CLI_DSN", config.main_cli_dsn), ("STAGING_RAG_CLI_DSN", config.rag_cli_dsn)],
        ):
            return blocked
        config.backup_dir.mkdir(parents=True, exist_ok=True)

    main_dump = config.backup_dir / "bega_staging.dump"
    rag_dump = config.backup_dir / "kbo_rag_staging.dump"
    main_manifest_proc = _run_psql(
        config.main_cli_dsn, MAIN_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True
    )
    rag_manifest_proc = _run_psql(
        config.rag_cli_dsn, RAG_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True
    )
    main_dump_proc = _run_pg_dump(config.main_cli_dsn, main_dump, config=config, recorded_commands=cmds)
    rag_dump_proc = _run_pg_dump(config.rag_cli_dsn, rag_dump, config=config, recorded_commands=cmds)
    main_list_proc = _run_cmd(["pg_restore", "--list", str(main_dump)], config=config, recorded_commands=cmds)
    rag_list_proc = _run_cmd(["pg_restore", "--list", str(rag_dump)], config=config, recorded_commands=cmds)

    if config.dry_run:
        return StageResult("backup", "DRY_RUN", "Synchronized Main + RAG backup plan validated", cmds)

    procs = (main_manifest_proc, rag_manifest_proc, main_dump_proc, rag_dump_proc, main_list_proc, rag_list_proc)
    failures = [p for p in procs if p.returncode != 0]
    if failures:
        return StageResult(
            "backup",
            "FAIL",
            "Backup or archive verification failed",
            cmds,
            {"stderr": _format_failure_stderr(failures, config)},
        )

    (config.backup_dir / "main_pre_manifest.txt").write_text(main_manifest_proc.stdout, encoding="utf-8")
    (config.backup_dir / "rag_pre_manifest.txt").write_text(rag_manifest_proc.stdout, encoding="utf-8")
    checksum_lines = [
        f"{_sha256_file(main_dump)}  {main_dump.name}",
        f"{_sha256_file(rag_dump)}  {rag_dump.name}",
    ]
    (config.backup_dir / "SHA256SUMS").write_text("\n".join(checksum_lines) + "\n", encoding="utf-8")
    return StageResult("backup", "PASS", "Main + RAG manifests, custom dumps, and SHA256SUMS verified", cmds)


def _verify_bega_ai_columns(
    ai_schema_proc: subprocess.CompletedProcess[str] | None,
    cmds: list[str],
) -> StageResult | None:
    if ai_schema_proc is None:
        return None
    found_columns = {line.strip() for line in ai_schema_proc.stdout.splitlines() if line.strip()}
    missing_columns = [col for col in ("is_active", "index_status") if col not in found_columns]
    if missing_columns:
        return StageResult(
            "migrations",
            "FAIL",
            f"bega_AI schema verification missing rag_chunks columns: {', '.join(missing_columns)}",
            cmds,
            {"missing_columns": missing_columns},
        )
    return None


def _run_bega_ai_migrations(
    config: StagingConfig,
    cmds: list[str],
) -> tuple[list[subprocess.CompletedProcess[str]], subprocess.CompletedProcess[str] | None, StageResult | None]:
    if config.bega_ai_dir is None:
        return [], None, None
    if not config.dry_run and (blocked := _blocked_missing_bins("migrations", ("psql",))):
        return [], None, blocked
    script_path = config.bega_ai_dir / "scripts" / "migrate_ai_runtime_schema.sh"
    clean_rag_cli_dsn, rag_cli_pw = split_dsn_password(config.rag_cli_dsn)
    ai_env = _pg_env_overrides(rag_cli_pw, {"AI_SCHEMA_DB_URL": clean_rag_cli_dsn})
    ai_procs = [
        _run_cmd(["bash", str(script_path)], config=config, recorded_commands=cmds, env_overrides=ai_env)
        for _ in range(2)
    ]
    ai_schema_proc = _run_psql(
        config.rag_cli_dsn,
        (
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='rag_chunks' "
            "AND column_name IN ('is_active','index_status') "
            "ORDER BY column_name;"
        ),
        config=config,
        recorded_commands=cmds,
        tuples_only=True,
    )
    return ai_procs, ai_schema_proc, None


def run_migrations(config: StagingConfig) -> StageResult:
    """Verify 2x idempotent migrations for KBO_playwright, bega_AI, and bega_backend."""
    cmds: list[str] = []
    if not config.dry_run:
        if blocked := _blocked_missing_dsns(
            "migrations",
            [
                ("STAGING_MAIN_SQLALCHEMY_DSN", config.main_sqlalchemy_dsn),
                ("STAGING_RAG_CLI_DSN", config.rag_cli_dsn),
            ],
        ):
            return blocked

    clean_main_sqla_dsn, main_sqla_pw = split_dsn_password(config.main_sqlalchemy_dsn)
    sqla_env = _pg_env_overrides(main_sqla_pw, {"DATABASE_URL": clean_main_sqla_dsn})
    procs: list[subprocess.CompletedProcess[str]] = []
    for extra in ([], [], ["--check"]):
        procs.append(
            _run_cmd(
                [
                    config.python_executable,
                    "-m",
                    "src.cli.apply_postgres_migrations",
                    "--url",
                    clean_main_sqla_dsn,
                    *extra,
                ],
                config=config,
                recorded_commands=cmds,
                env_overrides=sqla_env,
            )
        )

    ai_procs, ai_schema_proc, ai_blocked = _run_bega_ai_migrations(config, cmds)
    if ai_blocked is not None:
        return ai_blocked
    procs.extend(ai_procs)

    if config.bega_backend_dir is not None:
        procs.append(
            _run_cmd(
                ["./gradlew", "migrationSafetyCheck", "-Dwebp.strict=false"],
                config=config,
                recorded_commands=cmds,
                cwd=config.bega_backend_dir,
            )
        )

    if config.dry_run:
        return StageResult("migrations", "DRY_RUN", "Idempotent migration verification plan validated", cmds)

    all_procs = [*procs, ai_schema_proc] if ai_schema_proc is not None else procs
    failures = [p for p in all_procs if p.returncode != 0]
    if failures:
        return StageResult(
            "migrations",
            "FAIL",
            "Migration or schema check failed",
            cmds,
            {"stderr": _format_failure_stderr(failures, config)},
        )
    if column_failure := _verify_bega_ai_columns(ai_schema_proc, cmds):
        return column_failure
    return StageResult("migrations", "PASS", "All configured migration chains applied and verified idempotently", cmds)


def run_crawl_idempotency(config: StagingConfig) -> StageResult:
    """Run daily crawl twice and verify zero row-count drift plus integrity/quality gates."""
    cmds: list[str] = []
    if not config.dry_run:
        if blocked := _blocked_missing_bins("crawl-idempotency", ("psql",)):
            return blocked
        if blocked := _blocked_missing_dsns(
            "crawl-idempotency",
            [
                ("STAGING_MAIN_SQLALCHEMY_DSN", config.main_sqlalchemy_dsn),
                ("STAGING_MAIN_CLI_DSN", config.main_cli_dsn),
            ],
        ):
            return blocked

    iso_date = _format_iso_date(config.target_date)
    count_sql = (
        f"SELECT 'game', COUNT(*) FROM game WHERE game_date = DATE '{iso_date}' "
        "UNION ALL "
        f"SELECT 'batting', COUNT(*) FROM game_batting_stats gbs JOIN game g ON g.game_id = gbs.game_id WHERE g.game_date = DATE '{iso_date}' "
        "UNION ALL "
        f"SELECT 'pitching', COUNT(*) FROM game_pitching_stats gps JOIN game g ON g.game_id = gps.game_id WHERE g.game_date = DATE '{iso_date}' "
        "ORDER BY 1;"
    )

    run1 = _run_cmd(
        [
            config.python_executable,
            "-m",
            "src.cli.run_daily_update",
            "--date",
            config.target_date,
            "--headless",
            "--summary-dir",
            str(config.backup_dir / "daily_run_1"),
        ],
        config=config,
        recorded_commands=cmds,
        env_overrides={"DATABASE_URL": config.main_sqlalchemy_dsn},
    )
    c1 = _run_psql(config.main_cli_dsn, count_sql, config=config, recorded_commands=cmds, tuples_only=True)
    run2 = _run_cmd(
        [
            config.python_executable,
            "-m",
            "src.cli.run_daily_update",
            "--date",
            config.target_date,
            "--headless",
            "--summary-dir",
            str(config.backup_dir / "daily_run_2"),
        ],
        config=config,
        recorded_commands=cmds,
        env_overrides={"DATABASE_URL": config.main_sqlalchemy_dsn},
    )
    c2 = _run_psql(config.main_cli_dsn, count_sql, config=config, recorded_commands=cmds, tuples_only=True)
    integrity = _run_cmd(
        [config.python_executable, "-m", "src.cli.data_integrity_checker", "--date", config.target_date, "--json"],
        config=config,
        recorded_commands=cmds,
        env_overrides={"DATABASE_URL": config.main_sqlalchemy_dsn},
    )
    quality = _run_cmd(
        [config.python_executable, "-m", "src.cli.quality_gate_check", "--year", str(config.target_year), "--json"],
        config=config,
        recorded_commands=cmds,
        env_overrides={"DATABASE_URL": config.main_sqlalchemy_dsn},
    )
    if config.dry_run:
        return StageResult("crawl-idempotency", "DRY_RUN", "2x crawl idempotency and quality gate plan validated", cmds)

    failures = [p for p in (run1, c1, run2, c2, integrity, quality) if p.returncode != 0]
    if failures:
        return StageResult(
            "crawl-idempotency",
            "FAIL",
            "Crawl or post-crawl quality gate failed",
            cmds,
            {"stderr": _format_failure_stderr(failures, config)},
        )
    diff = diff_manifests(c1.stdout, c2.stdout)
    if diff:
        return StageResult(
            "crawl-idempotency",
            "FAIL",
            "Duplicate crawl run changed row counts",
            cmds,
            {"diff": diff},
        )
    return StageResult("crawl-idempotency", "PASS", "2x crawl idempotency, integrity, and quality gates passed", cmds)


def run_rag_audit(config: StagingConfig) -> StageResult:
    """Run read-only orphan chunk audit, RAG index audit, and lifecycle state aggregation."""
    cmds: list[str] = []
    if not config.dry_run:
        if blocked := _blocked_missing_bins("rag-audit", ("psql",)):
            return blocked
        if blocked := _blocked_missing_dsns(
            "rag-audit",
            [
                ("STAGING_MAIN_SQLALCHEMY_DSN", config.main_sqlalchemy_dsn),
                ("STAGING_RAG_SQLALCHEMY_DSN", config.rag_sqlalchemy_dsn),
                ("STAGING_RAG_CLI_DSN", config.rag_cli_dsn),
            ],
        ):
            return blocked

    env_map = {
        "DATABASE_URL": config.main_sqlalchemy_dsn,
        "RAG_DATABASE_URL": config.rag_sqlalchemy_dsn,
    }
    orphan_proc = _run_cmd(
        [config.python_executable, "-m", "scripts.maintenance.purge_orphan_rag_chunks"],
        config=config,
        recorded_commands=cmds,
        env_overrides=env_map,
    )
    audit_proc = _run_cmd(
        [
            config.python_executable,
            "-m",
            "src.cli.audit_rag_index",
            "--json",
            "--require-complete",
            "--require-nonempty",
        ],
        config=config,
        recorded_commands=cmds,
        env_overrides=env_map,
    )
    dist_proc = _run_psql(
        config.rag_cli_dsn,
        (
            "SELECT COALESCE(index_status, 'NULL'), COALESCE(is_active::text, 'NULL'), COUNT(*) "
            "FROM rag_chunks GROUP BY 1, 2 ORDER BY 1, 2;"
        ),
        config=config,
        recorded_commands=cmds,
        tuples_only=True,
    )
    if config.dry_run:
        return StageResult("rag-audit", "DRY_RUN", "Read-only RAG audit plan validated", cmds)

    failures = [p for p in (orphan_proc, audit_proc, dist_proc) if p.returncode != 0]
    if failures:
        return StageResult(
            "rag-audit",
            "FAIL",
            "RAG audit checks failed",
            cmds,
            {"stderr": _format_failure_stderr(failures, config)},
        )
    return StageResult(
        "rag-audit",
        "PASS",
        "Orphan dry-run, sparse/vector audit, and lifecycle distribution passed",
        cmds,
        {"lifecycle_distribution": dist_proc.stdout.splitlines()},
    )


def _extract_games_list(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("games", "data", "content"):
            val = payload.get(key)
            if isinstance(val, list):
                return [item for item in val if isinstance(item, dict)]
    return []


def _verify_unresolved_games(games: list[dict[str, Any]]) -> str | None:
    unresolved = [g for g in games if g.get("gameStatus") == "UNRESOLVED_MISSING"]
    if not unresolved:
        return "No game with gameStatus == 'UNRESOLVED_MISSING' returned on unresolved_date"
    for item in unresolved:
        if item.get("gameStatusKr") != "결과 확인 중":
            return f"Expected gameStatusKr='결과 확인 중', got {item.get('gameStatusKr')!r}"
        if item.get("homeScore") is not None or item.get("awayScore") is not None:
            return "UNRESOLVED_MISSING game leaked non-null homeScore/awayScore"
    return None


def _check_service_endpoint(name: str, url: str, cmds: list[str]) -> StageResult | None:
    try:
        status, payload = fetch_json(url, expect_json=False) if name == "frontend_health" else fetch_json(url)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError) as exc:
        logger.warning("service-contract probe failed: %s (%s): %s", name, url, exc)
        return StageResult("service-contracts", "FAIL", f"{name} request failed: {exc}", cmds)
    if status != 200:
        return StageResult("service-contracts", "FAIL", f"{name} returned HTTP {status}", cmds)
    if name == "backend_health" and isinstance(payload, dict) and payload.get("status") != "UP":
        return StageResult("service-contracts", "FAIL", f"backend_health status={payload.get('status')!r}", cmds)
    if name == "backend_unresolved":
        err = _verify_unresolved_games(_extract_games_list(payload))
        if err:
            return StageResult("service-contracts", "FAIL", err, cmds)
    return None


def run_service_contracts(config: StagingConfig) -> StageResult:
    """Verify Backend, AI, Frontend health and canonical gameStatus contracts."""
    cmds: list[str] = []
    if not config.dry_run and (not config.backend_url or not config.ai_url or not config.frontend_url):
        return StageResult(
            "service-contracts",
            "BLOCKED",
            "Staging backend, AI, or frontend URL is not configured",
        )

    iso_date = _format_iso_date(config.target_date)
    b_base = config.backend_url.rstrip("/")
    a_base = config.ai_url.rstrip("/")
    f_base = config.frontend_url.rstrip("/")
    checks = [
        ("backend_health", f"{b_base}/actuator/health/readiness"),
        ("backend_home_games", f"{b_base}/api/kbo/schedule?date={iso_date}"),
        ("backend_rankings", f"{b_base}/api/kbo/rankings/{config.target_year}"),
        ("ai_health", f"{a_base}/health"),
        ("ai_ready", f"{a_base}/ready"),
        ("frontend_health", f"{f_base}/health"),
    ]
    if config.unresolved_date:
        checks.append(
            ("backend_unresolved", f"{b_base}/api/kbo/schedule?date={_format_iso_date(config.unresolved_date)}")
        )

    cmds.extend([f"GET {url}" for _, url in checks])
    if config.dry_run:
        return StageResult("service-contracts", "DRY_RUN", "Service contract HTTP probe plan validated", cmds)

    for name, url in checks:
        if failed := _check_service_endpoint(name, url, cmds):
            return failed

    return StageResult("service-contracts", "PASS", "Backend, AI, Frontend health and contract checks passed", cmds)


def _admin_dsn_for_target(target_dsn: str, fallback_admin_dsn: str) -> str:
    if not target_dsn:
        return fallback_admin_dsn
    parsed_target = urlparse(target_dsn)
    parsed_fallback = urlparse(fallback_admin_dsn)
    if (parsed_target.hostname, parsed_target.port) != (parsed_fallback.hostname, parsed_fallback.port):
        return urlunparse(parsed_target._replace(path="/postgres", query="", fragment=""))
    return fallback_admin_dsn


def _cleanup_restore_dbs(config: StagingConfig, cmds: list[str]) -> None:
    if not config.restore_admin_dsn:
        return
    main_admin = _admin_dsn_for_target(config.restore_main_dsn, config.restore_admin_dsn)
    rag_admin = _admin_dsn_for_target(config.restore_rag_dsn, config.restore_admin_dsn)
    _run_psql(
        main_admin,
        f"DROP DATABASE IF EXISTS {RESTORE_MAIN_DB_NAME};",
        config=config,
        recorded_commands=cmds,
    )
    _run_psql(
        rag_admin,
        f"DROP DATABASE IF EXISTS {RESTORE_RAG_DB_NAME};",
        config=config,
        recorded_commands=cmds,
    )


def _prepare_restore_dbs(config: StagingConfig, cmds: list[str]) -> list[subprocess.CompletedProcess[str]]:
    main_admin = _admin_dsn_for_target(config.restore_main_dsn, config.restore_admin_dsn)
    rag_admin = _admin_dsn_for_target(config.restore_rag_dsn, config.restore_admin_dsn)
    return [
        _run_psql(
            main_admin,
            f"DROP DATABASE IF EXISTS {RESTORE_MAIN_DB_NAME};",
            config=config,
            recorded_commands=cmds,
        ),
        _run_psql(
            rag_admin,
            f"DROP DATABASE IF EXISTS {RESTORE_RAG_DB_NAME};",
            config=config,
            recorded_commands=cmds,
        ),
        _run_psql(main_admin, f"CREATE DATABASE {RESTORE_MAIN_DB_NAME};", config=config, recorded_commands=cmds),
        _run_psql(rag_admin, f"CREATE DATABASE {RESTORE_RAG_DB_NAME};", config=config, recorded_commands=cmds),
        _run_psql(
            config.restore_main_dsn, "CREATE EXTENSION IF NOT EXISTS vector;", config=config, recorded_commands=cmds
        ),
        _run_psql(
            config.restore_rag_dsn, "CREATE EXTENSION IF NOT EXISTS vector;", config=config, recorded_commands=cmds
        ),
    ]


def _check_restore_prerequisites(
    config: StagingConfig, main_dump: Path, rag_dump: Path, cmds: list[str]
) -> StageResult | None:
    if blocked := _blocked_missing_bins("restore-drill", ("psql", "pg_restore")):
        return blocked
    if blocked := _blocked_missing_dsns(
        "restore-drill",
        [
            ("RESTORE_VERIFY_ADMIN_DSN", config.restore_admin_dsn),
            ("RESTORE_VERIFY_MAIN_DSN", config.restore_main_dsn),
            ("RESTORE_VERIFY_RAG_DSN", config.restore_rag_dsn),
        ],
    ):
        return blocked
    sums_path = config.backup_dir / "SHA256SUMS"
    if not sums_path.exists() or not main_dump.exists() or not rag_dump.exists():
        return StageResult("restore-drill", "FAIL", "Missing backup dumps or SHA256SUMS", cmds)
    mismatches = _verify_sha256_manifest(sums_path, config.backup_dir)
    if mismatches:
        return StageResult("restore-drill", "FAIL", "Backup SHA256SUMS mismatch", cmds, {"mismatches": mismatches})
    return None


def _execute_restore_and_diff(config: StagingConfig, main_dump: Path, rag_dump: Path, cmds: list[str]) -> StageResult:
    prep_procs = _prepare_restore_dbs(config, cmds)
    prep_failures = [p for p in prep_procs if p.returncode != 0]
    if prep_failures:
        return StageResult(
            "restore-drill",
            "FAIL",
            "Failed creating isolated restore verify databases",
            cmds,
            {"stderr": _format_failure_stderr(prep_failures, config)},
        )

    rmain = _run_pg_restore(config.restore_main_dsn, main_dump, config=config, recorded_commands=cmds)
    rrag = _run_pg_restore(config.restore_rag_dsn, rag_dump, config=config, recorded_commands=cmds)
    if rmain.returncode != 0 or rrag.returncode != 0:
        return StageResult(
            "restore-drill",
            "FAIL",
            "pg_restore failed on isolated verify DB",
            cmds,
            {
                "main_rc": rmain.returncode,
                "rag_rc": rrag.returncode,
                "main_stderr": sanitize_stderr_text(rmain.stderr or "", config),
                "rag_stderr": sanitize_stderr_text(rrag.stderr or "", config),
            },
        )

    m_after = _run_psql(
        config.restore_main_dsn, MAIN_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True
    )
    r_after = _run_psql(
        config.restore_rag_dsn, RAG_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True
    )
    if m_after.returncode != 0 or r_after.returncode != 0:
        return StageResult("restore-drill", "FAIL", "Failed reading restored DB manifests", cmds)

    main_diff = diff_manifests(
        (config.backup_dir / "main_pre_manifest.txt").read_text(encoding="utf-8"), m_after.stdout
    )
    rag_diff = diff_manifests((config.backup_dir / "rag_pre_manifest.txt").read_text(encoding="utf-8"), r_after.stdout)
    if main_diff or rag_diff:
        return StageResult(
            "restore-drill",
            "FAIL",
            "Restored manifest differs from pre-mutation baseline",
            cmds,
            {"main_diff": main_diff, "rag_diff": rag_diff},
        )
    return StageResult(
        "restore-drill", "PASS", "Isolated Main + RAG restore matched pre-backup manifests (0 diff)", cmds
    )


def run_restore_drill(config: StagingConfig) -> StageResult:
    """Restore Main + RAG backups into isolated DBs, diff manifests, and always clean up."""
    cmds: list[str] = []
    main_dump = config.backup_dir / "bega_staging.dump"
    rag_dump = config.backup_dir / "kbo_rag_staging.dump"

    if config.dry_run:
        _prepare_restore_dbs(config, cmds)
        _run_pg_restore(config.restore_main_dsn, main_dump, config=config, recorded_commands=cmds)
        _run_pg_restore(config.restore_rag_dsn, rag_dump, config=config, recorded_commands=cmds)
        _run_psql(config.restore_main_dsn, MAIN_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True)
        _run_psql(config.restore_rag_dsn, RAG_MANIFEST_SQL, config=config, recorded_commands=cmds, tuples_only=True)
        _cleanup_restore_dbs(config, cmds)
        return StageResult("restore-drill", "DRY_RUN", "Synchronized isolated restore drill plan validated", cmds)

    if failed := _check_restore_prerequisites(config, main_dump, rag_dump, cmds):
        return failed

    try:
        return _execute_restore_and_diff(config, main_dump, rag_dump, cmds)
    finally:
        _cleanup_restore_dbs(config, cmds)


STAGE_RUNNERS = {
    "preflight": run_preflight,
    "backup": run_backup,
    "migrations": run_migrations,
    "crawl-idempotency": run_crawl_idempotency,
    "rag-audit": run_rag_audit,
    "service-contracts": run_service_contracts,
    "restore-drill": run_restore_drill,
}


def run_verification(config: StagingConfig, stages: list[str]) -> dict[str, Any]:
    """Execute selected Phase 7 staging stages and build the structured report payload."""
    ensure_valid_staging_config(config)
    results = [STAGE_RUNNERS[stage](config) for stage in stages]
    verdict = compute_release_verdict(results, dry_run=config.dry_run)
    return {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "environment": config.environment,
        "target_date": config.target_date,
        "target_year": config.target_year,
        "dry_run": config.dry_run,
        "verdict": verdict,
        "targets": {
            "main_sqlalchemy_dsn": sanitize_database_url(config.main_sqlalchemy_dsn),
            "rag_sqlalchemy_dsn": sanitize_database_url(config.rag_sqlalchemy_dsn),
            "main_cli_dsn": sanitize_database_url(config.main_cli_dsn),
            "rag_cli_dsn": sanitize_database_url(config.rag_cli_dsn),
            "restore_admin_dsn": sanitize_database_url(config.restore_admin_dsn),
            "backend_url": config.backend_url,
            "ai_url": config.ai_url,
            "frontend_url": config.frontend_url,
        },
        "stages": [asdict(item) for item in results],
    }


def _exit_code_for_verdict(verdict: str) -> int:
    if verdict in {"GO", "DRY_RUN"}:
        return EXIT_OK
    if verdict == "BLOCKED":
        return EXIT_BLOCKED
    return EXIT_FAIL


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Automated Phase 7 isolated staging verification and synchronized recovery drill runner."
    )
    parser.add_argument("--all", action="store_true", help="Run all Phase 7 stages in sequence.")
    parser.add_argument(
        "--stages",
        nargs="+",
        choices=ALL_STAGES,
        help="Subset of stages to execute.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate config and print sanitized command plans without executing external side effects.",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON report to stdout.")
    parser.add_argument("--report-out", type=Path, help="Optional file path to write JSON report.")
    parser.add_argument("--environment", default=os.environ.get("ENVIRONMENT", "staging"))
    parser.add_argument("--target-date", default=os.environ.get("TARGET_DATE", "20260415"))
    parser.add_argument("--target-year", type=int, default=int(os.environ.get("TARGET_YEAR", "2026")))
    parser.add_argument("--unresolved-date", default=os.environ.get("UNRESOLVED_TEST_DATE"))
    parser.add_argument("--backup-dir", type=Path, default=Path(os.environ.get("BACKUP_DIR", "logs/phase7_staging")))
    parser.add_argument("--main-sqlalchemy-dsn", default=os.environ.get("STAGING_MAIN_SQLALCHEMY_DSN", ""))
    parser.add_argument("--rag-sqlalchemy-dsn", default=os.environ.get("STAGING_RAG_SQLALCHEMY_DSN", ""))
    parser.add_argument("--main-cli-dsn", default=os.environ.get("STAGING_MAIN_CLI_DSN", ""))
    parser.add_argument("--rag-cli-dsn", default=os.environ.get("STAGING_RAG_CLI_DSN", ""))
    parser.add_argument("--restore-admin-dsn", default=os.environ.get("RESTORE_VERIFY_ADMIN_DSN", ""))
    parser.add_argument("--restore-main-dsn", default=os.environ.get("RESTORE_VERIFY_MAIN_DSN", ""))
    parser.add_argument("--restore-rag-dsn", default=os.environ.get("RESTORE_VERIFY_RAG_DSN", ""))
    parser.add_argument("--backend-url", default=os.environ.get("STAGING_BACKEND_URL", ""))
    parser.add_argument("--ai-url", default=os.environ.get("STAGING_AI_URL", ""))
    parser.add_argument("--frontend-url", default=os.environ.get("STAGING_FRONTEND_URL", ""))
    parser.add_argument("--bega-ai-dir", type=Path, default=None)
    parser.add_argument("--bega-backend-dir", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning structured exit codes (0=GO/DRY_RUN, 1=NO-GO, 2=GUARD, 3=BLOCKED)."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    stages = list(ALL_STAGES) if args.all or not args.stages else list(args.stages)

    config = StagingConfig(
        environment=args.environment,
        target_date=args.target_date,
        target_year=args.target_year,
        backup_dir=args.backup_dir,
        main_sqlalchemy_dsn=args.main_sqlalchemy_dsn,
        rag_sqlalchemy_dsn=args.rag_sqlalchemy_dsn,
        main_cli_dsn=args.main_cli_dsn,
        rag_cli_dsn=args.rag_cli_dsn,
        restore_admin_dsn=args.restore_admin_dsn,
        restore_main_dsn=args.restore_main_dsn,
        restore_rag_dsn=args.restore_rag_dsn,
        backend_url=args.backend_url,
        ai_url=args.ai_url,
        frontend_url=args.frontend_url,
        bega_ai_dir=args.bega_ai_dir,
        bega_backend_dir=args.bega_backend_dir,
        unresolved_date=args.unresolved_date,
        dry_run=args.dry_run,
    )

    try:
        report = run_verification(config, stages)
    except StagingGuardError as exc:
        sys.stderr.write(f"Staging guardrail rejected configuration: {exc}\n")
        return EXIT_INVALID

    serialized = json.dumps(report, ensure_ascii=False, indent=2)
    report_target = args.report_out
    if report_target is None and not config.dry_run:
        config.backup_dir.mkdir(parents=True, exist_ok=True)
        report_target = config.backup_dir / "phase7_verification_report.json"
    if report_target is not None:
        report_target.parent.mkdir(parents=True, exist_ok=True)
        report_target.write_text(serialized + "\n", encoding="utf-8")

    if args.json:
        sys.stdout.write(serialized + "\n")
    else:
        sys.stdout.write(f"Phase 7 Verdict: {report['verdict']}\n")
        for item in report["stages"]:
            sys.stdout.write(f"- {item['stage']}: {item['status']} — {item['summary']}\n")

    return _exit_code_for_verdict(str(report["verdict"]))


if __name__ == "__main__":
    raise SystemExit(main())
