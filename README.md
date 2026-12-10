# KBO Playwright Crawler

Korean Baseball Organization (KBO) data collection system using Playwright, with CLI orchestration over a single `DATABASE_URL`.

## Architecture

Two-track data pipeline:
- **Core (src/)**: CLI entrypoints (`src/cli/`), Playwright crawlers (`src/crawlers/`), parsers, SQLAlchemy ORM models, and repositories (UPSERT).
- **Scripts (scripts/)**: Batch utilities for crawling, maintenance, verification, and historical backfill.

**Database**: `DATABASE_URL` is the one application database, and the dialect follows from that URL. The current deployment is PostgreSQL, reached over Tailscale. Oracle is still wired in and is not gone — `migrations/oracle/` remains the longest chain and `src/repositories/oracle_vector_search_repository.py` still carries the Oracle dense path — so treat it as a supported legacy target rather than removing it. The canonical dense column is `rag_chunks.embedding` (pgvector `Vector(1536)` on PostgreSQL, JSON on SQLite), and the Oracle dialect is refused there (`OracleEmbeddingColumnUnsupportedError`) because Oracle's physical `EMBEDDING` column is the legacy JSON one; renaming the Oracle chain is the follow-up that restores that path. SQLite is used for local tests and scratch data; never point a production write at it. All save logic uses **UPSERT** for idempotency.

## Quick Start

Requires **Python 3.14+**.

```bash
python3 -m venv venv && source venv/bin/activate
# PostgreSQL development environment (includes psycopg 3 + pgvector + dev tools)
pip3 install -e ".[dev,postgres]"
# Or install exact locked dependencies with uv (recommended):
# UV_PROJECT_ENVIRONMENT=venv uv sync --frozen --all-extras
playwright install chromium
cp env.example .env
# Edit .env (set DATABASE_URL for PostgreSQL, or keep SQLite for local dev), then:
python3 -c "from src.db.engine import init_db; init_db()"
```

## CLI Commands

All operational commands use `python3 -m src.cli.*`. See [`AGENTS.md`](AGENTS.md) for the full reference.

```bash
# Daily postgame orchestration
python3 -m src.cli.run_daily_update --date 20251015

# Manual game detail collection
python3 -m src.cli.collect_games --year 2025 --month 10

# Schedule crawl
python3 -m src.cli.crawl_schedule --year 2025 --month 10

# Futures League stats
python3 -m src.cli.crawl_futures --season 2025 --concurrency 3

# Schema migrations for whichever database DATABASE_URL points at
python3 -m src.cli.apply_postgres_migrations
python3 -m src.cli.apply_oracle_migrations
python3 -m src.cli.sync_sqlite_to_oci \
  --source-url "sqlite:///./data/kbo_dev.db" \
  --target-url "$DATABASE_URL" --dry-run

# Quality gates
python3 -m src.cli.quality_gate_check --year 2025
python3 -m src.cli.monthly_unified_audit --year 2025

# Index local Markdown sources in Oracle AI Vector Search
python3 -m src.cli.build_rag_index --source markdown_docs
python3 -m src.cli.build_rag_index --source kbo_definitions
python3 -m src.cli.build_rag_index --source kbo_regulations
```

## Scheduler (Windows server)

The crawler scheduler (`scripts/scheduler.py`, APScheduler) runs as a long-lived process on the **Windows server**, the same host as the PostgreSQL database. It is registered in Windows Task Scheduler. Full procedure (run, restart, logs, Task Scheduler registration): **[`Docs/runbooks/WINDOWS_SCHEDULER.md`](Docs/runbooks/WINDOWS_SCHEDULER.md)**.

```powershell
cd "<project path>"
# Foreground run for checks (Ctrl+C stops it gracefully)
& "<venv python.exe>" scripts\scheduler.py --no-startup-run

# Restart the registered task after adding jobs or updating code
Stop-ScheduledTask  -TaskName "<task name>"
Start-ScheduledTask -TaskName "<task name>"

# Main log (rotating, 10 MB x 5). Relative to the working directory, so the task's "Start in" must be the project root.
Get-Content .\logs\scheduler.log -Tail 50
```

- Only one scheduler may run against the database. A second process exits on the PID guard (`data\locks\scheduler.pid`).
- The old macOS launchd setup (`scripts/launchd/`, `scripts/install_scheduler_launchd.sh`, `scripts/restore_scheduler_launchd.sh`, `logs/scheduler.launchd.*.log`) is **no longer used**. It is described only as the previous setup ("이전 방식") in the runbook. Do not re-enable it alongside the Windows task.
- Database outages on the Windows host: [`Docs/runbooks/WINDOWS_DB_HOST_RECOVERY.md`](Docs/runbooks/WINDOWS_DB_HOST_RECOVERY.md).

## CI/CD Pipeline

20 GitHub Actions workflows under `.github/workflows/`:

| Workflow | Trigger | Purpose |
|---|---|---|
| `daily_kbo_sync.yml` | Manual / reviewed schedule | Postgame finalize, quality report, advanced Oracle processing |
| `backfill.yml` | Manual / reviewed schedule | 6 matrix jobs: missed crawls, stats, SH/SF, advanced stats, player IDs, roster |
| `daily_preview.yml` | Manual / reviewed schedule | Pregame preview + live data refresh |
| `weekly_maintenance.yml` | Manual / reviewed schedule | Futures profiles, player enrichment |
| `full_recalculation.yml` | Manual | Full season stat recalculation |
| `kbo_automation.yml` | Manual | 8-phase: pregame, live, finalize, freshness, quality, gap, backfill, recalc |
| `test_suite.yml` | CI on push | Ruff lint + pytest (3.14) |
| `agent_harness.yml` | Push/PR on Harness paths, manual | Harness gate + execution gate (`tools/agent_harness/**`, `tests/agent_harness/**`, `.agent-harness/**`) |
| `docker_build_check.yml` | PR on Dockerfile, manual | Build runtime image without pushing (push-only pipeline is `docker_build.yml`) |
| `periodic_extras.yml` | Manual / reviewed schedule | Periodic data sync |
| `kbo_smart_polling.yml` | Manual / reviewed schedule | Game-finish polling and daily update |
| `text_relay_docker.yml` | Schedule + manual | Text relay Docker job |
| `pitcher_backfill.yml` | Manual (cron commented out) | Live pitcher stat backfill during game hours |
| `backfill_season_team_codes.yml` | Manual | Futures season team-code repair |
| `db_availability_watchdog.yml` | Every 30 min + manual | Host-independent PostgreSQL watchdog; transition-only alerts (first failure / recovery) |
| `live_db_verification.yml` | Weekly Mon 04:00 KST + manual | Read-only live acceptance against PostgreSQL (`LIVE_DB_READONLY_URL`) |
| `oci_connection_probe.yml` | Manual | Legacy Oracle ADB read-only connection probe |
| `security_audit.yml` | Scheduled + manual | Dependency security audit |
| `docker_build.yml` | Manual / push | Container build and publish |
| `phase7_staging_rehearsal.yml` | Manual (`workflow_dispatch`) | Ephemeral PG16 + pgvector Phase 7 staging rehearsal (preflight, migrations, backup, restore-drill) |

See [`AGENTS.md`](AGENTS.md) for required secrets and composite actions.

## Project Structure

```
KBO_playwright/
├── src/
│   ├── cli/               # CLI entrypoints (65+ commands)
│   ├── crawlers/          # Playwright crawlers (game, player, schedule, etc.)
│   ├── db/                # Engine, session management
│   ├── models/            # 40 ORM model files (game, player, team, etc.)
│   ├── parsers/           # HTML/JSON parsing
│   ├── repositories/      # UPSERT-based data storage
│   ├── services/          # Business logic (matchup, P0 readiness, etc.)
│   ├── sync/              # SQLite to Oracle initial-load utilities
│   ├── aggregators/       # Season stats, rankings, standings computation
│   └── validators/        # Quality gate checks
├── scripts/
│   ├── archived/          # Legacy/unreferenced scripts (preserved for history)
│   ├── crawling/          # Historical batch crawling
│   ├── verification/      # Data quality verification
│   ├── legacy/maintenance/# Active maintenance utilities
│   └── scheduler.py       # Scheduler entrypoint (runs on the Windows server)
├── .github/
│   ├── workflows/         # 14 CI/CD workflow files
│   └── actions/           # 3 composite actions (python-env, kbo-job-setup, notify)
├── tests/                 # Pytest suite (1400+ tests)
│   ├── factories/         # Model factory helpers (DB + model builders)
│   └── fixtures/          # Static test data (HTML, JSON)
├── migrations/            # Schema migrations (Oracle + SQLite + PostgreSQL/pgvector)
├── Docs/                  # Runbooks, URL references, schemas
├── data/                  # SQLite database location
└── logs/                  # Runtime logs and reports
```

## Rate Limiting & Compliance

- Centralized `AsyncThrottle` with configurable delay + random jitter
- User-Agent rotation and Playwright stealth injection
- `robots.txt` compliance checks

Configure via `.env`:
| Variable | Default | Description |
|---|---|---|
| `KBO_REQUEST_DELAY_MIN` | `1.5` | Base delay between requests (seconds) |
| `KBO_REQUEST_JITTER` | `0.3` | Random variance |
| `KBO_UA_ROTATION` | `true` | Auto User-Agent rotation |

## Documentation

- **[AGENTS.md](AGENTS.md)**: Full command reference, CI/CD secrets, workflow docs
- **[Docs/](Docs/)**: Runbooks, URL patterns, limitations
- **[Docs/runbooks/WINDOWS_SCHEDULER.md](Docs/runbooks/WINDOWS_SCHEDULER.md)**: Scheduler operations on the Windows server
- **[Docs/references/COMMAND_REFERENCE.md](Docs/references/COMMAND_REFERENCE.md)**: CLI command guide
- **[Docs/references/PIPELINE_QUALITY_MAP.md](Docs/references/PIPELINE_QUALITY_MAP.md)**: Current code-level map of the crawl → save → quality-gate pipeline
- **[Docs/schema/](Docs/schema/)**: Database schema documentation
- **[tests/factories/](tests/factories/)**: Model factory helpers for test development

## License

This project is for educational and research purposes. Please respect KBO's terms of service.
