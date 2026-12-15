# Phase 7 Isolated Staging Execution Runbook

> [!CAUTION]
> **운영 DB(`bega_prod`, `kbo_rag`) 및 `ENVIRONMENT=production` 환경에서는 본 절차를 절대 실행하지 마십시오.**
> 본 런북은 [`docker-compose.staging.yml`](../../docker-compose.staging.yml)과
> [`scripts/verification/phase7_staging_verify.py`](../../scripts/verification/phase7_staging_verify.py)를 이용해
> 운영과 완전히 격리된 스테이징 환경에서 Phase 7 통합 검증 및 동기화 복구 리허설을 실행하는 표준 절차입니다.

---

## 1. 사전 준비 (Prerequisites)

- Docker Engine + Docker Compose v2 (`docker compose`)
- PostgreSQL 16 클라이언트 도구 (`psql`, `pg_dump`, `pg_restore`)
- `KBO_playwright` Python 3.14 가상환경 (`./venv/bin/python`)
- 선택 사항: 형제 저장소 로컬 체크아웃 (`../KBO_platform/bega_backend/BEGA_PROJECT`, `../KBO_platform/bega_AI`, `../KBO_platform/bega_frontend`)

---

## 2. 스테이징 환경 파일 준비

`docker/staging.env.example`을 루트 `.env.staging` (`.gitignore` 대상)으로 복사한 뒤, 모든 플레이스홀더(`replace-with-...`)를 스테이징 전용 임의 값으로 교체합니다.

```bash
cp docker/staging.env.example .env.staging
# 편집기에서 STAGING_DB_PASSWORD, STAGING_AI_INTERNAL_TOKEN, STAGING_JWT_SECRET 및 DSN 내 비밀번호를 동일 값으로 교체
```

> [!IMPORTANT]
> - `STAGING_MAIN_SQLALCHEMY_DSN` / `STAGING_RAG_SQLALCHEMY_DSN`에는 `keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5`가 반드시 포함되어야 합니다.
> - `STAGING_*_CLI_DSN` 및 `RESTORE_VERIFY_*_DSN`에는 `+psycopg` 접두사 없이 `postgresql://...`만 사용하십시오.
> - `phase7_staging_verify.py`는 `ENVIRONMENT=production`, `bega_prod`, `kbo_rag`, keepalive 누락, `+psycopg`가 포함된 CLI DSN을 감지하면 종료 코드 `2`로 즉시 실행을 거부합니다.

---

## 3. 격리 스테이징 스택 기동

```bash
# 1) DB(PostgreSQL 16 + pgvector) + Redis + Browserless 인프라만 먼저 기동
docker compose -f docker-compose.staging.yml --env-file .env.staging up -d

# 2) PG16 + pgvector extension 및 Backend / AI / Frontend 앱까지 전체 기동
docker compose -f docker-compose.staging.yml --env-file .env.staging --profile apps up -d
```

헬스 확인:

```bash
docker compose -f docker-compose.staging.yml --env-file .env.staging ps
```

---

## 4. Phase 7 검증 실행 (Dry-Run → Live → 증적 확인)

먼저 `.env.staging` 변수를 현재 셸에 내보낸 뒤, 반드시 **Dry-Run**으로 대상 DSN·명령 계획을 먼저 확인합니다.

```bash
set -a
source .env.staging
set +a

# 1) Dry-Run: 외부 명령·DB 변경 없이 계획 검증 및 비밀번호 마스킹 확인 (종료 코드 0, verdict=DRY_RUN)
./venv/bin/python -m scripts.verification.phase7_staging_verify --all --dry-run --json

# 2) Live 실행: preflight -> backup -> migrations -> crawl-idempotency -> rag-audit -> service-contracts -> restore-drill
./venv/bin/python -m scripts.verification.phase7_staging_verify \
  --all \
  --bega-ai-dir ../KBO_platform/bega_AI \
  --bega-backend-dir ../KBO_platform/bega_backend/BEGA_PROJECT \
  --json
```

> [!NOTE]
> CI 리허설 워크플로([`.github/workflows/phase7_staging_rehearsal.yml`](../../.github/workflows/phase7_staging_rehearsal.yml))는 `workflow_dispatch` 입력 `bega_ai_ref`(40자 전체 커밋 SHA, `KBO_platform`의 `bega_AI` 서브모듈 포인터와 동일하게 유지)를 검증한 뒤 `rkdansdlf/bega_AI`를 해당 SHA로 체크아웃·대조하고 `--bega-ai-dir bega_AI`로 실행하여 `bega_AI/scripts/migrate_ai_runtime_schema.sh`가 `rag_chunks` 런타임 컬럼(`is_active` 등)을 생성·검증하도록 위임합니다.

### 종료 코드 및 판정 기준

| 종료 코드 | `verdict` | 의미 |
| --- | --- | --- |
| `0` | `GO` / `DRY_RUN` | 전체 7개 스테이지 실측 통과 (또는 dry-run 계획 검증 완료) |
| `1` | `NO-GO` | 하나 이상의 검증 스테이지 실패 (`FAIL`) 또는 일부 스테이지만 실행됨 |
| `2` | - | 운영 가드레일 위반 (`ENVIRONMENT=production`, `bega_prod`/`kbo_rag` 등) |
| `3` | `BLOCKED` | 필수 호스트 바이너리(`psql`/`pg_dump`/`pg_restore`), DSN 또는 서비스 URL 누락 |

---

## 5. 정리 (Teardown)

검증 종료 후 격리 볼륨과 임시 리소스를 완전히 정리합니다.

```bash
docker compose -f docker-compose.staging.yml --env-file .env.staging --profile apps --profile tools down -v
```
