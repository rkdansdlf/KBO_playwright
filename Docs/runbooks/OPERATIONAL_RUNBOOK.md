# KBO Data Platform - Operational Runbook

Last updated: 2026-08-17
Release Milestone: `CORE_IMPLEMENTATION_COMPLETE`

---

## 1. Core Runtime Architecture & Pipeline Wiring

시스템은 4대 실시간/자동화 런타임 와이어링 컴포넌트로 구동됩니다:

1. **Multi-Source Reconciler (`AutoHealer`)**:
   - `src.cli.auto_healer` 실행 시 `_reconcile_and_audit()`가 불일치 레코드를 교정하고 `correction_audit_trail` 테이블에 변경 이력을 영구 기록합니다.
2. **Adaptive Polling Engine (`LiveCrawler`)**:
   - `src.cli.live_crawler` 실행 시 경기 상황(이닝, 점수 차, 주자 상황)에 따라 5초~60초 동적 주기를 계산하여 호출합니다.
3. **PBP Realtime Event Stream (`PBPCrawler`)**:
   - `src.crawlers.pbp_crawler`가 KBO 문자중계 이벤트를 파싱할 때 `LivePbpEventStream`을 통해 실시간 메모리 브로드캐스트를 수행합니다.
4. **Selector Drift Sentinel (`Scheduler`)**:
   - `scripts/scheduler.py`의 `selector_drift_sentinel_job`이 매일 05:40 KST에 주요 5개 KBO 페이지 셀렉터를 카나리 점검합니다.

---

## 2. Data Integrity & Quarantine Operations

### 1) 격리 데이터 조회
무결성 위반 레코드는 삭제되지 않고 `quarantined_records` 테이블에 격리됩니다.
```bash
python3 -c "
import sqlite3
conn = sqlite3.connect('data/kbo_dev.db')
c = conn.cursor()
c.execute('SELECT quarantine_id, record_table, violation_rule, violation_reason, quarantined_at FROM quarantined_records')
for r in c.fetchall(): print(r)
"
```

### 2) 격리 데이터 복구 및 재처리
원천 데이터가 수정되거나 재크롤링된 후, 검증을 통과하면 자동으로 격리 해제(`resolved_at` 기록)됩니다.

---

## 3. Historical Lake Ingestion (1982-2000)

### 1) 공식 아카이브 데이터 인제스천
```bash
python3 -m src.cli.ingest_historical_archive \
  --file data/archives/kbo_1982.json \
  --manifest data/archives/kbo_1982.manifest.json \
  --season 1982 --dry-run --json
```

`scripts/converters/convert_kbo_archive_records.py`의 출력은
`synthetic_fixture`이며 공식 historical fact로 적재할 수 없다. 실제 archive
파일, 사용 승인, source URL, SHA-256 manifest를 확인한 뒤에만 `--dry-run`을
통과한 파일을 저장한다.

### 2) 역사 데이터 레이크 전 시즌 전수 감사
```bash
python3 -m src.cli.audit_historical_lake --start-year 1982 --end-year 2000
```

### 3) RAG 인덱스 역사 재인덱스 (프로덕션 갭 해소)

2026-08-23 reconciliation으로 확인된 프로덕션 갭(역사 game·standings 및
player-season identity)을 해소하는 절차. 계약 배경:
`Docs/references/RAG_RECONCILIATION.md`. **임베딩 비용이 발생하므로 dry-run →
샘플 시즌 → 나머지 순으로 단계 실행.** `--season`은 달력 연도(예: `1988`)이며,
빌더가 `kbo_seasons`의 정규시즌 ID를 조회한다. `198800`을 직접 전달하지 않는다.

역사 재색인의 1차 대상은 현재 원본이 존재하는 `games`, `standings`, `batting`,
`pitching`이다. `lineups`, `highlights`, `pbp`는 해당 역사 원본 행이 존재할 때만
추가한다. 2026-08-26 읽기 전용 사전 집계는 생성 14,299청크, 기존 동일 identity
3,409청크, 신규 10,890청크, 이전 stale identity 후보 2,021건이었다.

```bash
# 0) 비용 없는 1개 시즌 파이프라인 검증
RAG_TARGET_ENV=staging python3 -m src.cli.rag.build_rag_index \
  --source games --season 1982 --dry-run --embedding-mode deterministic
RAG_TARGET_ENV=staging python3 -m src.cli.rag.build_rag_index \
  --source batting --season 1982 --dry-run --embedding-mode deterministic
RAG_TARGET_ENV=staging python3 -m src.cli.rag.build_rag_index \
  --source pitching --season 1982 --dry-run --embedding-mode deterministic

# 1) 사전 집계 결과와 현재 target을 확인한 뒤, 승인된 provider로 샘플 비용만 확인
#    (OPENROUTER 임베딩 비용 및 production write gate 필요)
RAG_TARGET_ENV=staging RAG_INDEX_ALLOW_WRITE=1 \
  python3 -m src.cli.rag.build_rag_index --source games --season 1982 --limit 50 \
  --embedding-mode deterministic --dry-run

# 2) 승인된 sample apply를 별도 변경 티켓에서 수행한 뒤 reconcile로 확인
#    (이 문서에서는 production write 명령을 자동 실행하지 않는다)
python3 -m src.cli.rag.reconcile_rag_stores export --side primary \
  --out reports/rag_reconciliation/primary_1982.ndjson

# 3) 나머지 역사 대상 루프 (--skip-existing은 hash/version/vector 상태를 비교)
for y in $(seq 1982 2000); do
  for source in games standings batting pitching; do
    RAG_TARGET_ENV=staging RAG_INDEX_ALLOW_WRITE=1 \
      python3 -m src.cli.rag.build_rag_index --source "$source" --season "$y" \
      --skip-existing || break 2
  done
done

# read-only 후보 계획: vector endpoint가 없으면 UNKNOWN으로 표시하고 write하지 않음
python3 -m src.cli.rag.plan_rag_rebuild \
  --source players --vector-state unknown --json \
  --output reports/rag-rebuild-plan-players.json

# vector endpoint를 확인한 뒤에만 required 모드를 사용한다.
# python3 -m src.cli.rag.plan_rag_rebuild --source players \
#   --vector-state required --json --output reports/rag-rebuild-plan-players.json

# 4) 최종 검증: canonical Oracle audit와 source identity census
python3 -m src.cli.rag.audit_rag_index --require-nonempty --require-postings --json
python3 -m src.cli.rag.reconcile_rag_stores export --side primary \
  --out reports/rag_reconciliation/primary_after.ndjson

# 독립 pgvector endpoint가 실제 설정된 경우에만 staging export/compare 수행
python3 -m src.cli.rag.reconcile_rag_stores export --side staging \
  --out reports/rag_reconciliation/staging_after.ndjson
python3 -m src.cli.rag.reconcile_rag_stores compare \
  --left reports/rag_reconciliation/primary_after.ndjson \
  --right reports/rag_reconciliation/staging_after.ndjson \
  --fail-on-unexplained
```

롤백: 잘못 인덱싱한 시즌은 `tombstone_rag_chunks`로 무효화한다. 재색인 후
현재 원본에 없는 이전 identity는 stale 후보로 별도 manifest를 만들어 검토한 뒤
tombstone한다. `--skip-existing`은 원본 `content_hash`, 현재 `index_version`,
lifecycle, sparse/vector 임베딩 존재 여부를 비교하여 신규·변경·stale·누락
청크만 다시 임베딩한다. 정상 identity는 건너뛴다. 모델·청킹 fingerprint가
저장된 경우 값이 달라진 청크도 재임베딩 대상이다. fingerprint가 없는
legacy row는 보고만 하고 metadata write는 별도 승인 gate에서 수행한다.
player_season_*의 팀 코드 규약은 `Docs/references/RAG_IDENTITY_CONTRACT.md`의
현재 primary DB 저장값 원칙을 따른다.

### 4) RAG season_year 메타데이터 보정

역사 재색인 이후 구버전 경기 계열 청크가 `season_id` surrogate 값을
`season_year`에 보유할 수 있다. 다음 보정은 `source_row_id` 또는 source
metadata의 game ID에서 달력 연도를 도출하며 vector/content를 재생성하지
않는다.

```bash
python3 -m src.cli.rag.repair_season_year_metadata --dry-run --json
env RAG_TARGET_ENV=production RAG_INDEX_ALLOW_WRITE=1 RAG_INDEX_ALLOW_PRODUCTION_WRITE=1 \
  python3 -m src.cli.rag.repair_season_year_metadata --apply --json
python3 -m src.cli.rag.repair_season_year_metadata --dry-run --json
python3 -m src.cli.rag.audit_rag_index --require-nonempty --require-postings --json
```

2026-08-28 production verification: 174,241 rows scanned, 153,970 updated,
20,271 already correct, and zero remaining dry-run candidates. The detailed
validation record is `Docs/references/rag_production_validation_20260828.json`.

---

## 4. Live Database Acceptance & Oracle 레거시 진단

### 0) 주간 PostgreSQL live 검증 (read-only, 워크플로 `live_db_verification.yml`)
Oracle ADB는 2026-09-27부터 `DPY-6005`로 연결이 거부되며 phase-out 대상이다. 주간 live 검증은 운영 PostgreSQL(Tailscale `100.108.105.65`, `bega_prod` — 2026-11-20 호스트 이전, `WINDOWS_DB_HOST_RECOVERY.md` §18.1)을 **읽기 전용 역할**로 확인한다. 스크립트는 세션과 트랜잭션을 모두 읽기 전용으로 열고 커밋하지 않으며 마이그레이션·시드를 실행하지 않는다.

**Setup (1회, 운영자)**
1. Tailscale 관리 콘솔에서 `tag:ci`를 쓰는 OAuth 클라이언트를 만든다(scope: `auth_keys` write). ACL은 `tag:ci`가 `100.108.105.65:5432`에 닿도록 허용한다.
2. Windows 호스트 `돈통`(구 `ch806-08`)의 방화벽이 tailnet 대역에서 5432를 허용하는지 확인한다(`Docs/runbooks/WINDOWS_DB_HOST_RECOVERY.md`).
3. PostgreSQL에 읽기 전용 역할을 만든다. 쓰기 권한이 없어야 한다.
   ```sql
   CREATE ROLE kbo_ci_ro LOGIN PASSWORD '<생성한 비밀번호>';
   GRANT CONNECT ON DATABASE bega_prod TO kbo_ci_ro;
   GRANT pg_read_all_data TO kbo_ci_ro;
   ```
4. GitHub 저장소 secret을 등록한다: `TS_OAUTH_CLIENT_ID`, `TS_OAUTH_SECRET`, `LIVE_DB_READONLY_URL`(`postgresql+psycopg://kbo_ci_ro:…@100.108.105.65:5432/bega_prod?keepalives=1&keepalives_idle=60&keepalives_interval=10&keepalives_count=5`). `TELEGRAM_*`는 기존 값을 쓴다. 복구 순서·검증까지 담은 실행 체크리스트는 `Docs/runbooks/WINDOWS_DB_HOST_RECOVERY.md` §17.12 "설정 절차 (DB 복구 후) — 실행 체크리스트"를 따른다.

**로컬에서 같은 검사 실행 (읽기 전용)**
```bash
LIVE_DB_URL='postgresql+psycopg://kbo_ci_ro:…@100.108.105.65:5432/bega_prod' \
  venv/bin/python scripts/verification/verify_live_postgres.py --require-readonly-role
```
`--require-readonly-role`에서 실패하면 쓰기 가능한 역할로 접속한 것이다. 위 3번으로 읽기 전용 역할을 만든 뒤 URL을 바꾼다. 종료 코드는 0 통과, 1 실패, 2 설정 오류다.

### 레거시: Oracle 진단 (주간 워크플로에서 제외됨)
아래 1)~5)는 Oracle 대상 절차의 기록이다. 주간 워크플로는 더 이상 Oracle에 접속하지 않는다.

### 1) OCI 연결 사전 진단
```bash
venv/bin/python3 scripts/diagnose_oci_connection.py --json
```

### 2) Oracle 검증 schema migration
검증 대상은 `OCI_DB_URL`로만 지정합니다. `DATABASE_URL`은 production primary URL이므로
검증 명령에 사용하지 않습니다.
```bash
venv/bin/python -m src.cli.apply_oracle_migrations \
  --url "$OCI_DB_URL" --include-safety-gated
venv/bin/python -m src.cli.apply_oracle_migrations \
  --url "$OCI_DB_URL" --include-safety-gated
venv/bin/python -m src.cli.apply_oracle_migrations \
  --url "$OCI_DB_URL" --include-safety-gated --check
```

### 3) Oracle schema audit
```bash
venv/bin/python scripts/verification/audit_oracle_schema.py \
  --url "$OCI_DB_URL" --json
```

### 4) Fresh disposable schema reset
현재 승인된 대상은 `ADMIN` 검증 schema입니다. 초기화는 destructive하므로 dry-run 확인 후
정확한 confirmation을 요구합니다. Oracle Database Tools 내부 객체는 보존됩니다.
```bash
venv/bin/python scripts/verification/reset_oracle_verification_schema.py \
  --dry-run --json
venv/bin/python scripts/verification/reset_oracle_verification_schema.py \
  --confirm ADMIN --json
```

초기화 후에는 위 migration 명령을 다시 실행합니다.

### 5) OCI repository and live E2E smoke
```bash
KBO_RUN_OCI_INTEGRATION=1 \
  venv/bin/python -m pytest tests/test_oracle_smoke.py \
  -m oci -q -o addopts=''
venv/bin/python scripts/verification/verify_oci_live_sync.py --json
```

---

## 5. Current Verification Status (2026-08-17)

- Oracle wallet files, TCP port 1522, and `KBO_APP` Thin-driver connectivity pass. The full Oracle migration chain, including safety-gated files, is applied on the disposable `ADMIN` verification schema, and the isolated live MERGE/UPDATE/idempotency/cleanup verification is `VERIFIED_COMPLETE`.
- The disposable `ADMIN` verification schema passes fresh ORM baseline creation, all safety-gated Oracle migrations, reapplication, `--check`, schema audit (`schema_drift=false`), and the repository rollback/upsert smoke profile.
- CI uses the dedicated `OCI_DB_URL` secret for Oracle acceptance checks. `DATABASE_URL` remains the application primary URL and must not be used by the destructive reset tool.
- The production `KBO_APP` schema is current through migrations `065_reconcile_model_indexes.sql` and `066_restore_rag_chunk_source_identity_unique.sql`; apply, reapply, and `--check` pass, and the final audit reports `schema_drift=false`.
- The isolated checkpoint recovery verification is also `VERIFIED_COMPLETE`: initial sync 3 rows, resumed sync 1 row, repeated sync 1 row, final target 4 rows, duplicates 0, and cleanup successful.
- The current Oracle historical audit reports complete game, inning, batting, and pitching row coverage for 1982-2000 with zero duplicates and zero quarantine rows, but the provenance audit classifies the loaded records as deterministic synthetic fixtures; source-verified batting/pitching coverage is 0 for every season.
- The current 8,236 historical metadata payloads do not contain verified manifest provenance fields (`source_url`, `authorization_ref`, and `sha256`). The strengthened audit therefore reports all 1982-2000 seasons as `PARTIAL` until an approved manifest is registered.
- No verified 1982-2000 archive manifest or usage authorization is currently registered. Historical archive writes remain blocked until provenance and permission evidence are recorded.
- Workspace inventory found no `data/archives` directory, archive payload, or `*.manifest.json` file. Checksum validation and `ingest_historical_archive --dry-run` cannot proceed until those inputs are supplied.
- RAG source inventory is structurally clean (`17` sources, `207,305` generated chunks, zero duplicate/invalid identities and missing metadata). The isolated recovery staging sparse/configured-vector indexes both contain `207,305` rows with zero orphan, vector-only, hash/version mismatch, missing-embedding, or stale rows and `consistent=true`; full/PBP HNSW plus date/text filter indexes are valid. The configured replay reports resolver-hybrid Recall@5 `0.9818`, MRR `0.8889`, hit rate `1.0`, p95 `386.91ms`, and routing `100/100` with zero false positives. Production RAG will use the Oracle `rag_chunks` table for both sparse and dense state through native `VECTOR(1536, FLOAT32, DENSE)` and the HNSW migration `067_add_rag_vector_search.sql`. Existing PostgreSQL/pgvector results are local staging evidence only. Final Oracle migration application, golden-label confirmation, threshold, cost, and production-write approval remain pending.

## 6. Exit Criteria for `PROJECT_VERIFIED_COMPLETE`

```text
[Historical]
[ ] 1982~2000 공식/허가된 원천 데이터 반입
[ ] synthetic / placeholder 데이터 0건
[ ] provenance 없는 역사 데이터 0건
[ ] 각 시즌 game completeness 검증
[ ] batting/pitching completeness 검증
[ ] duplicates 검증
[ ] quarantine 검토 완료
[ ] audit_historical_lake 1982~2000 통과

[OCI]
[x] Oracle ADB connection PASS
[x] KBO_APP migration ledger current through 066
[x] KBO_APP schema audit `schema_drift=false`
[x] INSERT -> MERGE PASS
[x] Oracle SELECT verification PASS
[x] UPDATE propagation PASS
[x] checkpoint PASS
[x] restart/recovery PASS
[x] idempotency PASS
[x] duplicate 0
[x] cleanup PASS

[Regression]
[x] 전체 pytest PASS
[x] Ruff 0 errors
```

---

## 7. Restart & Rebuild Discipline (2026-10-12 실측 반영)

- RAG 벡터 백필 같은 대용량 I/O 작업 중에는 컨테이너 재시작을 피한다.
  `docker stats` BlockIO가 수 GB대면 entrypoint의 `/ms-playwright` chown이
  8분 이상 걸리고 헬스체크(10s 타임아웃)가 실패해 `unhealthy`로 보인다.
  한산할 때(`docker stats` CPU≈0%) 재시작하면 1~2분이면 healthy가 된다.
- `docker compose build`는 한 번에 하나씩, 포그라운드 타임아웃에 걸리면
  detached로 띄우고 로그(`docker compose ... build` stdout)로 폴링한다.
  강제 종료된 빌드는 데몬 측에 잔류해 공유 uv 캐시 마운트의 sdist lock을
  잡고 있을 수 있다(300s lock timeout 실패의 원인). 이 경우 캐시 마운트
  id를 바꿔(`id=uv-cache-v2` → 새 id) 우회하고, `docker builder prune`으로
  뒤처리한다.
- `Dockerfile` builder는 `postgres` extra를 반드시 포함한다(`--extra
  postgres`). extra 없이 빌드하면 `No module named 'psycopg'`로
  스케줄러/API가 기동 실패한다.

---

## 8. RAG 벡터 접속 설정 점검 (스케줄러 호스트)

RAG 감사(`src.cli.rag.audit_rag_index`)와 야간 동기화는 **스케줄러가 도는
호스트**의 환경변수를 읽는다. 저장소를 가진 머신과 스케줄러 호스트가 다르면
한쪽만 고쳐도 다른 쪽은 폐기된 접속 정보를 계속 쓴다. 그때 벡터 경로는 예외
없이 "저장소 도달 불가" 또는 빈 결과로 조용히 비활성되고, 파이프라인은 초록으로
보인다. 저장소 `.env`를 고친 뒤에는 스케줄러 호스트에서도 아래를 확인한다.

### 1) 접속 대상만 마스킹해서 확인

비밀번호는 출력하지 않고 scheme·host·port·database만 본다. 스케줄러 호스트의
프로세스 환경을 그대로 보려면 스케줄러 사용자로 실행한다.

```bash
python3 - <<'PY'
import os
from urllib.parse import urlsplit

for key in ("DATABASE_URL", "PGVECTOR_URL", "PGVECTOR_URL_DOCKER", "LOCAL_PG_URL"):
    raw = os.getenv(key, "").strip()
    if not raw:
        print(f"{key}: (unset)")
        continue
    parts = urlsplit(raw)
    print(
        f"{key}: scheme={parts.scheme} host={parts.hostname} "
        f"port={parts.port} db={(parts.path or '').lstrip('/')}"
    )
PY
```

기대값:

| 항목 | 기대 |
| --- | --- |
| `DATABASE_URL` scheme | `postgresql` (psycopg3) |
| `PGVECTOR_URL`·`PGVECTOR_URL_DOCKER` | `DATABASE_URL`과 **같은 host·port·database** |
| `LOCAL_PG_URL` | 로컬 개발용이면 별도 대상, 드라이버는 `postgresql` |
| `postgresql+psycopg2://` | **금지** — psycopg2는 제거됐다(`39b1081f`) |
| 포트 `5435` | **금지** — `kbo_rag_retired_202610` 폐기 저장소다 |

### 2) 엔진이 실제로 서는지 확인

```bash
python3 -c "
from src.db.vector_engine import is_pgvector_available, VectorEngine, shares_operational_database
from src.cli.rag.build_rag_index import planned_rag_target_urls
print('available:', is_pgvector_available())
print('engine:', VectorEngine is not None)
print('colocated:', shares_operational_database())
print('targets:', len(planned_rag_target_urls()))
"
```

기대값은 `available: True`, `engine: True`, `colocated: True`, `targets: 1`이다.
`targets`가 2 이상이면 같은 `rag_chunks`를 두 번 계획하고 있다는 뜻이므로,
야간 동기화가 같은 행을 두 번 처리하게 된다.

### 3) 감사 게이트가 green인지 확인

```bash
AUDIT_OUT="${TMPDIR:-/tmp}/rag_audit.json"
python3 -m src.cli.rag.audit_rag_index --require-nonempty --json > "$AUDIT_OUT"
echo "exit=$?"
python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print('consistent=', d['consistent'], 'findings=', d['finding_count'])" "$AUDIT_OUT"
```

`consistent: true`와 exit 0을 확인한다. exit 2는 저장소 도달 불가(설정 문제),
exit 1은 실제 불일치다. **`cmd | tail`의 exit code는 `tail`의 것이므로 판정에
쓰지 않는다** — 위처럼 파일로 받아 따로 읽는다.

### 4) 실패했을 때

1. 로컬 저장소의 `.env`와 같은 세 줄(`DATABASE_URL`, `PGVECTOR_URL`,
   `PGVECTOR_URL_DOCKER`)로 맞춘다. 비밀번호는 기존 값을 그대로 유지한다.
2. 스케줄러를 재시작한다 — 환경변수는 프로세스 시작 시 읽힌다.
3. `2)`와 `3)`을 다시 확인한다.

`051_rag_index_consistency.sql`이 추가한 `content_hash`/`index_version`은
2026-10-21에 백필됐다
(`scripts.maintenance.backfill_rag_index_identity`). 그 이전 스냅샷을 복원한
호스트에서는 감사가 `CONTENT_HASH_MISSING`/`INDEX_VERSION_MISSING`을 보고할 수
있는데, 이는 불일치가 아니라 결측이다 — 같은 스크립트로 채운다
(`--dry-run`이 기본, `--apply`가 쓰기).

## 9. API 인증 계약 (`REST_API_KEY`)

### 1) 동작

`src/api/auth.py:get_api_key`는 `REST_API_KEY`가 **비어 있으면 통과**한다. 이는
개발·테스트에서 키 없이 돌리기 위한 의도된 계약이고 `tests/api/test_api_pure.py`가
고정한다. 따라서 **"키를 설정하지 않은 배포"는 무인증 배포**이며, 코드가 아니라
환경이 결정한다.

값이 있으면 `X-API-Key` 헤더를 `hmac.compare_digest`로 비교하고, 없거나 틀리면
403을 반환한다. 헤더 이름은 `API_KEY_HEADER_NAME`으로 바꿀 수 있다.

### 2) 보호 범위 (2026-12-02 실측)

| 범위 | 상태 |
|---|---|
| `rag`·`games`·`players`·`stadiums`·`analytics`·`pipeline`·`notices`·`milestones`·`futures` | 전 엔드포인트 보호 |
| `live_stream` HTTP 6개 (simulate, stats, channels, circuit-status, circuit/reset, circuit/trip) | 보호 |
| `GET /health`·`GET /api/v1/health`·`GET /metrics` | 개방 (프로브·Prometheus 스크레이프, 쓰기 없음) |
| `WS /ws/live/multi`·`WS /ws/live/{game_id}` | 개방 (아래 3항) |

`live_stream`의 `POST /circuit/trip`·`POST /circuit/reset`은 전역
`live_relay_breaker`를 조작한다. 인증이 없으면 tailnet에 닿는 누구나 **라이브 수집을
멈추거나 보호를 우회**할 수 있었고, 2026-12-02에 닫았다.

### 3) WebSocket을 왜 열어 두는가

브라우저 `WebSocket` 생성자는 핸드셰이크에 `X-API-Key`를 붙일 수 없다. 소켓까지
헤더로 막으면 정상 클라이언트만 차단되고, 비브라우저 호출자는 헤더를 계속 넣을 수
있어 실효가 없다. 소켓은 **push 전용**이라 상태를 바꾸지 않으므로, 이 라우터의
**상태 변경 HTTP 엔드포인트**를 막는 쪽을 택했다. 소켓에도 인증이 필요해지면
`?api_key=` 쿼리 파라미터 방식으로 별도 구현해야 한다(헤더 재사용 불가).

### 4) 회귀 방지

`tests/api/test_route_auth_contract.py`가 `src/api/routers/*.py`를 AST로 훑어
**모든 `POST`/`PUT`/`PATCH`/`DELETE`가 `get_api_key`를 요구**하는지 검사하고,
개방된 읽기 전용 라우트는 사유와 함께 목록으로 고정한다. 새 라우터를 인증 없이
추가하면 이 테스트가 실패한다. 라우터 단위·`app.include_router` 단위 가드도 인정하되,
**가드가 `get_api_key`인지**까지 본다(다른 의존성으로 바꾸면 실패).

### 5) 키를 설정·변경할 때

```powershell
# 값은 화면에 출력하지 않고 .env에만 쓴다
$bytes = New-Object byte[] 32
[System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
$key = [Convert]::ToHexString($bytes)
$lines = Get-Content .env
if ($lines -match '^REST_API_KEY=') { $lines = $lines -replace '^REST_API_KEY=.*', "REST_API_KEY=$key" }
else { $lines += "REST_API_KEY=$key" }
$lines | Set-Content .env -Encoding utf8

docker compose -f docker-compose.dev.yml -f docker-compose.local.yml --profile local-db `
  up -d --no-deps --force-recreate api-server
```

검증은 **쓰기 없는 경로**로 한다 — `/api/v1/rag/ask`를 검증에 쓰면 측정 원장이
오염된다.

```powershell
# PowerShell 단일 인용 문자열은 리터럴이므로 JSON에 백슬래시를 넣지 않는다.
# `{\"query\":...}`처럼 쓰면 curl이 역슬래시를 그대로 보내 422가 된다.
$body = '{"query":"test"}'
curl.exe -s -o NUL -w "health=%{http_code}`n"   http://100.108.105.65:8000/health
curl.exe -s -o NUL -w "nokey=%{http_code}`n"    -X POST http://100.108.105.65:8000/api/v1/rag/search -H "Content-Type: application/json" -d $body
curl.exe -s -o NUL -w "withkey=%{http_code}`n"  -X POST http://100.108.105.65:8000/api/v1/rag/search -H "Content-Type: application/json" -H "X-API-Key: $key" -d $body
curl.exe -s -o NUL -w "live_nokey=%{http_code}`n"  http://100.108.105.65:8000/api/v1/live/circuit-status
curl.exe -s -o NUL -w "live_withkey=%{http_code}`n" http://100.108.105.65:8000/api/v1/live/circuit-status -H "X-API-Key: $key"
```

기대: `health=200`, `nokey=403`, `withkey=200`, `live_nokey=403`, `live_withkey=200`.

`live_nokey`가 200이면 **컨테이너가 아직 새 코드를 읽지 않은 것**이다(`./src`는
바인드 마운트라 파일은 이미 최신이지만, 파이썬은 기동 시 임포트한 모듈을 다시 읽지
않는다). `git pull` 후 `api-server`를 재기동해야 반영된다.
