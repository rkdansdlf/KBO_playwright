# CURRENT_STATE — KBO_playwright

마지막 실측: **2026-12-18 03:07~05:00 KST** (감사 HEAD `6b2fccae`, origin/main `4346357c`).
이 문서는 현재 상태의 스냅샷이며, 과거 판단의 근거는 `Docs/references/`의 해당 보고서를 본다.

## 저장소

| 항목 | 값 |
|---|---|
| HEAD | `6b2fccae` (`feat/backfill-source-filter`) |
| origin/main | `4346357c` |
| 비통합 테스트 | 아래 "검증 기준선" 참조 |

## 운영 데이터베이스 (`bega_prod`)

| 항목 | 값 |
|---|---|
| 연결 | `DATABASE_URL` (PostgreSQL 16.15), host `100.108.105.65:5432` |
| 클러스터 신원 | `system_identifier=7717714110732886053`, postmaster 기동 2026-12-17 10:26 UTC |
| 마이그레이션 | `schema_migrations` 27행, max 73, `apply_postgres_migrations --check` exit 0 |
| RAG 저장소 | pgvector 0.8.6, ANN 인덱스 `idx_rag_chunks_embedding_ivfflat` (`lists=100`, `vector_cosine_ops`) |
| 규모 | DB 17 GB · `rag_chunks` 380,766 (10 GB) · `game` 26,525 · `player_basic` 8,065 |
| 최신 게임 | `latest_game_date=2026-11-11` |

## 배포 (provenance)

| 대상 | 상태 |
|---|---|
| API `/status` build SHA | `dab9bce9` (2026-12-13 22:22 KST) — main의 조상이나 origin/main보다 **58커밋 뒤** |
| 스케줄러 실행 SHA | **UNKNOWN / BLOCKED** — Windows 호스트 Docker 접근 불가 (이 Mac에 docker·SSH 없음) |
| Docker 이미지 revision 레이블·실행 컨테이너 | **BLOCKED** — 호스트 콘솔에서만 확인 가능 |
| 스케줄러 활동 | `crawl_execution_runs` 최신 2026-12-17 16:29 UTC (preview) |

API SHA가 놓친 것 중 중요한 것: `ad951eed`(dense 질의 형태를 복원된 IVFFlat에 맞춤), `067011eb`·`e22d9c0a`(시즌 쓰기 경로), `0a4df242`(RAG 중복 신원 방지), `125d4c56`·`59905c51`(투구 결정 재산출).
절차: `Docs/runbooks/DEPLOYMENT_PROVENANCE.md`.

## 운영 게이트 (읽기 전용)

| 게이트 | 결과 |
|---|---|
| 회귀 팩 전역 (`--require-schema`) | 23 checks · **fail 2** (NULL 투수 8, 투구 불가능 결정 34) · warn 3 |
| 품질 게이트 45시즌 | **깨끗 10/45**. 2026: `team_batting` 9 · `team_pitching` 2 mismatch |
| RAG 인덱스 감사 | 380,766 / damage **0** / incomplete **140** (embedding missing 119, stale 21) / postings 게이트 exit 0 |
| RAG 커버리지 | missing **0** |
| RAG census | orphan 0 · collision 10키/21행 · unsafe 8,959 (판정 아님) |
| DLQ | pending 0 · exhausted 0 · retrying 0 · ignored 881 · resolved 44 |
| 인시던트 | 전체 70 · **OPEN 26** (ERROR 1, WARNING 25) |
| 신선도 게이트 | **exit 1** — `missing_start_time` 다수, 다른 범주 0 |
| 공백 보고 | STALE 소스 약 20개 |

## 12-13 복원 이후 유지되지 않은 수리 (실측)

| 항목 | 기대 | 현재 |
|---|---|---|
| 올스타 시즌 행 (code 6) | 13 | **1** |
| 올스타 RAG 청크 code 6 | 190 | **26** (code 0이 108) |
| 2026 `walks/hbp` NULL | 0 | **2** |
| 2026 팀 타격/투구 게이트 | PASSED | FAILED |

유지된 것: 2024 볼넷 5,262 · kbo_seasons 자연키 중복 0 · RAG damage 0 · DLQ 0.

## 접근·보안 주의

- `READONLY_DB_URL`의 `kbo_readonly`는 **104개 테이블 중 SELECT 가능 0개**. 읽기 감사는 현재 `DATABASE_URL`로 SELECT만 수행해야 한다(GRANT는 운영 DDL, 별도 승인).
- 백업 확인: 호스트 `D:/kbo_backup` 접근 불가 → **BLOCKED**. 로컬 `data/backups` 비어 있음.
- RPO는 "24시간 보장"이 아니다: 야간 04:00 KST 덤프가 성공한 경우의 명목 주기가 24시간이고, 연속 실패 시 손실 가능 구간이 늘어난다. PITR은 검증된 적이 없다.

## 복원 감지·수리 원장

- `kbo state observe|check|show|record-repair|explain` — OBSERVE 전용, DB 쓰기 없음. 원장은 DB 밖 `data/state_ledger/`.
- 수리 원장: `src/services/repair_ledger.py`. 대표 적용 경로 `scripts/maintenance/apply_external_pitching_values.py`.
- 설계·검증 기록: `Docs/references/PRODUCTION_RELIABILITY_PHASE2_20261218.md`.
- 격리 복원 리허설(2026-12-18): 운영 17GB 덤프 → 복원 127s → 인덱스 21s → 마커 10종·ANN·API 스모크 일치.
  역행 시뮬레이션에서 MAX id 증가에도 수리 지문 소실을 ROLLBACK_SUSPECTED로 감지했다.

## 검증 기준선

- 비통합 전체 스위트: `./venv/bin/python -m pytest tests/ -q -m "not integration and not slow and not oci" -n 2`
- 이번 감사 시작 시점: **16,578 passed, 14 skipped, exit 0**.
- 변경 후: **16,668 passed, 14 skipped, exit 0** (+90, 회귀 0).
