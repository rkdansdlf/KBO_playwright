# CURRENT_STATE — KBO_playwright

마지막 재측정: **2026-12-21** (Phase 0 재고정). 12-18 전체 감사의 상세 근거는
`Docs/references/PRODUCTION_RELIABILITY_PHASE2_20261218.md`에 있다.
각 행은 측정 날짜를 명시하며, 서로 다른 시점의 값을 하나의 스냅샷처럼 비교하지 않는다.

## 저장소

| 항목 | 값 | 측정 |
|---|---|---|
| HEAD | `7d3cf481` (`feat/backfill-source-filter`) | 2026-12-21 |
| origin/main | `7d3cf481` (HEAD와 동일) | 2026-12-21 |
| 이번 세션 코드 | Track C `515bbe92` · Track D `802b1e2d` · 문서 `baa499dd`는 main에 병합됨 | 2026-12-21 |
| Working tree | 다른 세션의 수정 2파일(`RAG_IDENTITY_PHASE_B_PLAN.md`, `opencode.json`) — 보존 | 2026-12-21 |
| 비통합 테스트 | 16,668 passed · 14 skipped (12-18 HEAD 기준). 병합 후 원장 타깃 104 passed | 2026-12-21 |

## 운영 데이터베이스 (`bega_prod`)

| 항목 | 값 | 측정 |
|---|---|---|
| 연결 | `DATABASE_URL` (PostgreSQL 16.15), host `100.108.105.65:5432` | 2026-12-21 |
| 클러스터 신원 | `system_identifier=7717714110732886053` | 2026-12-21 |
| postmaster 기동 | 2026-12-21 11:39 UTC (재기동됨) | 2026-12-21 |
| 마이그레이션 | `schema_migrations` max 73, `apply_postgres_migrations --check` exit 0 | 2026-12-18 |
| RAG 저장소 | pgvector 0.8.6, `idx_rag_chunks_embedding_ivfflat` (`lists=100`, `vector_cosine_ops`) | 2026-12-18 |
| 규모 | DB 17 GB · `rag_chunks` 380,774 · `game` 26,525 · `player_basic` 8,065 | 2026-12-21 (rag_chunks) / 12-18 |
| 최신 게임 | `latest_game_date=2026-11-11` | 2026-12-21 |

## 배포 (provenance)

| 대상 | 상태 | 측정 |
|---|---|---|
| API `/status` build SHA | **`eb9c6299`** (source=env) — 2026-12-22 01:15 KST 재배포, 이 Mac에서 독립 확인 | 2026-12-22 |
| 스케줄러 선언 SHA | **`eb9c6299`** — 이미지 라벨·`BUILD_INFO.json`·기동 로그·`State.StartedAt` 4종 일치(운영자 제공 증거) | 2026-12-22 |
| 실제 실행 코드 | **UNKNOWN** — dev+local compose가 `src/`·`scripts/`를 바인드 마운트한다. 배포 후 HEAD가 `f74bd46c`(01:22 KST)로 전진했고 미커밋 변경도 있다. provenance는 선언값이지 커밋 내용의 실행 증명이 아니다 | 2026-12-22 |
| Docker 이미지 레이블·실행 컨테이너 | 운영자 증거로 확인됨(이 Mac에서는 호스트 콘솔 접근 불가) | 2026-12-22 |
| API 프로세스 기동 | `/metrics process_start_time_seconds=1797869810.56` (01:16:50 KST) > 배포 01:15:34 — 독립 확인 | 2026-12-22 |
| 호스트 접근 | SSH·RDP·WinRM·Docker API 포트 재확인 결과 전부 CLOSED | 2026-12-22 |
| 스케줄러 활동 | 재시작 직전 `game_detail` 런 id 16154가 `running` 고아로 남음(01:15:31 KST). 재시작(01:16 KST) 이후 원장 기록 0건 | 2026-12-22 |

절차: `Docs/runbooks/DEPLOYMENT_PROVENANCE.md`.

## 운영 게이트 (읽기 전용)

| 게이트 | 결과 | 측정 |
|---|---|---|
| 회귀 팩 전역 (`--require-schema`) | 23 checks · **fail 2** (NULL 투수 8, 투구 불가능 결정 **37**) · warn 3 (pre-2001 2,119 · 팀 투구 67 · result without body 8,278) | 2026-12-21 |
| 품질 게이트 45시즌 | 12-23: 2011 clean(재집계 후). 12-21: **깨끗한 시즌 14/45** (12-18은 10/45). 2026: `team_batting` **9** · `team_pitching` **2** mismatch (`ok=false`) — 12-18과 동일 | 12-21 |
| 품질 게이트 한계 | 스윕이 다른 세션의 동시 편집 중에 실행돼 연도별 코드 버전이 섞였을 수 있다. 2026 값은 12-18과 정확히 일치해 재현됨 | 12-21 |
| RAG 인덱스 감사 | 380,774 / damage **0** / incomplete **140** (embedding missing 119, stale 21) / deleted 15,219 / postings 게이트 exit 0 | 2026-12-21 |
| RAG 커버리지 | missing **0** | 2026-12-21 |
| RAG census | orphan 0 · collision 10키/21행 · safe rekey 1 · unsafe 8,959 (판정 아님) | 2026-12-21 |
| DLQ | pending 0 · exhausted 0 · retrying 0 · ignored 881 · resolved 44 | 2026-12-21 |
| 인시던트 | 전체 70 · **OPEN 27** · ACK 1 · RECOVERED 42 | 2026-12-21 |
| 신선도 게이트 | 12-18: exit 1 — 10개 범주 실패. 12-21 등가 SQL 확인: 사실상 불변. 전체 재실행은 80분 무출력으로 중단 | 12-21 |
| 신선도 분류 | 19,274경기 중 대부분 2007년 이전(source-limited). 2024/2025는 전 경기 `missing_review_wpa`뿐(구조적). **2026의 실제 결손은 42경기**: `untrusted_relay` **9**(12-22 재검증 시딩 후 37→9) · `missing_events` 9 · `missing_starting_pitchers` 1(5경기 수리 후) · lineups/inning/pitching 각 1. 목록 `data/audit_20261221/freshness_2026_actionable.json`. 원인: untrusted_relay 37(재검증 후보 28·PBP 0인 9), missing_events 9(포스트시즌), 선발투수 6(5경기는 즉시 수리 가능 후보), 올스타 상세 1 | 12-22 |
| 공백 보고 | 12-18: STALE 소스 약 20개 | 재측정 진행 중 |

추세 메모: 12-18 → 12-21에 `rag_chunks` +8, `deleted` +24, 투구 불가능 결정 34→37,
OPEN 인시던트 26→27. append-only 마커는 전부 증가 또는 동일이었고 **역행은 없었다**
(`state check` vs 12-18 원장 = MATCH).

## 12-13 복원 이후 유지되지 않은 수리 (실측)

| 항목 | 기대 | 현재 | 측정 |
|---|---|---|---|
| 올스타 시즌 행 (code 6) | 13 | **1** | 2026-12-21 |
| 올스타 RAG 청크 code 6 | 190 | **27 (테이블 전체)** / EA·WE 경기 기준 26 (code 0이 108) | 2026-12-21 |
| 2026 `walks/hbp` NULL | 0 | **2** | 2026-12-18 |
| 2026 팀 타격/투구 게이트 | PASSED | FAILED | 2026-12-18 |

유지된 것: 2024 볼넷 5,262 · `kbo_seasons` 자연키 중복 0 · RAG damage 0 · DLQ 0.

## 접근·보안 주의

- `READONLY_DB_URL`의 `kbo_readonly`: 2026-12-22 승인 후 GRANT 적용 →
  **104개 테이블 전부 SELECT 가능**(검증 완료). 기본 권한도 설정해 향후 테이블에 자동 적용된다.
  롤백은 `REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM kbo_readonly` (+ 기본 권한 REVOKE).
- 백업: 호스트 `D:/kbo_backup` 접근 불가 → **BLOCKED**. 로컬 `data/backups` 비어 있음.
- RPO는 "24시간 보장"이 아니다: 야간 04:00 KST 덤프 성공 시의 명목 주기가 24시간이고,
  연속 실패 시 손실 가능 구간이 늘어난다. PITR은 검증된 적이 없어 지원을 주장하지 않는다.

## 복원 감지·수리 원장

- 주간 운영 원장: `data/state_ledger/bega_prod.json` (2026-12-21 generation 1, MATCH,
  sha256 `2f9c377c…`, 2026-12-22 generation 2). 12-18 감사 원장은 `data/audit_20261218/prod_pre_dump.json`.
- `kbo state observe|check|show|record-repair|explain` — OBSERVE 전용, DB 쓰기 없음.
- 수리 원장: `src/services/repair_ledger.py`. 대표 적용 경로
  `scripts/maintenance/apply_external_pitching_values.py`.
- 2026-12-18 격리 복원 리허설: 운영 17GB 덤프 → 복원 127s → IVFFlat 21s → 마커 10종·ANN·API
  스모크 일치. MAX id 증가 상태에서 수리 지문 소실을 `ROLLBACK_SUSPECTED`로 감지.

## 검증 기준선

- 비통합 전체: `./venv/bin/python -m pytest tests/ -q -m "not integration and not slow and not oci" -n 2`
- 2026-12-18 HEAD: **16,668 passed, 14 skipped, exit 0** (16,578 기준선 대비 +90, 회귀 0).
- 2026-12-24 재실행(공유 트리, 다른 세션 WIP 포함): **16,695 passed, 14 skipped, exit 0**
  (12-18의 16,668 대비 +27, 회귀 0).
- 2026-12-24 `ruff check`: 제 소유 파일 0 errors. 전체 트리의 잔여 오류는 다른 세션의
  진행 중 파일(`quality_gate.py`, `quality_gate_futures.py`)에서 발생한다.
