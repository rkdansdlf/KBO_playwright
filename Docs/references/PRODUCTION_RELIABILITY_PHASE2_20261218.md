# Production Reliability Phase 2 — 2026-12-18 실행 기록

이 문서는 2026-12-18 세션의 읽기 전용 운영 감사, 복원 감지·수리 원장 구현, 격리 복원
리허설 결과를 기록한다. 검증되지 않은 항목은 완료로 쓰지 않는다.

- 기준 시각(감사 시작): 2026-12-17T18:07Z (KST 2026-12-18 03:07)
- 시작 HEAD: `6b2fccae` (`feat/backfill-source-filter`)
- origin/main: `4346357c`
- 작업 트리: 다른 세션의 수정 4파일 + `.worktrees/` (보존, 수정·커밋하지 않음)
- 운영 DB: `bega_prod` (PostgreSQL 16.15), 운영 쓰기 0건

---

## 1. Executive Summary

운영을 **읽기 전용**으로 감사하고, 2026-12-13 복원 사고(11-02 스냅샷으로 되돌아가 12월 수리가 사라짐)를
다시 감지할 수 있는 기반을 만들었다. 운영 쓰기·DDL·배포·재시작은 **0건**이다.

- **복원 감지 (`kbo state`, OBSERVE 전용)**: DB 밖 원장에 observed/trusted/repair_history를 분리
  저장하고, 신원·스키마·ANN 계약·승인 수리 지문·MAX(id)를 계층 판정한다. 실제 PostgreSQL
  리허설에서 **MAX id가 23,626→23,627로 증가한 상태에서도 사라진 수리 지문을 ROLLBACK_SUSPECTED로
  감지**했고, 승인 없는 `observe`는 trusted 상태를 승격하지 않았다. 리허설 DB를 운영 원장과
  대조하면 `IDENTITY_MISMATCH`(exit 3)로 혼동하지 않는다.
- **수리 원장**: 상태 기계 + 커밋/원장 비원자성을 전제로 한 조정 규칙. 장애 주입 30건,
  대표 경로(`apply_external_pitching_values`) 4건, PostgreSQL 2건 통과. 과거 복원 시 재적용을
  거부한다.
- **복원 리허설(격리)**: 운영 DB 17GB를 읽기 전용 덤프(18.4분, 3.05GB), 복원 127초,
  IVFFlat 재생성 21초. 마커 10종·ANN 계약·불변식·API 스모크가 전부 운영과 일치했다.
- **운영 감사 결과**: 마이그레이션 73 `--check` 0, RAG damage 0·coverage 0, DLQ 0,
  `kbo_seasons` 자연키 중복 0. 반면 **12-13 복원 이후 유지되지 않은 수리**가 실측됐다
  (올스타 시즌 13→1, 올스타 RAG code6 190→26, 2026 팀 게이트 PASS→FAIL, walks/hbp NULL 0→2).
- **배포**: API `/status`의 build SHA는 `dab9bce9`로 origin/main보다 **58커밋 뒤**이고,
  ANN 질의 형태 수정(`ad951eed`)이 빠져 있다. 스케줄러·이미지 SHA는 호스트 접근 불가로
  **BLOCKED**다. `kbo_readonly`는 104개 테이블 중 **0개**만 읽을 수 있다.

**판정**: 복원 감지(OBSERVE)와 수리 원장 계약은 **GO**, 운영 자동 복구·운영 배포는 **NO-GO**.

---

## 2. 시작 HEAD 및 Working Tree

| 항목 | 값 |
|---|---|
| HEAD | `6b2fccae86825ad6fa86f76f8c4215b4c3a7a6cd` |
| 브랜치 | `feat/backfill-source-filter` |
| origin/main | `4346357c3b76a941e563f0c102f1da07a78b0132` |
| Working tree | `M Docs/references/RAG_IDENTITY_PHASE_B_PLAN.md` · `M opencode.json` · `M scripts/maintenance/merge_player_identity.py` · `M tests/maintenance/test_merge_player_identity.py` · `?? .worktrees/` |

위 4개 수정 파일과 `.worktrees/`는 **다른 세션의 작업**으로 판단해 보존했다. 이 세션은
그 파일들을 읽지도 쓰지도 않았다(최종 확인은 §11).

---

## 3. 기존 구현 독립 검증 결과

요청서가 지목한 문서의 주장을 그대로 신뢰하지 않고 코드·실측과 대조했다.

| 문서 주장 | 독립 검증 | 결과 |
|---|---|---|
| `apply_postgres_migrations --check` 무결 | 실행 exit **0** | 일치 |
| `kbo_seasons` 자연키 중복 0 (2026-12-17 정리) | 393행 / 자연키 중복 그룹 **0** | 일치 |
| RAG 인덱스 감사 `damage 0` | `audit_rag_index`: damage **0**, incomplete 140, consistent true | 일치 |
| RAG 커버리지 `missing 0` | `audit_rag_coverage`: missing **0** (45시즌) | 일치 |
| DLQ exhausted 0 | exhausted **0**, pending **0**, ignored 881, resolved 44 | 일치 |
| `remediation_records` 7행 (lineage 문서) | **테이블이 운영 DB에 없다** | 불일치 — 문서가 실물보다 앞선다 |
| 12-07 이후 2026 품질 게이트 전 항목 PASS | 현재 2026 `team_batting` 9 · `team_pitching` 2 mismatch | 불일치 (§5) |
| 올스타 시즌 13행·RAG 190청크 = code 6 (12-07/12-10 수리) | code 6 시즌 행 **1**, EA/WE 경기 RAG 청크 134 중 code 6 **26** | 불일치 (§5, 12-13 복원의 흔적) |

---

## 4. 운영 배포 및 SHA 검증 결과

| 검증 대상 | 실측 | 판정 |
|---|---|---|
| Git HEAD (이 Mac) | `6b2fccae` | 기준값 |
| origin/main | `4346357c` | 기준값 |
| API build SHA (`/status`, `source=env`) | **`eb9c6299`** (2026-12-22 01:15 KST 재배포; 12-18에는 `dab9bce9`, 그때 origin/main보다 58/90커밋 뒤) | **MATCHED vs origin/main (배포 시점)** |
| API `/status` 도달 | `http://100.108.105.65:8000/status` 인증 후 200 | 검증됨 |
| Docker 이미지 revision 레이블 | `eb9c6299` (운영자 제공) | MATCHED (선언값) |
| 실행 중 컨테이너 이미지 | 2026-12-22 01:15:34 KST 재생성 (운영자 제공) | MATCHED (선언값) |
| 스케줄러 실행 SHA | `eb9c6299` (로그 `source=env`) | MATCHED (선언값) / 실행 코드는 UNKNOWN |
| 스케줄러 활동 증거 | `crawl_execution_runs` 최신 2026-12-17 16:29 UTC | 살아 있음(단 SHA 아님) |
| Migration revision | 27행, max 73, `--check` exit 0 | **MATCHED** |
| PostgreSQL identity | `bega_prod`, 16.15, system_identifier `7717714110732886053`, postmaster 2026-12-17 10:26 UTC | 기록됨 |
| ANN 계약 | pgvector **0.8.6**, `idx_rag_chunks_embedding_ivfflat` (`lists=100`, `vector_cosine_ops`) | **MATCHED (문서 §6 정정본과)** |

### 4.1 58커밋 차이의 성질

`dab9bce9`는 origin/main의 조상임을 `merge-base --is-ancestor`로 확인했다. (2026-12-22 재확인 시점에는 origin/main보다 **90커밋 뒤**다.) 차이의 구성:
deps 10 · docs 다수 · RAG 수정·기능 다수 · maintenance 도구 3 · season writer 2 · data-quality 3.

가려진 것 중 배포에 민감한 항목:

- **`ad951eed` (12-14)**: dense 질의 형태를 복원된 IVFFlat에 맞춘다. API `dab9bce9`의
  `vector_search_repository`는 양변을 `halfvec`으로 캐스팅하는 형태이고, 현재 운영 인덱스는
  plain `vector` IVFFlat이다. 따라서 구 API의 dense 검색은 인덱스를 쓰지 못한다(정확도는
  유지, 지연만 악화). **런타임 실측은 하지 않았다** — 임베딩 API 호출이 필요하다.
- **`067011eb`·`e22d9c0a`**: 시즌 쓰기 경로가 관례 id 대신 실제 행을 읽는다(재발 방지).
- **`0a4df242`**: RAG 청크 준비 단계의 중복 신원 제거(재발 방지).
- **`125d4c56`·`59905c51`**: 투구 결정 재산출 데이터 품질 수정.
- **`b14c8df3`**: exhausted DLQ 재확인 주기.
- 마이그레이션 3건(`023acf2f`, `ad951eed`, `89005af4`)이 API SHA 이후에 적용됐다. 구 API 코드
  + 새 스키마는 대체로 전방 호환(추가 컬럼)이지만, 이를 게이트로 검증한 기록은 없다.

**API와 스케줄러는 독립 판정이다.** API SHA는 확정(`dab9bce9`), 스케줄러 SHA는 UNKNOWN이다.
12-13 문서의 호스트 실측(당시 release 브랜치 HEAD와 일치)은 과거 측정이므로 현재값으로
재사용하지 않는다.

### 4.2 호스트 접근이 불가능한 항목의 검증 명령

`Docs/runbooks/DEPLOYMENT_PROVENANCE.md` §운영자 체크리스트가 정본이다. 필요한 증거:

```powershell
# Docker 호스트에서 (이 Mac에는 docker/SSH가 없다)
docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' <image>
docker exec kbo_scheduler cat /app/BUILD_INFO.json
docker logs kbo_scheduler --since <배포 시각> | Select-String "Build provenance"
curl -s localhost:8000/status  # build.git_sha
```

판정 기준: 네 값이 같은 SHA를 가리키고, 스케줄러 프로세스 기동 시각이 배포 시각 이후여야 한다.

### 4.3 2026-12-22 재배포 검증

운영자가 `KBO_GIT_SHA`를 `dab9bce9` → `eb9c6299`로 올리고 두 이미지를 재빌드한 뒤
01:15:34 KST에 `kbo_scheduler`·`kbo_api_server`를 재생성했다. 4종 증거(이미지 라벨,
`BUILD_INFO.json`, 기동 로그 `source=env`, `/status`)가 모두 `eb9c6299`에 일치했고
`State.StartedAt`(01:16:48/50)은 배포 시각 이후다.

이 Mac에서 독립 확인한 것:

- `/status` build = `eb9c6299…`, `source=env`.
- `eb9c6299`는 origin/main이며 `ad951eed`(ANN 질의 형태)·`067011eb`·`e22d9c0a`(시즌 쓰기)·
  `0a4df242`(RAG 중복 신원)·`515bbe92`·`802b1e2d`(원장)를 모두 포함한다(ancestry 검사).

남는 불확실성(완료로 처리하지 않는다):

1. **선언 SHA ≠ 실행 코드.** dev+local compose가 `src/`·`scripts/`를 바인드 마운트하므로
   컨테이너는 커밋이 아니라 작업 트리를 실행한다. 배포 후 01:22 KST에 HEAD가
   `f74bd46c`로 전진했고 미커밋 변경도 존재한다. 따라서 "커밋 eb9c6299의 내용이 실행
   중"이라는 증명은 없다 → **선언값 MATCHED, 실행 내용 UNKNOWN**.
2. **야간 창(00:00–02:40 KST) 중 재시작.** 런 원장 실측: `game_detail` id 16154
   (origin=scheduler)가 01:15:31 KST 시작 후 `running`으로 고아가 됐고, 재시작
   (01:16 KST) 이후 원장 기록은 0건이다. 01:15 슬롯 `auto_heal_games` 중단이
   뒷받침된다. 비크롤러 체인 잡 실행 여부는 원장으로 판정할 수 없고 호스트
   스케줄러 로그가 필요하다.
3. `/ms-playwright` chown으로 기동이 01:20:16까지 지연됐다(알려진 현상).

이 Mac에서 추가로 확인한 것(2026-12-22): `/metrics`의 `process_start_time_seconds`는
`1797869810.56`(01:16:50 KST)로 배포 시각(01:15:34)보다 76.6초 뒤이며 운영자가 보고한 API
컨테이너 `StartedAt`과 일치한다. 호스트 포트(SSH/RDP/WinRM/Docker API)는 재확인 결과 여전히
전부 닫혀 있어 스케줄러 기동 시각·백업 목록 검증은 **BLOCKED**다.

권고: 다음 배포는 클린 체크아웃(또는 배포 시점 작업 트리 해시 기록)으로 수행하고,
야간 창 밖에서 재시작한다. 고아 런 16154 정리는 운영 쓰기이므로 별도 승인 대상이다.

---

## 5. 운영 DB 감사 결과

감사 시각: 2026-12-18 03:07~04:30 KST. 모든 연결은 SELECT만 수행했다.

### 5.1 요약

| 범주 | 측정 | 상태 |
|---|---|---|
| 회귀 팩 (전역, `--require-schema`) | 23 checks, **fail 2** (`game_pitching_null_player_id` 8, `player_season_pitching_impossible_decisions` 34) | FAIL (기존 백로그) |
| 회귀 팩 warn | pre-2001 unaccounted 2,119 · team pitching 결정 67 · result without body 8,278 | warn |
| 품질 게이트 45시즌 | **깨끗한 시즌 10/45**. 2026은 `team_batting` 9 · `team_pitching` 2 mismatch | FAIL |
| 선수 ID NULL | batting 0 · pitching **8** · lineups 0 | 기존 보류분 |
| 신원 중복 (선수·시즌·리그·레벨 기준) | batting **38그룹/76행** · pitching **55그룹/113행**. 분류: batting은 순수 중복 34 + 팀 값이 다른 4, pitching은 55/55 순수 중복 | 미해결 |
| `kbo_seasons` 자연키 중복 | 0 | 정상 |
| 올스타 분류 | `league_type_code=6` 시즌 행 **1** (202606), EA/WE 경기 **13** | 수리 유실 의심 |
| 올스타 RAG metadata | EA/WE 경기 청크 134: code 0 **108**, code 6 **26** | 수리 유실 의심 |
| 투구 불가능 결정 행 | `wins+losses+saves+holds > games` **32** (회귀 팩 술어 34) | 백로그 |
| PA 수리 | 2026 naive formula 위반 0. 잔여는 pre-2001 warn 2,119 | 부분 |
| 2026 `walks/hbp` NULL | **2행** (12-07 기록은 0) | 재발 의심 |
| BB/HBP 지문 | 2024 볼넷 **5,262** (문서와 일치), 2026 사구 **841** (문서 838과 +3) | 부분 일치 |
| 투구 볼넷 0 경기 | 2021 **1** · 2024 **1** · 2026 **0** | 대체로 복구 유지 |
| DLQ | pending 0 · exhausted 0 · ignored 881 · resolved 44 | 정상 |
| 인시던트 | 70건: OPEN 26 (ERROR 1, WARNING 25), RECOVERED 43, ACK 1 | 열린 항목 존재 |
| RAG 인덱스 | 380,766 / damage 0 / incomplete 140 (embedding missing 119, stale 21) | 미완성 |
| RAG postings 게이트 | `--require-postings` exit **0** | 정상 |
| RAG census | orphan 0 · collision 10키/21행 · unsafe 8,959 (판정 아님) | 정보 |
| 공백 보고 | STALE 소스 약 20개 | 기존 |
| 신선도 게이트 | exit **1** — 19,534경기 범위에서 `missing_review_wpa` 19,254 · `untrusted_relay` 9,072 · `missing_events` 7,321 · `missing_starting_pitchers` 5,671 · `missing_pitching_stats` 5,634 · `missing_lineups` 5,627 · `missing_inning_scores` 5,625 · `missing_start_time` 3,684 · `missing_scores` 1,939 · `missing_pitching_starters` 7 | FAIL |
| 마이그레이션 | max 73, `--check` 0 | 정상 |
| 데이터 규모 | DB 17 GB, `rag_chunks` 380,766 (10 GB), `game` 26,525 | 기록 |

### 5.2 12-13 복원 이후 수리 유지 여부

2026-12-13 운영 DB가 **2026-11-02 스냅샷으로 복원**된 뒤 여러 수리를 재적용했다는 기록이
있다. 현재 실측은 그 재적용이 **전부 유지되지는 않았음**을 보여준다.

| 수리 항목 | 문서상 기대 | 현재 실측 | 판정 |
|---|---|---|---|
| 올스타 시즌 행 (`YYYY06`, code 6) | 13행 | **1행** (202606) | 유실 |
| 올스타 RAG 청크 metadata | 190청크 전부 code 6 | 134청크 중 code 6 **26** (code 0 **108**) | 유실 |
| 2024 볼넷 재수집 | 5,262 | **5,262** | 유지 |
| 2026 사구 bbhp | 838 | **841** | 부분(-3 차이) |
| 2026 walks/hbp NULL | 0 | **2** | 재발 |
| 2026 팀 타격/투구 게이트 | PASSED | FAILED (9/2) | 역행 |

정규시즌/포스트시즌 분류 자체는 `kbo_seasons` 자연키가 중복 0이고 2026 시즌 행이 정본 이름
(정규/준PO/PO/KS/와일드카드/올스타)을 쓰므로 유지되고 있다. 반면 **올스타**는 별도 코드(6)
행이 2026만 남아 2010~2023 경기가 정규시즌 시즌에 다시 섞여 있다(EA/WE 경기 13개).

**이 표가 `state` 원장(Track C)의 존재 이유다**: 게이트는 내부 일관성만 보므로 "오래된
정상 상태"를 통과시킨다. 값 스폿체크가 먼저이고, 그것을 자동화한 것이 원장이다.

### 5.3 스케줄러·백업 상태

- 스케줄러 런: `preview`·`roster_transactions`·`player_movement`·`schedule`·`game_detail`은
  2026-12-17 활동. `awards`(11-03), `relay`(10-26), `team_history`(10-24)는 오래됐다.
- 백업: 호스트 `D:/kbo_backup`은 이 Mac에서 접근 불가 → **BLOCKED**. 로컬 `data/backups`는
  비어 있고 `data/repair_backups`에 CSV 65개가 남아 있다.

### 5.4 `kbo_readonly` 권한 결함 후보

`READONLY_DB_URL`로 접속하면 `kbo_readonly`로 붙지만, **104개 테이블 중 SELECT 가능한 것이
0개**다. 읽기 전용 감사·덤프에 필요한 최소 권한이 없어, 모든 읽기를 쓰기 가능한
`DATABASE_URL`로 SELECT만 수행해야 했다. 보안·감사 안전성 결함 후보로 등록하며, GRANT는
운영 DDL이므로 적용하지 않는다(별도 승인 필요).

### 5.5 읽기 세션 안전 조치

- 모든 감사 연결은 `DATABASE_URL`이지만 실행 문장은 SELECT/카탈로그 조회뿐이다.
- 감사 도구(회귀 팩·품질 게이트·RAG 감사)는 소스에서 읽기 전용 경로만 쓰는지 확인했다
  (기존 read-only CLI 계약). `apply_postgres_migrations --check`는 쓰기 없는 모드다.
- 개별 무거운 쿼리는 순차 실행했다. `pg_dump` 실행 중에는 다른 DB 감사를 동시에 돌리지
  않았다.
- 감사별 측정 시각이 다르므로(03:07~04:30 KST), 서로 다른 시점의 값을 하나의 스냅샷처럼
  비교하지 않는다. 특히 품질 게이트는 시즌별로 순차 측정됐다.

---

### 5.6 2026 신선도 결손 42경기 조사 (2026-12-22, 읽기 전용)

대상: `data/audit_20261221/freshness_2026_actionable.json` (12-18 게이트의 2026 issue 목록,
12-21 등가 확인과 일치). 42경기 전부 `COMPLETED`다.

| 원인 | 경기 | 실측 | 성질 |
|---|---|---|---|
| `untrusted_relay` | 37 | `game_validation_metrics` 없음 31 · `unverified` 2 · `provisionally_valid` 4 | 재검증 후보 28(릴레이/PBP 500~800행 보유) · 원천 의존 9(PBP 0) |
| `missing_events` | 9 | 전부 포스트시즌(10-27~11-08), lineups·innings·pitching은 있으나 PBP 0 | 원천 의존(릴레이 미수집) |
| `missing_starting_pitchers` | 6 | 2026-08-20 5경기(투구 행 8~14 존재, validation `verified`) + 7-11 올스타 | **즉시 수리 가능 후보** (`backfill_starting_pitchers_from_stats`, 운영 쓰기) |
| `missing_lineups`/`inning_scores`/`pitching_stats` | 1 | 같은 경기 `20260711WEEA0`(올스타) | 상세 재수집 필요 |
| `missing_review_wpa` | 687 | 2024/2025 전 경기와 같은 구조적 패턴 | 구조적 |

2024·2025는 전 경기가 `missing_review_wpa` 하나뿐이고, 2007년 이전은 여러 범주가 함께
빠진 source-limited 구간이다. 즉 신선도 게이트의 큰 수는 **역사·구조적 결손**이고,
최근 시즌의 실제 조치 가능분은 위 표의 42경기다.

### 5.7 Phase 4 진단 (2026-12-22, 읽기 전용)

| 항목 | 실측 | 상태 |
|---|---|---|
| ④ 선발투수 백필 PG 호환 | `is_starting = 1`·`date('now')`·None 바인드 3곳 재현 → TDD 수정 `8c94f678` (9 passed). 운영 드라이런 5경기/5+5 | 코드 FIXED · 데이터 적용은 승인 대기 |
| ② NULL 투수 8행 | 6그룹 전부 미해소: 2011 올스타(EA/WE) 3 · 2012 SK 허준혁 2 · 2022 고우석 1·이승현 2(override가 기존 그룹 id와 충돌) | BLOCKED (근거 부족) |
| ③ 2001 | 공식 기반 진단 0건. 품질 게이트: 타격 19(transactional>cumulative)+1(missing), 투구 6(missing), 팀 투구 7 | 분류 완료 |
| ③ 2015 | 타격 19, 투구 8(6 outs 초과·2 missing), 팀 타격/투구 각 1. `20151016NXOB0` 복구 드라이런은 점수 판독 불가로 NULL 유지 | 부분 |
| 28경기 재검증 | `seed_relay_validation_metrics --season 2026 --dry-run`: 795경기 → verified 786 · unverified 9(정확히 PBP 없는 포스트시즌 9경기) | 승인 시 28경기 해소 가능 |
| `missing_review_wpa` 687 | `daily_review_batch`는 `src/scheduler`·워크플로에 직접 참조가 없지만 daily update 파이프라인(`stats_steps` Step 5)이 호출한다. `리뷰_WPA` 계열 행은 전체 294건(2012~2026) | "구조적 미연결" 주장 기각 |

가설 검증:
- "2001 잔여는 팀코드 정규화 누락" → **지지되지 않음**. 불일치 선수 20명 전부 시즌행 1개이고 코드도 이미 KIA/SS/SSG다.
- 2015는 19명 중 11명이 두 시즌행(MANUAL_RECALC + PROFILE)을 가져 행 선택·중복 문제가 실제로 섞여 있다.
- 동시 수리 때문에 게이트의 cumulative 값이 현재 저장값과 다르다(예: 70608 266 vs 272) — 수치는 이동 스냅샷이다.

### 5.8 승인된 수리 적용 (2026-12-22)

운영자 승인 후 두 쓰기를 수행했고, 각각 백업 → 적용 → **별도 연결 검증** 순서로 닫았다.

| 작업 | 백업 (sha256) | 적용 | 별도 연결 검증 |
|---|---|---|---|
| ④ 2026-08-20 선발투수 5경기 | `game_pitchers_20260820_pre_20261221T172824Z.csv` 5행 `55701ddb…` | `backfill_starting_pitchers_from_stats --start-date 2026-08-20 --end-date 2026-08-20` → games=5, away=5, home=5 | 5/5 경기 모두 `game_pitching_stats`의 `is_starting` 선수와 일치 |
| 28경기 릴레이 재검증 | `game_validation_metrics_pre_20261221T172824Z.csv` 12,243행 `e2e0f296…` | `seed_relay_validation_metrics --season 2026` | 12,243 → 12,274행(+31), 기존 game_id 전부 보존, 2026 verified 787 / unverified 9 |

효과: 2026 완료 경기 중 신뢰 불가 validation을 가진 경기가 **37 → 9**로 줄었다. 남은 9경기는
PBP가 없는 포스트시즌 경기(`20261027HTSS0` … `20261108KTSS0`)로, 원천 접근 제한 때문에
현재 닫을 수 없다(SOURCE_LIMITED).

상태 원장 영향: 수리 후 `state check` = **MATCH**(역행 없음), `observe`로 generation 2 승격.

### 5.9 올스타 수리 계획 (확정안, 드라이런 대기)

현재 상태(2026-12-22 실측): code 6 시즌 행 **1**(`202606`) · EA/WE 경기 **13** 중 **12개가
정규시즌(code 0)** · 2024/2025 올스타 경기 **없음** · 올스타 경기 RAG 청크 code 0 **108** /
code 6 **26** · 의사 팀 시즌 행 선수 타격 11·투구 23, 팀 타격 9·투구 13.

코드 대조로 확정한 계약(수정 전 계획안의 오류 포함):

- **`season_id`는 `year * 100 + code` = `YYYY06`** (예: `202606`)이다.
  `repair_season_classification`(L326·L410)과 `build_rag_index`(`_SEASON_ID_YEAR_MULTIPLIER=100`)가
  같은 규약을 쓴다. 이전 계획안의 `YYYY006`은 12-07 문서의 낡은 서술이었고 **틀렸다**
  (`src/utils/season_classification.py`의 주석도 함께 정정했다).
- `repair_season_classification`은 이미 ALLSTAR를 인식한다(`_is_allstar_game`).
- `backfill_rag_league_type_codes`는 **5개 game-scoped 소스만** 처리한다
  (`GAME_SCOPED_SOURCES`). 나머지 `source_table`의 잔여 code 0은 별도 집계가 필요하다.
- ALLSTAR는 `_INDEXED_SEASON_TYPE_CODES`에 없으므로 신규 재인덱싱 대상이 아니다
  (기존 청크의 메타데이터만 정본 코드로 정합하는 정책 유지).

단계(의존성 A → B → C → E, D는 별도):

| 단계 | 범위 | 방법 | 검증 |
|---|---|---|---|
| A | 시즌행 12 + 경기 재지정 12 | `repair_season_classification --year Y --json` 우선, 안 되면 백업 있는 직접 SQL | code6 시즌 13, EA/WE 경기 전부 code6 |
| B | RAG 메타 | `backfill_rag_league_type_codes`(5소스) + source_table별 잔여 code 0 집계 | 올스타 경기 청크 전부 code6 |
| C | 의사 팀 시즌 행·오염 선수 행 | 현재 DB 기준 재도출 → 행 단위 백업 → 정리 → 팀 재집계 | 선수 PA == 팀 PA, 2026 게이트 PASS |
| D | 2024/2025 2경기 + `20260711WEEA0` 상세 결손 | 크롤(원천 차단 시 SOURCE_LIMITED) | 경기·시즌행·청크 존재 |
| E | 전체 | 회귀 팩·품질 게이트·**state 수리 지문 등록** | 재발 감지 가능 |

A의 선행 확인: `SEASON_DATE_RULES`는 **2023–2026만** 보유한다. 따라서 2010–2019·2022는
스크립트 dry-run이 "No complete season calendar"로 계획을 못 낼 가능성이 크고, 그 경우
대안은 ① 역사 달력 규칙 추가(근거 데이터 필요) ② 백업 있는 직접 SQL 중 하나다.

실측 갱신 (2026-12-22, 자격증명 복구 후):

- `YYYY06`(year*100+6) 시즌 id 12개는 **충돌 없음**. `202606` 선례는 `start_date`/`end_date`가 NULL이다.
- `repair_season_classification --year 2010 --json` → **"No complete season calendar for 2010"**.
  `SEASON_DATE_RULES`는 2023–2026만 보유한다. 따라서 A는 12-07 선례대로 **백업 있는 직접 SQL**로
  수행한다(시즌행 12개, start/end NULL, `game.season_id` 재지정 12경기).
- B 드라이런: **pending 0** (A 적용 전에는 경기와 청크가 모두 code 0이라 일치한다). A 이후에
  `backfill_rag_league_type_codes`가 5개 소스의 code 0 청크를 대상으로 잡는다.
- 올스타 경기 RAG 청크 분포(code 0 / code 6): `game` 11/1 · `game_lineups` 18/0 ·
  `game_inning_scores` 9/0 · `game_play_by_play` 43/12 · `game_highlights` 0/14 ·
  `game_summary` 32/0 · `game_metadata` 3/0 · `game_flow_summary` 3/0.
  합계 **code 0 = 119 · code 6 = 27**. 5개 game-scoped 소스 밖의 레거시 38청크는
  별도 메타데이터 갱신이 필요하다.

### 5.10 올스타 A/B 적용 결과 (2026-12-22)

**A 적용** (`data/audit_20261221/apply_allstar_stage_a.py`, 직접 SQL):
- `kbo_seasons` 12행 삽입(`201006`…`202306`, 이름 올스타전, 날짜 NULL) + `game.season_id` 12경기 재지정.
- 백업: `kbo_seasons_pre_allstar_20261222T035401Z.csv` sha256 `80c939b0…`,
  `game_allstar_seasons_pre_20261222T035401Z.csv` sha256 `32ac82d1…`.
- 별도 연결 검증: code6 시즌 **13**, EA/WE 경기 **13/13** code6, 가드 불일치 **0**.
- `repair_season_classification`은 2010–2019·2022 달력이 없어 쓸 수 없었다(2023–2026만 보유).

**B 적용** (`backfill_rag_league_type_codes --apply`, `RAG_INDEX_ALLOW_WRITE=1`):
- A 이전 pending 0 → A 이후 **pending 81** → 적용 **updated 81**.
  백업 `data/repair_backups/rag_league_codes_20261222T125433.csv`.
- 적용 후 5개 game-scoped 소스는 전부 code6(108청크): game 12 · highlights 14 · inning 9 ·
  lineups 18 · pbp 55.
- **잔여 레거시 38청크**(스크립트 범위 밖) → 2026-12-22 승인 후 갱신 완료:
  `game_summary` 32 · `game_metadata` 3 · `game_flow_summary` 3.
  백업 `rag_allstar_legacy_pre_20261222T070239Z.csv` sha256 `82a640b5…`, 가드 UPDATE rowcount 38.
  별도 연결 검증: **올스타 경기 청크 146건 전부 code 6, code 0 = 0**.

### 5.11 C 재분석 (2026-12-22, 읽기 전용)

후보 리포트 `data/audit_20261221/allstar_c_contamination_candidates.csv` (2,774행):

| 분류 | 행 | 의미 |
|---|---|---|
| 순수 오염 | **1,236행**(155명: 타격 73 · 투구 82) | 선수 합계 = 정규시즌 게임 합 + 올스타 게임 합 |
| 복수 행 검토 | 1,452행 | 합계가 어느 쪽과도 정확히 맞지 않는다 |
| 정상 | 86행 | 합계 = 정규시즌 게임 합 |

- 순수 오염 155명 **전원이 복수 시즌행**을 가진다(평균 약 8행). 어느 행에서 ASG분을 빼야
  하는지는 행 단위로 정해야 하므로 단순 일괄 차감은 금지된다.
- A 적용 후 품질 게이트 재측정: 2015는 `batting` 19→**0**, `pitching` 8→**0**,
  `team_batting` 1→**0** (ASG가 정규시즌 거래 합계에서 빠진 효과). 2010·2023은
  `team_pitching`만 남아 불변.
- 권고(별도 승인): 검증기의 정본 행 선택 규칙으로 선수당 1행을 확정 → 행 단위 백업 →
  순수 오염만 ASG 라인 차감 → 팀 재집계 → `선수 PA == 팀 PA` 검증. 복수 행 검토 1,452행은
  수동 판정 대상으로 남긴다.

### 5.12 C 적용 결과 (2026-12-22)

C의 자동 확정 가능분만 적용했다.

- 순수 오염 155명 중 **13명(14행)** 만 올스타 몫 행을 고유하게 식별했다
  (EA/WE 의사 팀 행 합계 = ASG 합계 9명, 단일 행 = ASG 값 4명).
- 백업 `player_season_batting_allstar_c_pre_20261222T080118Z.csv`(5행) sha256 `2edbbeba…`,
  `player_season_pitching_allstar_c_pre_20261222T080118Z.csv`(9행) sha256 `f4a4ad03…`.
  가드(id + 값 + 팀) 삭제 rowcount 14 → 별도 연결 검증 **13/13 선수 시즌합 == 정규시즌 게임합**.
- **남은 142명**(모호 140 + 복수행 부분합 2)은 어느 행이 올스타 몫인지 데이터로 확정할 수
  없다. 추가 조치 선택지: ① 수동 검토 ② 정규시즌 게임 근거로 재계산·행 통합(대규모)
  ③ 현 상태 수용. 별도 결정이 필요하다.
- `team_season_batting`/`team_season_pitching`의 EA/WE 행 22개도 아직 남아 있다.

### 5.13 2026 팀 재집계 (2026-12-22)

- 근거: `recalc_team_stats`는 선수 시즌 행에서 팀을 집계하므로, 먼저 드라이런으로 2026에
  EA/WE 의사 팀이 계획되지 않음을 확인했다(21팀 행). 역사 시즌은 EA/WE 선수 행이 남아
  있어 같은 조치를 바로 적용할 수 없다.
- 백업: `team_season_batting_2026_pre_recalc_20261222T080426Z.csv`(11행) sha256 `0d426517…`,
  `team_season_pitching_2026_pre_recalc_20261222T080426Z.csv`(10행) sha256 `0c4da09e…`.
- 적용: `recalc_team_stats --season 2026 --type all --save` (팀 타격·투구 upsert, exit 0).
- 결과: `quality_gate_check --year 2026` **전 항목 PASSED (exit 0)**.
  이전 team_batting 9 · team_pitching 2 mismatch → **0**.
- 회귀 팩(`--year 2026`): 실패 2건은 2026 범위 밖/동시 수리 영향이며 재집계로 인한 신규
  실패는 없다. `game_duplicate_identifiers` 1건(`20150708HTNX0`)은 병행 세션이 12-21에
  만든 `game_id_aliases` 작업의 결과로, 이 작업과 무관해 건드리지 않았다.

### 5.14 역사 시즌 의사 팀 정리·재집계 (2026-12-22)

- 드라이런으로 `recalc_team_stats`가 EA/WE를 제외하지 않음을 확인(선수 행에서 팀을 집계) →
  팀 행만 지우면 재생성되므로 **의사 팀 선수 행을 먼저 정리**했다.
- 백업(sha256): `player_season_batting_pseudo_pre_…`(8행) `5652ee05…` ·
  `player_season_pitching_pseudo_pre_…`(16행) `fd0dbd69…` ·
  `team_season_batting_pseudo_pre_…`(9행) `7de362ad…` ·
  `team_season_pitching_pseudo_pre_…`(13행) `f3a61f25…` ·
  `team_season_batting_seasons_pre_recalc_…`(157행) `2519ea69…` ·
  `team_season_pitching_seasons_pre_recalc_…`(174행) `c92aa21a…`.
- 삭제: 의사 팀 행 46개(선수 24 · 팀 22). 15개 시즌(2010–2019·2022–2026) 재집계, 전부 exit 0.
- 품질 게이트 전후: **12시즌 개선 · 2시즌 동일 · 1시즌만 악화**.
  - 2026은 이미 전 항목 PASSED.
  - 2018은 `team_pitching` 1 → `batting` 2. 그 2건은 `Missing cumulative record`이며
    대상 선수(63248·77927)는 정규시즌에 각 14·5회 출전했으나 전부 0 PA(대수비·대주자)다.
    삭제 전의 올스타 전용 행도 정규 기록이 아니었으므로 데이터 손실은 아니고,
    누적 행 부재를 게이트가 표시한 것이다.
- EA/WE 행 잔여: **0**.

### 5.15 ② 수용 결정과 ③ `missing_review_wpa` 분석 (2026-12-22)

**② 오염 142명: 현 상태 수용 (권고 채택)**. 합계가 `정규 + 올스타`임은 확인됐지만
어느 행이 올스타 몫인지 데이터로 확정할 수 없고, 대규모 행 통합은 별도 설계가 필요하다.
13명(14행)은 이미 정리·검증됐다.

**③ `missing_review_wpa`**:

- 게이트는 `game_summary.summary_type == "리뷰_WPA"`를 전 경기에 기대한다
  (`freshness_gate._check_review_summary`).
- 실제 `리뷰_WPA` 행은 **283개**(19,534 완료 경기 대비 1.5%)이고 2012~2026에 흩어져 있다
  (2020년 157 · 2026년 111 등).
- 생성기 `daily_review_batch`는 같은 이름을 쓰며 daily update 파이프라인 Step 5가 호출한다.
  즉 **이름 불일치가 아니라, 이 요약을 역사 전체에 생성한 적이 없는 것**이 원인이다.
- 권고: ⑴ 앞으로의 경기에 대해서는 파이프라인 보장을 확인·유지하고 ⑵ 역사분은 명시적
  정책(예: 도입 시점 이전은 known limitation, 게이트는 최근 창만 검사)으로 분리한다.
  **전체 백필(약 1.9만 경기 재생성)은 비용 대비 근거가 없다.**
- 코드 변경은 지금 `freshness_gate`가 병행 세션에 의해 리팩터링 중이므로 그 작업이
  끝난 뒤 별도로 진행한다(현재는 문서화만).

### 5.16 ④ kbo_readonly 권한 복구 (2026-12-22)

- 실측: 역할은 로그인·스키마 USAGE·DB CONNECT 가능하나 테이블 SELECT **0/104**.
- 승인 후 적용한 DDL:
  `GRANT SELECT ON ALL TABLES IN SCHEMA public TO kbo_readonly;`
  `ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO kbo_readonly;`
- 별도 연결 검증(`kbo_readonly`): **104/104 테이블 읽기 가능**, 표본
  `game=26,526 · kbo_seasons=405 · rag_chunks=380,781 · schema_migrations max=73`.
- 롤백: `REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM kbo_readonly;` +
  기본 권한 REVOKE. 적용 결과 전체 스키마 SELECT이므로 민감 테이블 포함 범위는
  운영 정책상 검토 대상으로 남긴다.

### 5.17 D 작업 계획: 2024/2025 올스타 + 2026 올스타 상세 (2026-12-22)

**D0 원천 가용성 (완료, 읽기 전용)**

| 확인 | 결과 |
|---|---|
| 2024/2025 올스타 `game` 행 | 없음 |
| `raw_source_snapshots` 581건 중 해당 날짜/경기 | **0** |
| `crawl_evidence` 3,005건 중 해당 날짜/경기 | **0** |
| 로컬 캐시 파일 | 없음(`data/crawl_evidence`에 4개뿐) |
| DLQ | `20260711WEEA0` 1건 `ignored` |
| Naver `api-gw` | 차단(2026-12-14 확정) |
| KBO 공식 | robots 전면 차단 |

→ 결론: **현재 D는 SOURCE_LIMITED**다. 원천 접근 없이는 경기·상세를 만들 수 없다.

**D1 `20260711WEEA0`(2026 올스타) 상세**

- 현황: `game` 점수 10:2, `game_events` 131, `game_play_by_play` 709,
  `game_batting_stats`/`game_pitching_stats`/`game_lineups`/`game_inning_scores`/`game_summary` **0**,
  선발 투수 NULL.
- 경로 검토: ①원천 재수집(Naver 차단 해제 필요) ②기존 PBP에서 박스스코어 파생 도구는
  저장소에 없다(확인) ③부분 수용(이벤트/PBP만 있는 상태로 known limitation 기록).
- 권고: **③으로 기록하고 ①이 가능해지면 재수집**. ②는 도구 신설이 필요해 범위 밖.

**D2 2024/2025 올스타 2경기**

- 필요한 것: 경기 행, 시즌 행(`202406`/`202506`), 선수·팀 시즌 행, 재집계.
- 기존 경로(12-07 절차): 스케줄 payload 저장 + 캐시 레코드 상세 수집 → `crawl_and_save_game_details`.
- 현재 차단. 해제 시 절차:
  1. `crawl_schedule --year Y --month M`로 경기 행 확보(또는 스냅샷 replay)
  2. `collect_games --game-ids <ASG>`로 상세 수집
  3. `kbo_seasons`에 `YYYY06` 올스타 시즌 생성, 경기 재지정
  4. `recalc_season_stats`/`recalc_team_stats` 후 게이트 확인
- 대안: 운영자가 원본 JSON을 제공하면 `kbo snapshot replay --persist`(가드 2종) 경로를 쓸 수 있다.

**D3 검증 · 원장**

- 경기·상세 행 수, EA/WE 팀 행 0, 2024/2025 품질 게이트, `state check`(수리 지문 등록).

**승인 단위**: 현재 D0만 완료다. 차단 해제 후 D2 수집(운영 쓰기)과 D1 재수집에 각각 승인이 필요하다.

### 5.18 후속 정리 계획 (Stage B, 승인 대기)

C 이후 남은 정리(placeholder 시즌 행 · EXACT 선수 시즌 행 차감 · RAG 정합 · EA/WE 잔여 행 ·
파생 테이블)는 별도 문서 `Docs/references/ALLSTAR_STAGE_B_PLAN_20261222.md`에 승인 단위 B1~B7로
정리했다. 요지:

- 최신 읽기 전용 감사(2026-12-22 20:53 KST): EXACT는 **147 선수 시즌 행**(타격 89 / 투구 58, 110명)과
  **placeholder 9행**으로 나뉜다. REVIEW 291행은 자동 처리하지 않는다.
- `player_id >= 900000`은 placeholder 정의가 아니다(합성 테스트 선수·정상 팀 선수가 섞인다).
  placeholder는 "정규 등판 0 + team NULL + 올스타 게임만 참조"로 정의한다.
- §5.15의 "142명 현 상태 수용"은 경기 레벨 CSV(전체 행 합계)에 근거하고, 이 감사는 시즌 행 단위라
  측정 대상이 다르다. EXACT 110명 중 69명만 겹치고 43명은 겹치지 않는다. 제안은 식별 가능한 147행만
  정리하고 나머지는 오차 상한을 명시한 채 수용을 유지하는 것이다.
- 현재 블로커: `bega_prod_user` 인증 실패(`password authentication failed`, 6회 재시도 동일).
  DB 복구 전에는 어떤 쓰기도 시작하지 않는다.

### 5.18 P5-1~P5-3 결과 (2026-12-22)

**P5-1 Wayback 올스타 교차검증** (KBO HISTORY 스냅샷, 운영 KBO 직접 접속 없음)

| 연도 | 아카이브 | DB | 판정 |
|---|---|---|---|
| 2010 | 웨스턴 8 : 9 이스턴 (대구) | NULL:NULL, CANCELLED | **불일치** |
| 2011–2019 | 4:5 · 2:5 · 4:2 · 13:2 · 6:3 · 4:8 · 13:8 · 10:6 · 9:7 | 동일 | 일치 9 |
| 2022–2023 | 6:3 · 4:8 | 동일 | 일치 2 |
| 2024–2025 | 나눔 4:2 드림 · 드림 6:8 나눔 | 경기 없음 | 결손 확인 |
| 2026 | 스냅샷 범위 밖 | WE 10:2 EA | 미검증 |

→ 신규 결함 후보: `20100724WEEA0`이 공식 연혁과 달리 `CANCELLED`·점수 NULL.

**P5-2 NULL 투수 8행 근거 조사** (같은 시즌 다른 투구 행 수로 후보 비교)

| 그룹 | 후보 중 근거 보유 | 판정 |
|---|---|---|
| 김선우 (2011) | 78232(LG)만 29행 | **단일 근거** |
| 로페즈 (2011) | 79644(KIA)만 29행 | **단일 근거** |
| 정대현 (2011) | 71801(LT) 66 · 60264(KT) 6 | 모호 |
| 허준혁 (2012, 2행) | 79535(LT) 13 · 74556(LT) 5 | 모호 |
| 고우석 (2022) | 67119(LG) 64 · 2383(LG) 5 | 모호 |
| 이승현 (2022, 2행) | 51454(SS) 63 · 60146(SS) 53 | 모호(동명·동팀) |

→ 쓰기 없음. 단일 근거 2행만 override 후보이고, 나머지 6행은 생년월일·유니폼 등 외부 근거가 필요하다.
`player_basic.birth_date`가 전 후보 NULL이라 추가 변별이 불가능했다.

**P5-3 2001/2015 재분석**

- **2015: 완전 해소** (`quality_gate_check --year 2015` exit 0). 12-22 역사 재집계의 효과다.
- **2001: 1행만 잔여** (`pitching`, player 2453, cumulative 86 vs transactional 145 outs).
  12-21의 33건(타격 20·투구 6·팀 투구 7)에서 대폭 감소했으며, 이는 이번 세션이 아닌 병행 수리의 결과다.
  수리하려면 게임 근거(145아웃)로 시즌 행을 갱신해야 하며 운영 쓰기다.

**자격증명 참고**: 2026-12-22 21:00 KST경 `bega_prod_user` 인증이 다시 실패했다(`.env` 03:09 이후 미변경,
`kbo_readonly`는 정상). 이 감사는 GRANT 이후 가능해진 `READONLY_DB_URL`로 수행했다.

### 5.19 `20100724WEEA0` (2010 올스타) 조사 (2026-12-22, 읽기 전용)

실측:

- `game`: 시즌 `201006`, WE vs EA, 점수 NULL, **CANCELLED**, 투수 NULL.
- `game_metadata`: 구장 **JAMSIL(잠실)**, 시작/종료 시각 NULL, `capture_metadata`에
  `source_name=kbo_schedule_archive`, `game_status=UNRESOLVED_MISSING`,
  `note=Automatic provenance backfill for historical/cancelled schedule records` (2026-08-15 이력).
- 상세 테이블 7종 전부 **0행**, `correction_audit_trail` 0행, DLQ 0행.
- KBO 공식 연혁(Wayback): **2010.7.24 대구구장, 웨스턴 8 : 9 이스턴, 관중 10,000** → 경기는 성립했다.

진단: 상세가 한 번도 수집되지 않은 일정 행이 "상세 없음" 로직으로 CANCELLED가 됐고,
구장 메타데이터도 공식 연혁과 다르다. 감사 이력이 없어 상태 변경의 주체는 특정되지 않는다.

제안 수리(승인 필요, 아직 미실행):

1. `CANCELLED → UNRESOLVED_MISSING`으로 되돌려 수집 대상으로 만든다(경기가 성립했다는 근거가 있다).
2. 점수는 **쓰지 않는다** — 박스스코어 없이 8:9를 쓰면 지어낸 정밀도가 된다. 아카이브 값은 검증 기준으로만 둔다.
3. 구장 메타데이터 정정은 별도 판단(원천 라벨 근거가 약함).
4. 상세 수집은 원천 접근(STATIZ 세션/유료 API/공식 문의)이 필요하다.

### 5.20 P5-4 쓰기 배치 결과 (2026-12-22)

| # | 작업 | 결과 |
|---|---|---|
| a | `20100724WEEA0` `CANCELLED → UNRESOLVED_MISSING` (점수 미기록) | **적용·검증** (rowcount 1). 백업 `game_20100724WEEA0_pre_20261222T141140Z.csv` sha256 `743b3565…` |
| b | NULL 투수 2행: 김선우→78232, 로페즈→79644 | **적용·검증** (rowcount 1+1). 백업 `gps_null_pid_2011_pre_20261222T141140Z.csv` sha256 `50ad0465…`. NULL 투수 **8 → 6** |
| c | 2001 선수 2453 아웃 86 → 145 | **실행하지 않음** — 두 시즌 행(LG 59 + SSG 86)이 합 145로 게임 합계와 정확히 일치한다. 한 행을 145로 쓰면 이중 계상(204)이 된다. 실제 문제는 검증기가 선수당 1행만 고르는 것 |
| d | 고아 런 16154 정리 | **불필요** — 이미 `failed`로 종료됨(12-21 22:30) |

c의 진짜 성질: `player_season_pitching`에 LG·SSG 두 팀 행이 있고 합이 게임 근거와 같다.
이는 데이터 손실이 아니라 **검증기의 행 선택 규칙 한계**이며, 코드 측 별도 검토 대상이다.

### 5.21 시즌 게이트 mismatch 40건 전수 분류와 백필 드라이런 (2026-12-23)

45시즌 착시 진단: `multi_team_illusion`은 **1건뿐**(2001/2453, LG 59+SSG 86=145). 따라서
`_cumulative_map` 계약은 바꾸지 않고 한계를 문서화한다(코드 리팩터링 기각).

전수 덤프(`data/audit_20261223/mismatch_dump.json`, 40건):

| 분류 | 건수 | 근거 |
|---|---|---|
| 2011 타격 AGGREGATED 과소 누적 | 18 | 저장 PA가 게임 합보다 3~5 작다 |
| 누적 시즌 행 없음 | 7 (타격 4·투구 3) | 2017 박성한, 2018 함덕주·장필준, 2023 고우석, 2007 신승현, 2014 박정배, 2025 서진용 |
| 불가능 투구 결정 | 6 | 정재훈 2007(W+L+S+H 932>84), 양현종 2014/2016/2017 GS>G, 박세웅 2017/2023 GS>G |
| 투구 아웃 과소/불일치 | 9 | 2001 이승호(착시 1) + 2011 4 + 김태혁 2012/2013/2020 + 김성현 2011 |

`backfill_season_totals_from_game_rows` 드라이런(쓰기 없음):
- **타격 18행 갱신 예정** (2011, 하한 수리만: `max(stored, game_sum)`).
- 스킵 8건: 누적 시즌 행 없음 4(타격 1·투구 3, `--create-missing` 별도 승인),
  `innings_pitched`가 게임 합과 모순 4(2009 94364, 2013 76430, 2018/2019 68703).
  후자는 `innings_outs`를 올리면 `innings_pitched`와 어긋나므로 별도 판단이 필요하다.
- 적용에는 `--apply` + `KBO_ALLOW_SEASON_TOTALS_BACKFILL=1`이 필요하다(아직 미실행).

### 5.22 IP 모순·불가능 결정 원인 조회 (2026-12-23, 읽기 전용)

**IP 모순 4건** (저장 시즌 값 vs 정규시즌 게임 합계)

| 선수/시즌 | 저장 IP | 저장 outs | 게임 근거 | 판정 |
|---|---|---|---|---|
| 전준호 2009/94364 | 40.0 | NULL | 1G / 10 outs | 시즌 행이 게임 근거와 전혀 불일치 — 신원/파싱 의심 |
| 김태혁 2013/76430 | 28.33 | 77 | 16G / 82 outs | 세 값이 서로 불일치(IP 28.33 = 85 outs) |
| 박성웅 2018/68703 | 18.67 | NULL | 1G / 1 out | 게임 코퍼스 부족 |
| 박성웅 2019/68703 | 38.33 | NULL | 5G / 16 outs | 게임 코퍼스 부족 |

**불가능 결정 6건** (게이트가 지목한 행만; 동명이인 행 제외)

| 선수/시즌 | 시즌 G/GS/W/L/SV | 게임 G/GS/W/L/SV | 원인 |
|---|---|---|---|
| 정재훈 2007/73241 | 84/2/105/56/**771** | 11/1/2/0/3 | FV 누계 스냅샷 합산 손상(§3.10) |
| 양현종 2014 | 29/**30**/16/8 | 29/29/15/7 | GS +1 |
| 양현종 2016 | **31**/32/10/12 | 32/32/8/11 | G −1 |
| 양현종 2017 | **31**/**33**/20/6/1 | 33/32/17/6/1 | G −2, GS +1, W +3 |
| 박세웅 2017 | **28**/29/9/7 | 29/29/9/7 | G −1 |
| 박세웅 2023 | 27/**28**/9/7 | 27/27/0/0 | GS +1 (게임 decision 공백) |

**판정(쓰기 없음)**: 2013·2014·2016·2017은 부분 코퍼스라 게임 근거로 단정할 수 없고,
게임 `decision` 컬럼이 비어 있어 공식 시즌 W/L을 덮어쓰면 손상된다(양현종 2017 공식 20승
vs 게임 17승). 정재훈 2007은 basic2 원천 없이는 닫히지 않는다(SOURCE_LIMITED).
유일하게 근거가 있는 것은 **2023 박세웅 GS 28→27**(2023 코퍼스 완전)이며, 적용 여부는
미결이다.

### 5.23 A1·A2 적용 결과 (2026-12-23)

| 작업 | 결과 | 백업 |
|---|---|---|
| A1 2011 타격 백필 | `--apply` 29행 갱신(타격 18 + 투구 11), 생성 0, 스킵 8. 드라이런 계획과 정확히 일치 | `season_totals_backfill_20261223T005703.csv` sha256 `65386c39…` |
| A2 2023 박세웅 `games_started` | 28 → **27** (가드 rowcount 1), 재조회 27/27 | `psp_2023_64021_pre_20261222T155723Z.csv` sha256 `d185881d…` |
| 2011 팀 롤업 | 재집계 8+8 upsert(exit 0) | `team_season_batting_2011_pre_…` `7ed6e0e1…`, `team_season_pitching_2011_pre_…` `0cd6eed5…` |
| 2011 게이트 | `pitching: 1`만 잔여(이미 문서화된 부분 코퍼스 항목). 타격·팀 항목은 해소 | — |

### 5.24 ①·② 판정과 ③ 리뷰 WPA 정책 반영 (2026-12-23)

**① 2011 투구 잔여 = 김성현(78353)**: 시즌 행 2개가 중복이다
(`LG`/canonical `KH`/`MANUAL_RECALC` 333아웃 + `KH`/`AGGREGATED` 333아웃). 게임 근거는 343아웃.
수리는 "중복 1행 제거 + 343 갱신"이며 2011 코퍼스 신뢰도 확인이 선행되어야 한다(미실행).

**② 0-PA 3명**: 함덕주(2018, 3경기)·장필준(2018, 1경기)·고우석(2023, 1경기)은 전부
`0 PA/0 AB/0 H`의 출전 기록이다. 0으로 채운 타격 시즌 행은 정보가 없으므로 만들지 않는다.
실제 기록인 4건(박성한 4 PA, 신승현 3아웃, 박정배 105아웃, 서진용 4아웃)만
`--create-missing` 후보로 남긴다(미실행, 별도 승인).

**③ `missing_review_wpa` 정책 반영 (`f1d80813`)**:
- 원인: `daily_review_batch`는 **신뢰 릴레이 경기**만, **당일 처리분만** 생성하며 백필이 없다.
  실측 `리뷰_WPA` 283행(19,534경기), 2026년 8~10월 111행 등.
- 결정: 신선도 게이트의 리뷰 WPA 부재 검사를 **최근 30일**로 한정한다
  (`REVIEW_WPA_WINDOW_DAYS`, `src/services/freshness_gate.py`). 30일 밖은 known limitation.
  날짜를 읽을 수 없는 경기는 종전대로 검사한다(건너뛰지 않는다).
- 검증: 신규 3건(최근/경계 30일/31일) + 기존 49건 = **52 passed**, ruff clean.
  2026-11-11 스코프 실행은 `ok=True`, 이슈 0(변경 전에는 리뷰 WPA가 잡혔다).

### 5.25 누적 행 4건 생성 결과 (2026-12-23)

- 드라이런 계획 4건과 정확히 일치: 2017 박성한(4 PA), 2007 신승현(3아웃), 2014 박정배(105아웃),
  2025 서진용(4아웃). `0-PA` 3명은 계획에 없었다.
- 적용: 두 가드(`KBO_ALLOW_SEASON_TOTALS_BACKFILL=1` + `KBO_ALLOW_SEASON_ROW_CREATE=1`)로
  4행 생성. 백업 `season_row_create_20261223T011023.csv`.
- 기존 동명 행은 전부 **FUTURES/KBO2**라 새 REGULAR 행과 소스 우선순위 충돌이 없다.
- 게이트: 2017 타격 불일치 **0**(투구 2 잔여) · 2025 선수 불일치 **0**(팀 투구 1) ·
  2007 투구 1 · 2014 투구 1 + 팀 투구 1.
- **팀 롤업은 저장하지 않는다(드라이런 검토 결과)**: 2014 SSG 팀 3,252 → 선수 3,357아웃(+105),
  2025 SSG 4,638 → 4,642(+4)로 올라가지만, 전체 재집계는 공식 승/패(2014 65/70, 2025 76/68)를
  선수 합(73/82, 46/31)으로 **덮어쓴다**. IP 소폭 정합보다 결정 열 손실이 크다.
- 주의: 2007·2014·2017은 재수집 대상이 아니던 시즌이라 생성 값은 게임 코퍼스 기준 **하한**일 수 있다.

### 5.26 EA/WE 의사 팀 RAG 청크 lifecycle 정리 (2026-12-22)

- 실측: `team_standings_daily` EA/WE 청크 **322**(2022 162·2023 160, 전부 `league_type_code=0`,
  임베딩 보유)의 원천 행은 **0행** → 순수 고아. `teams` EA/WE 청크 **2**(마스터 행은 존재하나
  `is_active=false`).
- 백업 `rag_ea_we_standings_pre_20261222T163106Z.csv` 324행 sha256 `9a74ba20…`.
- 적용: `ACTIVE → DELETE_PENDING`(rowcount 324) → `DELETE_PENDING → DELETED`(324), 직접 DELETE 없음.
- 별도 연결 검증: 대상 324건 **전부 DELETED**, ACTIVE 0.
- 롤백(필요 시): 백업 CSV의 id로
  `UPDATE rag_chunks SET index_status='ACTIVE', updated_at=now() WHERE id = any(:ids) AND index_status='DELETED';`

### 5.27 REVIEW_TEAM 144행 재분류 (2026-12-22, 읽기 전용)

원 분석(32쌍)의 산출물이 없어, `franchise_ids_for_code`(team_franchises 정본)로 **새로**
분류했다. 결과 CSV `data/audit_20261223/multi_row_reclassification.csv`.

| 수준 | 분류 | 수 |
|---|---|---|
| 행(144) | same_franchise / null_canonical / distinct_franchises | 38 / 83 / 23 |
| 그룹(121) | same_franchise_label / needs_null_fill / hold_distinct_franchise | 22 / 76 / 23 |
| 교차 팀 쌍 | retirable_same_franchise / hold_distinct_franchise | **36** / 13 |

- `null_canonical` 83행(그룹 76)이 최대 버킷으로, `team_code`는 있으나 `canonical_team_code`가 비어 있다. 은퇴 전에 NULL 보강이 필요하다.
- 단순 프랜차이즈 일치만으로는 **36쌍을 은퇴 가능**으로 판정한다. 그러나 기존 분석은 증거 없는 **36쌍을 HOLD**하고 32쌍만 은퇴했다. 즉 이 규칙은 더 공격적이며, 그대로 쓰면 안 된다.
- 결론: 32쌍 목록·분기 스크립트 없이 은퇴를 결정하지 않는다. 재분류는 검토용 후보표로만 쓴다.

### 5.28 32쌍 산출물 입수 결과 (2026-12-22, 읽기 전용)

다른 프로젝트 체크아웃에서 결정 CSV를 찾았다:
`KBO_platform/bega_AI/reports/cross_team_duplicate_decisions.csv` (77행).

- **결정 분포**: `REVIEW_REQUIRED` **73** · `KEEP_BOTH_TRADE` **4** · RETIRE 결정 **0**.
- 유지 4쌍: 데이비슨 2026(KH/NC) · 하주석 2026(HH/KIA) · **이승호 2001(LG/SSG)** · 이형범 2026(HH/KIA).
  이승호 2001이 두 팀 경기로 인정돼 §5.21의 착시 판정과 일치한다.
- evidence bucket: `same_franchise` **36** · `multi_game_team` 37 · `one_game_team` 4.
- `same_franchise` 36쌍은 실제 선수가 아니라 **합성 플레이스홀더**다:
  `타자대표_YYYY`/`투수대표_YYYY`, 1983–2000, 전부 `DB→OB`, 통계 `EXACT`, RAG 청크 각 1(총 36).
- `rag_action`은 전부 `NONE`이고, 은퇴 실행 백업 디렉터리(`reports/cross_team_retire`)도 없다 →
  **은퇴는 아직 한 건도 실행되지 않았다**.
- "32쌍"은 이 CSV에 기록된 결정이 아니다. `36 − 4 = 32`라는 재구성은 그럴듯하지만 증명되지 않았다.

결론: 32쌍을 실행하려면 (1) 은퇴 대상 집합을 승인하고 (2) 결정을 CSV에 기록한 뒤
(3) bega_AI의 `retire_cross_team_duplicates.py`를 그 프로젝트의 DB URL로 실행해야 한다.
이는 KBO_playwright 밖의 저장소·DB이므로 명시적 지시 없이 수정하지 않는다.

### 5.29 은퇴 실행의 DB 접근 실측 (2026-12-22)

- Docker가 이 Mac에서 사용 가능해졌고 AI 스택 컨테이너가 실행 중이다.
- `ai-chatbot` 컨테이너 환경: `AI_BASEBALL_DB_URL` = `host.docker.internal:57186/bega_dev`,
  `POSTGRES_DB_URL` = `postgres:5432/bega_backend`(로컬 55437로 게시).
- 은퇴 스크립트 드라이런은 **36개 은퇴 대상을 정확히 로드**했다(REVIEW_REQUIRED 37·KEEP 4 무시).
- 그러나 `127.0.0.1:57186`은 TCP만 열려 있고 **PostgreSQL 핸드셰이크가 타임아웃**한다
  (15432 SSH 터널과 같은 유형). 따라서 preflight·백업·전이는 아직 실행할 수 없다.
- 원인 확정: 57186 터널은 `-L 127.0.0.1:57186:100.81.73.13:5432`로 **2026-11-20에 이전된 구 호스트**를
  가리킨다. 새 호스트 `100.108.105.65`는 5432(bega_prod)만 노출되고 5435(bega_dev)는 닫혀 있다.
- 해결(운영자): 터널을 `100.108.105.65:5435`로 재지정하거나 살아 있는 `AI_BASEBALL_DB_URL`을 제공한다.
  기존 터널 프로세스는 다른 세션 소유이므로 종료·수정하지 않는다.
- 그때 같은 드라이런 → `--apply` → `finalize-pending` 순서로 진행한다.

### 5.30 32쌍 스레드 마감: 운영은 깨끗, 중복은 bega_dev에만 (2026-12-22)

- 점프 호스트(`158.179.192.116`)에서 `100.108.105.65`의 **5435는 CLOSED, 5432만 OPEN**.
  따라서 57186 터널을 재지정해도 `bega_dev`에 닿을 수 없다(호스트 측 노출 변경 필요).
- 운영 DB(5432, `bega_prod`) 실측: 은퇴 대상 36행(OB)은 **0/18 + 0/18로 전부 부재**,
  생존 행(DB)은 18+18 모두 존재. 즉 **운영은 이미 정리된 상태**이고 합성 플레이스홀더
  중복은 `bega_dev` 스냅샷에만 남아 있다.
- 결론: 이 스레드는 "운영 영향 없음, dev 정리 대기"로 마감한다. `bega_dev` 정리는
  5435 노출, 살아 있는 `AI_BASEBALL_DB_URL`, 또는 로컬 복원본이 준비될 때 실행한다.

### 5.31 NULL 투수 6행 외부 근거 대조 (2026-12-24, 읽기 전용)

2011 올스타 로스터(보도/위키 아카이브) 실측: **정대현=SK, 김선우=두산, 로페즈=KIA**.
`player_basic.team`은 시즌 소속이 아니므로 후보 팀 라벨만으로는 판정할 수 없다. 대신 후보별
게임 행의 시즌 범위·행 수를 대조했다.

| 선수 | 후보(시즌 범위, 행) | 판정 |
|---|---|---|
| 로페즈 | 79644 (KIA, 2011 29행) | 로스터와 **일치** |
| 김선우 | 78232 (2008–2014, 175) · 3677 (행 없음) | 데이터 보유 후보는 78232뿐. 로스터 팀(두산)과 라벨(LG)이 다르나 `player_basic.team`이 시즌 소속이 아닌 탓 |
| 고우석 | **67119 (2017–2026, 397)** · 2383 (2022, 5) · 73629 (2003–2012, 41) | **강하게 지지** (장기 LG 경력) |
| 정대현 | 71801 (2001–2016, 694) · 60264 (2010–2020, 146) | 모호(둘 다 겹침) |
| 허준혁 | 79535 (2010–2018, 158) · 74556 (2008–2015, 48) | 모호 |
| 이승현 | 60146 (2011–2026, 524) · 51454 (2021–2026, 229) | 모호 |

결론(쓰기 없음): 고우석만 추가 근거가 생겼고(적용은 승인 필요), 정대현·허준혁·이승현은
계속 NULL로 둔다. 김선우·로페즈는 이미 적용된 값을 유지하되 근거의 한계를 기록한다.

### 5.32 C 계획: 2011 김성현(78353) 중복 2행 (2026-12-24, 미적용)

실측:
- `467733`: team LG, canonical KH, `MANUAL_RECALC`, 24G, 333아웃, 111.0 IP, 고급 지표 보유.
- `517531`: team KH, canonical KH, `AGGREGATED`, 24G, 333아웃, 111.0 IP, 고급 지표 NULL.
- 42개 통계 컬럼 비교 결과 핵심 값은 동일하고 차이는 `franchise_id`(3 vs NULL)와
  MANUAL_RECALC에만 있는 부가 컬럼들이다.
- 정규시즌 게임 근거 합은 **343아웃**이다(2011 코퍼스는 부분일 수 있어 하한).
- `backfill_season_totals_from_game_rows`는 선수-시즌당 1행만 대상이라 이 행을 건너뛴다.

계획(승인 시에만 실행):
1. 두 행 전체를 CSV로 백업하고 sha256 기록.
2. 정본은 게이트 선택 규칙상 `467733`(MANUAL_RECALC)로 둔다.
3. `467733`을 하한 수리: `innings_outs 333 → 343`, `innings_pitched 111.0 → 114.1`,
   `extra_stats.innings_outs`도 343으로. (코퍼스 부분성 때문에 343은 하한이다)
4. `517531`을 가드(id + 333 + KH + AGGREGATED) 하에 삭제.
5. 별도 연결 검증: 시즌 행 1개·343아웃, `quality_gate_check --year 2011`.

### 5.33 D: 주간 state 복원 감지 잡 (`85c9777c`, 2026-12-24)

- `src/scheduler/jobs/sentinel.py::state_check_weekly_job`:
  - `ROLLBACK_SUSPECTED`·`IDENTITY_MISMATCH` → 경고(인시던트 `state:restore_detection`)
  - `MATCH` → 같은 키로 회복 통지(경고가 영구히 남지 않도록)
  - 원장이 없는 `UNKNOWN` → 로그만(새 호스트에서 매주 경고하는 소음을 피한다)
  - 수리·재적용 없음(OBSERVE 전용)
- `src/scheduler/registry.py` tier2에 **일요일 03:55** 등록(야간 체인 이후, 기존 슬롯과 비충돌).
- 검증: 신규 6건 + 스케줄러 전체 **480 passed**, ruff clean.
- **배포 필요**: 호스트 스케줄러에 반영되려면 다음 배포 때 이 커밋이 포함돼야 한다.

### 5.34 C와 고우석 매핑 적용 결과 (2026-12-23)

| 작업 | 결과 | 백업 (sha256) |
|---|---|---|
| 고우석 NULL 행(11982478) → `player_id=67119` | 가드 rowcount 1, 재조회 일치 | `gps_11982478_pre_…` `25345b16…` |
| 김성현 467733 하한 수리 | 343아웃 · 114.3 IP · `extra_stats.innings_outs=343` | `psp_78353_2011_pre_…` `1e03457f…` |
| 김성현 517531 중복 삭제 | 가드 rowcount 1, 시즌 행 1개만 잔존 | 위와 동일 |
| 2011 팀 재집계 | 8+8 upsert, **`quality_gate_check --year 2011` clean** | `team_season_batting_2011_pre_c_recalc_…` `e8768b49…` · pitching `66d34642…` |

- `extra_stats`는 JSON 컬럼이라 `jsonb_set(...)::json`으로 처리했다(첫 시도는 타입 오류로 롤백, 쓰기 없음).
- NULL 투수 잔여는 6 → 23으로 늘었으나 이는 이 작업이 아니라 **12-22 다른 세션의 신규 수집 18행**
  (`created_at` 2026-12-22, 2021 포스트시즌 등) 때문이다. NULL 수는 이동 중인 값이다.
- 고우석은 경력 범위 근거(2017–2026, 397행)로 해소했고, 정대현·허준혁·이승현은 계속 NULL이다.

### 5.35 NULL 투수 3명 추가 조사 (2026-12-23, 읽기 전용)

시즌별 게임 행의 실제 `team_code`를 근거로 삼았다(`player_basic.team`은 시즌 소속이 아니다).

| 선수 | 근거 | 판정 |
|---|---|---|
| 정대현 2011 | `71801`은 2011년 66경기 전부 SK(33 away + 33 home). 2011 올스타 로스터의 정대현은 SK다. `60264`는 2011년 6경기 전부 DB, 나머지 후보는 2011 행 없음 | **→ 71801 (해소)** |
| 허준혁 2012 | `79535`는 2012년 13경기 전부 SK. `74556`은 2012년 5경기 전부 LT. NULL 행 2개는 SK 경기(`20120613SKLG0`·`20120630LGSK0`) | **→ 79535 (해소)** |
| 이승현 2022 | `60146`(2022 SS 53경기, 시즌 147 = 게임 147) · `51454`(SS 62경기, 시즌 145 vs 게임 142). NULL 행은 3아웃+1아웃 | **모호 유지** — 3아웃 행은 51454 쪽 차이(3)와 맞지만 1아웃 행이 설명되지 않는다 |

제안(승인 필요, 운영 쓰기 3행): 정대현 → `71801`, 허준혁 → `79535`.
이승현 2행은 계속 NULL로 둔다.

### 5.36 NULL 투수 3행 매핑 적용 (2026-12-23)

- 백업 `gps_null_pid_2011_2012_pre_20261223T184239Z.csv` 3행 sha256 `b852029d…`.
- 가드 UPDATE 3행(각 rowcount 1): `11958360` 정대현 → `71801`,
  `11957908`·`11957864` 허준혁 → `79535`.
- 별도 연결 검증: 3행 모두 매핑됨, NULL 투수 **23 → 20**.
- 남은 20행 = 이승현 2행(모호) + 12-22 다른 세션 신규 수집 18행. 후자는 쓰기 경로의
  느린 누수(§3.1 계열)라 크롤러 측 정규화가 필요하다.

### 5.37 신규 NULL 18행 조사 (2026-12-24, 읽기 전용)

보수적 리졸버 드라이런: **resolved 11그룹/16행 · unresolved 3그룹**.

- 해소 가능 16행: 2021년 15행(김민규→68200, 최원준→67263, 김성진→51301, 김태훈→62360,
  안우진→68341, 이승호→67603, 켈리→69103, 김대유→60337, 수아레즈→51136, 이상민→63960 등)과
  2024년 1행(김재열→64580). 근거는 `override_exact_group`(팀 일일 로스터 증거) 또는
  `existing_game_group`(같은 경기의 유일한 비-NULL 그룹).
- 미해소 3그룹: 2021 고우석 · 2021 임준형 · 2022 이승현 — 모두 `override_conflicts_existing_group_ids`
  (override가 기존 그룹 id와 충돌).
- 적용은 운영 쓰기이므로 승인 후 진행한다. 리졸버 백업·가드 경로를 그대로 쓴다.

### 5.38 NULL 16행 적용과 백업 결함 (2026-12-24)

- `resolve_null_player_ids_conservative --tables game_pitching_stats --apply`:
  11그룹/16행 갱신, NULL 투수 **20 → 4**.
- 잔여 4행: 이승현 2(모호), 고우석 2021·임준형 2021(override 충돌).
- 표본 검증: 안우진 68341 · 김태훈 62360 · 켈리 69103 적용 확인.
- **결함(중요)**: 이 도구의 백업 함수는 `_backup_sqlite_database`로 **SQLite 전용**이라
  PostgreSQL 적용에는 사전 DB 백업이 없었다. 변경 컬럼은 `player_id`(이전 값 NULL)뿐이지만,
  같은 선수의 기존 해소 행과 구분할 수단이 없어 **정확한 롤백 목록은 재구성할 수 없다**.
  매핑은 보수적 근거(override 정확 그룹·게임 내 유일 그룹)로 적용됐고 표본 검증을 거쳤다.
- **수정 완료 (`bbf79a18`)**: 리졸버가 적용 전 대상 테이블별 NULL 행 전체를 CSV로 덤프하고
  매니페스트에 rowcount·sha256을 기록한다(존재하지 않는 테이블은 건너뜀). 계약 테스트 1건 추가.
  이미 적용된 16행의 과거 롤백 목록은 여전히 재구성 불가하지만, 재발은 막았다.

### 5.39 override 충돌 3그룹 원인 (2026-12-24, 읽기 전용)

리졸버는 `기존 그룹 id 집합 != {override id}` 이면 거부한다(`_resolve_via_override`).
충돌 원인은 **시즌 간 상충하는 수동 override**다.

| 그룹 | 상충 내용 | 근거 |
|---|---|---|
| 고우석 2021 LG | 2020 override `67119` vs 2021/2022 override `2383` | 경력 범위: `67119` 2017–2026 397행, `2383` 2022년 5행 → `67119` 지지 |
| 임준형 2021 LG | override `2678`이 기존 그룹 id와 불일치 | 추가 근거 필요 |
| 이승현 2022 SS | override `51454`인데 같은 경기 그룹에 `60146` 행 존재 | 두 후보 모두 SS, 추가 근거 필요 |

- 권고: 검증 후 `data/player_id_overrides.csv`의 낡은 항목을 정정(추적 파일이므로 승인 필요).
  강제 적용은 하지 않는다.
- 참고: 이 조사 중 `DATABASE_URL` 연결이 다시 타임아웃됐다(자격증명/호스트 변동, 세 번째).
  그룹 id 재조회는 접속 복구 후 가능하다.

### 5.40 override 정정 적용 결과 (2026-12-24)

- 고우석 2021 LG override `2383 → 67119` (`f55b9a33`), 임준형 2021 LG `2678 → 69113` (`fe4f7de6`).
- 리졸버 적용: **2행**(고우석·임준형), 미해소 1그룹(이승현).
- 새 PG 프리이미지 백업이 실제로 생성됨: NULL 4행, sha256 `362ae6ba…`
  (`data/null_audit/game_pitching_stats_null_pre_20261224_041830_561509.csv`).
- 별도 연결 검증: NULL 투수 **4 → 2**, 잔여는 이승현 2022 2행뿐
  (두 후보 모두 SS; 3아웃 행은 51454 쪽 차이와 맞지만 1아웃 행은 미설명).

### 5.41 상태 원장 재확인과 지문 갱신 (2026-12-24)

- `state check`가 `batting_walks_2024_regular` 5,265 → 5,267을 역행으로 표시했다.
- 원인 조사: 시즌 행 합 5,267 = 게임 근거 합 5,267(차이 0) → **복원이 아니라 추가 복구**다
  (게임 레벨 2024 볼넷이 그사이 5,262에서 늘었다).
- 조치: 게임 근거와의 일치를 증거로 지문을 승인 갱신(`WALKS-2024-20261224`),
  `state check` = **MATCH**, 원장 **generation 10**.
- 한계: `invariant` 지문은 정당한 증가도 역행으로 본다. `defect_baseline`(낮을수록 좋음)
  방향은 이미 있으나, 누적·복구 총계의 방향은 공식 목표값이 있어야 판정할 수 있다.
  그때까지는 "검증 후 record-repair"가 정본 워크플로다.
- 원장은 여러 세션이 함께 갱신하고 있다(이번 확인 전 이미 generation 8이었다).

## 8. 복원 감지와 수리 원장 설계

### 8.1 복원 감지 (`kbo state`, OBSERVE 전용)

**문제**: 12-13 복원은 아무것도 실패하지 않았다. DB는 내부적으로 일관됐고 단지 더 오래됐다.
게이트(`quality_gate`, `audit_rag_index`)는 자기 자신에 대해 말하므로 "오래된 정상"을
통과시킨다. 필요한 질문은 "이 DB는 운영자가 마지막으로 신뢰한 상태와 같은가"이다.

**저장 위치**: DB 밖 `data/state_ledger/<db>.json` (`KBO_STATE_LEDGER_PATH`로 재정의).
원장을 DB 안에 두면 복원과 함께 되돌아가 증인이 될 수 없다.

**문서 분리** (요청서 §5):
- `observed_state` — 마지막 관측. 항상 갱신.
- `trusted_state` — 운영자가 승인한 기준. `observe`만 승격하며, 의심 판정에서는
  `--approve --reason` 없이는 절대 승격하지 않는다.
- `repair_history` — 개별 수리 승인 이력(+ 증거 파일 SHA-256).
- `explanations` — 특정 역행 signature에 대한 명시적 승인 기록. `EXPLAINED`는 이 기록이
  있을 때만 쓰인다.

**신호 계층**:
1. 신원: `system_identifier`(`pg_control_system`) + database 이름. 다르면 비교 중단
   (`IDENTITY_MISMATCH`). 리허설 클러스터는 `initdb`로 새 system_identifier를 가지므로
   운영과 혼동될 수 없다(실측: 운영 `7717714110732886053` vs 리허설 `7720349260098640470`).
2. 스키마·인덱스 계약: `schema_migrations.max_version`, pgvector 버전, ANN 인덱스
   이름/방식/opclass/옵션.
3. 승인된 수리 지문: 값이 사라지면 MAX(id)가 증가해도 역행으로 판정.
4. 불변식/데이터 마커: append-only 테이블의 MAX(id).
5. row count: **보조 신호**. 감소만으로는 `ROLLBACK_SUSPECTED`가 되지 않고 경고가 된다.

**판정**: `MATCH` / `ROLLBACK_SUSPECTED` / `EXPLAINED` / `UNKNOWN` / `IDENTITY_MISMATCH`.
exit code 0/1/0/2/3. 근거가 없는 상태는 `UNKNOWN`으로 남는다(권한 없는 마커 포함).

**원장 파일 안전성**: atomic replace(temp → fsync → rename → dir fsync), thread 재진입
가능한 cross-process 파일 락, generation 증가 + 충돌 검사, checksum 내장.
손상/유실 시 **현재 DB로 자동 초기화하지 않는다** (`read_json_strict`가 예외).

**자동 조치 금지**: `state`는 DB에 아무것도 쓰지 않는다. `observe`가 쓰는 것은 외부 원장뿐이다.

### 8.2 수리 원장 (`src/services/repair_ledger.py`)

**상태 기계**: `PLANNED → BACKED_UP → APPLYING → COMMITTED_UNVERIFIED → VERIFIED → COMPLETED`
(측면: `UNKNOWN`, `FAILED`, `FOLLOWUP_FAILED`). 허용 전이는 코드(`ALLOWED_TRANSITIONS`)로
고정했고, 불법 전이는 예외다.

**원자성 가정 없음**: DB 커밋과 원장 기록은 원자적이지 않다. 그래서 각 상태는 다음 실행이
**DB를 읽어** 결정할 수 있게 설계했다.
- 커밋 전 종료 → `APPLYING` + DB before → 1회 재시도.
- 커밋 후 종료 → `APPLYING` + DB after → 재적용 없이 검증·완료.
- 커밋 응답 유실 → `COMMITTED_UNVERIFIED`; DB가 after면 완료, 아니면 `UNKNOWN`으로 거부.
- 혼재(before/after 섞임) → `UNKNOWN`, 자동 재적용 금지.

**Fail-closed 조건** (전부 장애 주입 테스트로 고정): 백업 실패, 체크섬 불일치, 전값 불일치,
트랜잭션 rollback, 커밋 직전/직후 종료, 커밋 응답 실패, 외부 원장 기록 실패, 동시 executor,
독립 검증 실패, 후속 집계/RAG 실패, 과거 DB 복원.

**멱등성**: 같은 manifest 재실행은 `ALREADY_APPLIED`로 끝나고 SQL을 다시 실행하지 않는다.
manifest digest가 승인 단위이며, 같은 repair id에 다른 manifest를 쓰면 거부한다.

**적용 경로**: `scripts/maintenance/apply_external_pitching_values.py`에 적용했다(§7).
`historical boxscore import`는 계약 검토 결과: dry-run 기본·payload sha256은 있으나 쓰기
가드·선행 백업·rowcount 단정·독립 검증·원장이 없다 → **별도 migration plan**으로 남긴다.

---

## 6. 재현된 결함과 근본 원인

### 6.1 이번 구현에서 테스트가 재현한 결함 (전부 수정)

| # | 결함 | 근본 원인 | 상태 |
|---|---|---|---|
| C-1 | 수리 원장이 자기 자신과 교착(항상 `REFUSED_CONCURRENT`) | 실행 락을 잡은 채 각 상태 전이가 같은 파일 락을 다시 잡았다. `flock`은 재진입이 아니다 | **FIXED** — thread 단위 재진입 깊이 추적 |
| C-2 | 빈 테이블(`MAX(id)=NULL`)이 "측정 불가"로 분류 | `None`(측정된 빈 값)과 "측정하지 못함"(키 부재)을 구분하지 않았다 | **FIXED** — 키 부재만 unavailable, `None`은 값으로 비교 |
| C-3 | 사용자 정의 marker spec이 비교에서 무시됨 | 신뢰 상태에 spec 종류를 저장하지 않아 기본 목록으로 폴백했다 | **FIXED** — `marker_specs`를 원장에 저장 |
| D-1 | `APPLYING`+DB after가 `APPLYING → VERIFIED` 불법 전이로 예외 | 중간 상태 `COMMITTED_UNVERIFIED`를 거치지 않았다 | **FIXED** |
| D-2 | 혼재 probe에서 `UNKNOWN` 전이 불가 | 상태 기계에 `BACKED_UP/APPLYING → UNKNOWN`이 없었다 | **FIXED** |
| D-3 | `FOLLOWUP_FAILED` 재시도가 `VERIFIED` 전이를 반복 | 이미 검증된 상태에서 검증 단계를 다시 실행했다 | **FIXED** |
| D-4 | 커밋 응답 유실 후 즉시 완료로 오판 가능 | `CommitUncertainError` 경로가 독립 검증 없이 끝났다 | **FIXED** — 검증 실패면 `UNKNOWN` |

### 6.2 운영에서 관측된 결함·역행 (이번 세션에서 수정하지 않음)

| # | 관측 | 근본 원인 후보 | 상태 |
|---|---|---|---|
| P-1 | 12-13 복원 후 올스타 시즌 분류 13행이 1행으로, RAG 청크 190 → 26(code 6)만 남음 | 11-02 스냅샷 복원으로 12-07/12-10 수리가 사라졌고, 재적용 목록에 올스타 항목이 빠졌다 | **REPRODUCED** (읽기 전용). 수리는 운영 쓰기라 별도 승인 |
| P-2 | 2026 팀 타격 9·팀 투구 2 mismatch (12-07 문서는 PASSED) | 재계산 이후 다시 낡은 스냅샷과 분할 행이 생겼다. 원인 미확정 | **REPRODUCED**, 원인 미확정 |
| P-3 | 2026 `walks/hbp` NULL 2행 재발 | 저장 경로 정규화가 호스트에 배포되지 않았거나 새 크롤이 재생성 | **REPRODUCED**, 원인 미확정 |
| P-4 | `kbo_readonly`가 104개 테이블 중 0개만 SELECT 가능 | GRANT 미적용 | **REPRODUCED** (보안·감사 안전성 후보) |
| P-5 | API `dab9bce9`가 origin/main보다 58커밋 뒤이고 ANN 질의 형태 수정(`ad951eed`) 누락 | API 미재배포 | **REPRODUCED** (코드 대조), 런타임 영향 **NOT MEASURED** |
| P-6 | 스케줄러 실행 SHA 확인 불가 | 이 Mac에 docker/SSH 없음 | **BLOCKED** |
| P-7 | 호스트 백업 상태 확인 불가 | `D:/kbo_backup` 접근 불가 | **BLOCKED** |

---

## 7. 수정 파일 및 커밋

| 커밋 | 내용 | 파일 |
|---|---|---|
| `515bbe92` | `feat(state)`: OBSERVE 전용 상태 원장 | `src/services/state_ledger.py` · `src/cli/state.py` · `src/utils/durable_json.py` · `src/cli/kbo.py` · 테스트 3종 |
| `802b1e2d` | `feat(repair)`: 수리 원장 계약 + 대표 경로 | `src/services/repair_ledger.py` · `scripts/maintenance/apply_external_pitching_values.py` · 테스트 4종 |
| (문서 커밋) | 이 보고서 + `CURRENT_STATE.md` | `Docs/references/*` |

커밋하지 않은 것: 다른 세션의 수정 4파일, `.worktrees/`, `data/audit_20261218/`의 원시 증거(로컬).

---

## 9. 테스트 및 장애 주입 결과

| 계층 | 명령 | 결과 |
|---|---|---|
| 상태 원장·수리 원장·내구성 (SQLite) | `pytest tests/services/test_state_ledger.py tests/cli/test_state_cli.py tests/utils/test_durable_json.py tests/services/test_repair_ledger.py tests/scripts/test_apply_external_pitching_values*.py` | **104 passed** |
| PostgreSQL 통합 | `KBO_E2E_DATABASE_URL=<격리 PG> pytest tests/integration/test_ledger_postgres.py -m integration` | **2 passed** (리허설 클러스터에서 실행) |
| 전체 비통합 | `pytest tests/ -m "not integration and not slow and not oci" -n 2` | §10 참조 |

장애 주입 (수리 원장, 30건 중 핵심): 백업 실패 · 백업 체크섬 불일치 · 전값 혼재 ·
apply 예외(재시도 금지) · 독립 검증 실패 · 커밋 직전 종료 후 1회 재시도 · 커밋 직후 종료 시
재적용 없이 검증 · 커밋 응답 유실 시 DB로 판정 · 원장 기록 실패 후 다음 실행 조정 ·
동시 executor 거부 · 후속 작업 실패 후 재시도 · 과거 복원 거부 · manifest 충돌 ·
손상 원장 보존 · 멱등 재실행.

상태 원장 장애 주입: MAX(id) 역행 · 수리 지문 소실(MAX id 증가 상태) · row count 감소(보조
경고) · 측정 불가 마커(UNKNOWN) · 신원 불일치 · 의심 상태에서 승격 거부 · 명시 승인 승격 ·
손상 원장 거부·보존 · generation 충돌 · 원자적 쓰기(임시 파일 없음) · 다중 스레드 락 배제 ·
재진입 락.

---

## 10. 변경 전후 측정값

### 10.1 코드

| 항목 | 변경 전 | 변경 후 |
|---|---|---|
| 비통합 전체 스위트 | 16,578 passed, 14 skipped, exit 0 | **16,668 passed, 14 skipped, exit 0** (+90 신규) |
| 신규 원장 테스트 | 0 | 104 (SQLite) + 2 (PostgreSQL) |
| `ruff check src/ tests/ scripts/` | 0 errors | 0 errors |
| `ruff format --check` | clean | clean |

### 10.2 운영 (읽기 전용, 변경 없음)

운영에는 아무것도 쓰지 않았으므로 "변경 후" 값이 존재하지 않는다. 감사 시점 값은 §5에
기록했고, 같은 명령으로 언제든 재측정할 수 있다.

---

## 11. 운영 반영 여부

- **코드 배포: 없음.** 운영 API·스케줄러·컨테이너를 재시작하거나 재배포하지 않았다.
- **운영 DB 쓰기: 없음.** SELECT·카탈로그 조회·`pg_dump`(읽기 전용)만 수행했다.
- **운영 DDL: 없음.** `kbo_readonly` GRANT, 마이그레이션 적용, 인덱스 재생성 모두 하지 않았다.
- **자동 교정·LIMITED reconciliation: 비활성 유지.**
- 새 코드는 로컬 브랜치 커밋(`515bbe92`, `802b1e2d`)과 문서 커밋으로만 존재한다.

---

### 10.3 Track E 복원 리허설 (격리 PostgreSQL)

| 항목 | 값 |
|---|---|
| 격리 클러스터 | 로컬 PG **16.16**, port 55432, socket 전용, `system_identifier=7720349260098640470`, DB `kbo_restore_rehearsal` |
| 운영과의 분리 | 다른 클러스터·다른 DB 이름·외부 크롤링/스케줄러/API 미연결. 운영 알림 경로 없음 |
| 덤프 | 운영 `bega_prod`에서 **읽기 전용** `pg_dump` (custom, `-Z1`, `--no-owner --no-privileges`, `--lock-wait-timeout=30s`) |
| 덤프 산출물 | **3,052,827,368 bytes**, sha256 `76581eddde2ab8eb692ca515a78f348373b841756cb38f18806b68c7faf815d1`, TOC 1,447항목 |
| 소요 | 덤프(전송·압축 포함) **1,105.7s** · 복원 **127s** · IVFFlat 재생성 **21s** · 기계 검증 **1.5s** |
| 총 Rehearsal Recovery Time | 백업 파일이 있으면 복원+인덱스+검증 ≈ **150s**; 덤프부터 계산하면 ≈ **21분** |

복원 검증(읽기 전용):

- **마커 10종 전부 운영 스냅샷과 일치**: `correction_audit_trail` 23,626 · `crawl_execution_runs` 16,131 ·
  `rag_chunks` 1,637,822/380,766 · `game` 598,446/26,525 · DLQ 925 · incident 70 · delivery 1,255 ·
  `schema_migrations` **73**.
- **ANN 계약 동일**: pgvector **0.8.6**, `idx_rag_chunks_embedding_ivfflat` (`lists=100`,
  `vector_cosine_ops`), 인덱스 유효, 2,961 MB. `probes=5`에서 `Index Scan` 사용,
  `probes=100`에서 자기 청크가 top1(거리 0.0).
- **불변식이 운영과 동일**: NULL 투수 8 · 불가능 결정 32 · 올스타 시즌 행 1 · code6 청크 27 ·
  2026 사구 841 · PA 불일치 2,119 · `kbo_seasons` 자연키 중복 0.
- **API/저장소 스모크**: `/health` 200, `/status` 200 (games 26,525 · players 8,064 · latest 2026-11-11).
- **역행 감지 시뮬레이션**: 수리 지문(code6 청크 27→26)을 없애고 `correction_audit_trail` max id를
  23,626→23,627로 **증가**시킨 뒤 `state check` → **ROLLBACK_SUSPECTED**,
  unexplained=`fingerprint:allstar_rag_chunks_code6:regression`. 승인 없는 `observe` →
  **promoted=false**, trusted 보존. 되돌린 뒤 **MATCH**. `schema_migrations` 73 삭제 →
  ROLLBACK, 복구 → MATCH. 운영 원장을 리허설 DB에 대조 → **IDENTITY_MISMATCH (exit 3)**.

**RPO**: 명목상 24시간(04:00 KST 일일 백업이 성공한 경우). 연속 실패 시 손실 가능 구간이
늘어난다. 최근 성공 백업 시각과 실제 복원 가능성은 호스트 `D:/kbo_backup` 접근 불가로
**BLOCKED**다. **PITR은 검증된 적이 없어 지원된다고 주장하지 않는다.**

**RTO**: 위 값은 "백업 파일 → 검증된 DB"의 **Rehearsal Recovery Time**이다. 운영 서비스
재개(API·스케줄러를 복원 DB로 전환) 시간은 **실측하지 않았다**. 12-13 실제 복원의 소요 시간도
기록이 없어 **UNKNOWN**이다.

**한계**: 로컬 pgvector는 0.8.6을 PG16용으로 직접 빌드했다(운영과 동일 버전). 복원본의 물리
크기는 10GB + 인덱스 2.96GB로 운영 17GB보다 작다 — 블로트/dead tuple은 덤프되지 않지만
논리 행 수는 일치한다. IVFFlat 기본 `maintenance_work_mem`(64MB)에서는 인덱스 생성이
실패했고 512MB에서 성공했다(운영 인덱스 재생성 시 같은 조건이 필요하다는 증거).

## 13. 롤백 및 복구 절차

- 코드: `git revert 515bbe92 802b1e2d` (원장·CLI·대표 경로만 제거; DB 스키마 변경 없음).
- 원장 파일: 손상/오판 시 `data/state_ledger/*.json`·`data/repair_ledger/*.json`을 **삭제하지
  말고** 백업 후 조사한다. `state observe`가 임의로 초기화하지 않는다.
- 수리 원장이 `UNKNOWN`이면 자동 재적용하지 않는다. 운영자가 DB 값을 확인하고 새 repair id로
  다시 계획한다.
- 12-13 복원 이후 수리 유실(올스타 등)은 각 원 문서의 백업 근거로 재적용해야 하며, 이는
  운영 쓰기이므로 별도 승인 절차를 따른다.

---

## 12. 미해결 및 BLOCKED 항목

### BLOCKED (환경)

1. **운영 스케줄러·컨테이너·이미지 SHA** — 이 Mac에 docker/SSH가 없다. 호스트 콘솔에서
   `Docs/runbooks/DEPLOYMENT_PROVENANCE.md`의 4종 검증이 필요하다.
2. **호스트 백업 상태** (`D:/kbo_backup`) 및 최근 성공 백업 시각 — 접근 불가.
   RPO의 실제 하한은 이 값이 있어야 판정할 수 있다.

### 미해결 (별도 승인 또는 후속 작업)

3. API가 origin/main보다 58커밋 뒤 — 특히 `ad951eed`(ANN 질의 형태) 미배포.
4. 12-13 복원 이후 유지되지 않은 수리(올스타 시즌 분류 13→1, 올스타 RAG 청크 190→26,
   2026 팀 게이트 PASS→FAIL, 2026 walks/hbp NULL 0→2). 수리는 운영 쓰기다.
5. `kbo_readonly`가 104개 테이블 중 0개 SELECT 가능.
6. 선수 신원 중복(시즌 행 batting 38그룹/76행, pitching 55그룹/113행)과 NULL 투수 8행,
   투구 불가능 결정 34행.
7. 신선도 게이트 `missing_start_time` (exit 1).
8. `historical_boxscore_import`에 수리 원장 계약 미적용(마이그레이션 계획만).
9. 선수 동명 다중 id(1,837그룹)와 동명+동팀(761그룹) — 정보성, 판정 아님.

### SOURCE_LIMITED

10. 2015–2019 부분 코퍼스, 2001–2009 일부 시즌(원천 미제공/차단). `DATA_REPAIR_2026_12.md`
    §3.16에 근거가 있다.

---

## 14. GO / NO-GO 판정

| 항목 | 판정 | 근거 |
|---|---|---|
| 복원 감지(OBSERVE) 구현 | **GO** | 서비스·CLI·SQLite 39건·PostgreSQL 2건·리허설 실DB 시나리오 전부 통과 |
| 수리 원장 공통 계약 | **GO (로컬/격리))** | 장애 주입 30건 + 대표 경로 4건 + PG 2건 통과 |
| 운영 자동 복구/재적용 활성화 | **NO-GO** | 원장은 조사·거부만 한다. 운영 배포·관측 기간이 없다 |
| 운영 배포(API·스케줄러·컨테이너) | **NO-GO** | 이번 작업은 배포하지 않았다. 호스트 SHA도 미확인 |
| 12-13 역행 수리 재적용 | **NO-GO (별도 승인 필요)** | 운영 쓰기다. 근거·백업은 원 문서에 있다 |

성공 기준은 "운영 자동 복구 활성화"가 아니라 "데이터 역행을 탐지하고 안전하게 검증할 수 있는
기반"이며, 그 기준은 충족했다(OBSERVE 전용).

---

## 15. 다음 작업 우선순위

1. **호스트 provenance 4종 실행** → API·스케줄러 SHA 확정. 특히 API를 `ad951eed` 이상으로 재배포.
2. **`kbo_readonly` GRANT 승인** → 읽기 감사가 실제로 읽기 전용 역할로 돌게 한다.
3. **올스타 분류·RAG 메타·2026 팀 재계산 재적용** (승인 + 백업 + 별도 연결 검증).
4. 배포 후 **`kbo state observe`를 스케줄러 주간 잡으로 등록**하고 7일 관측.
5. `historical_boxscore_import`에 수리 원장 적용(마이그레이션 계획).
6. 신원 중복·불가능 결정·NULL 투수 정리(검증기 선택 규칙과 함께).
7. 호스트 백업으로 실제 복원 훈련(RPO/RTO 확정).
8. 신선도 게이트 `missing_start_time` 조사.
