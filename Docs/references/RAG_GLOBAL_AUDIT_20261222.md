# 전역 RAG 감사 · 30건 골든 집계 (2026-12-22)

## 실행 환경

`bega_prod`(PostgreSQL 16.15, Tailscale). 읽기 전용. 호스트 지연이 크게 변동하는 시간대라 지연 값은 참고치입니다.

## 1. 전역 `audit_rag_index`

| 항목 | 값 |
|---|---|
| `consistent` | **true** |
| `fully_consistent` | false |
| `damage` | **0** |
| `incomplete` | **140** |
| `primary_count` / `vector_count` | **380,781 / 380,781** |
| `deleted` | 15,243 |

- 140건은 전부 `VECTOR_EMBEDDING_MISSING`이며 `game_inning_scores`·`game_lineups`에 몰려 있습니다. 손상(두 저장소 불일치)이 아니라 미완성입니다.
- 계약상 게이트는 `consistent`이고, `fully_consistent`는 미완성까지 0일 때만 참입니다. `--require-complete`로 실행하면 140건 때문에 exit 1이 됩니다.
- 이전 기록(380,477)보다 304건 늘었습니다. 2020·2009·76430 보정과 900504→76430 병합 재인덱싱이 반영된 결과입니다.

## 2. 검색 골든 30건 집계 (라벨 정정 반영 후)

`evaluate_rag_retrieval --dataset Docs/references/rag_golden_queries.json --top-k 5`

| 변형 | Recall@5 | MRR | hit_rate | Precision@5 | 커버리지 결손 | p50 / p95 |
|---|---|---|---|---|---|---|
| BM25 | 0.9462 | 0.7844 | 0.9667 | 0.2200 | 0 | 199ms / 1,104ms |
| ANN(vector) | **0.9795** | **0.9611** | **1.0000** | 0.2267 | 0 | 610ms / 5,590ms |

- 두 변형 모두 참조 42건이 전부 인덱스에 존재합니다(`clean: true`).
- `prod_pitch_006`·`prod_profile_030`은 77637 라벨로 정정된 상태입니다. 정정 전 집계와 직접 비교하면 라벨이 다르므로, 비교는 `PLAYER_IDENTITY_MERGE_YANG_HYEONJONG_20261218.md`의 2건 격리 평가(원본 0.0 → 정정 1.0)를 기준으로 합니다.
- ANN p95 5.6초·max 16.5초는 호스트 지연 때문이며 검색 품질 지표와 별개입니다.

## 3. 미완성 140건 분류 (2026-12-22)

`incomplete 140` = findings 119(`VECTOR_EMBEDDING_MISSING`) + stale 21. findings의 원천 존재 여부를 정확 키로 확인했습니다.

| 소스 | findings | 백필 완료 | 남음 |
|---|---|---|---|
| `game_inning_scores` | 110 | **5** (`20210508HHLG0`·`NCKT0`·`OBHT0`·`WOSK0`, `20230726LGKT0`) | 47 폐기 + **58 크롤 대기** |
| `game_lineups` | 9 | **1** (`20210523LTOB0_away`) | 8 — 2021-03-28 **CANCELLED**, lifecycle 폐기 완료 |

- 원천이 있는 6건은 청크가 이미 존재하고 임베딩만 NULL이었으므로, 재크롤 없이 기존 본문을 임베딩해 채웠습니다. 백업: `data/repair_backups/rag_embedding_backfill_20261222T101537Z.json`. 결과 6/6 `ACTIVE`·1536차원·양수 norm.
- 취소 경기 라인업 8건은 2026-12-22에 `ACTIVE → DELETE_PENDING → DELETED`로 폐기했습니다(백업: `data/repair_backups/cancelled_lineup_chunks_20261222T101942Z.json`). 취소 경기에는 라인업이 존재할 수 없습니다.
- 남은 **105건**은 `game` 테이블에 경기 행 자체가 없습니다. 달력 기준 성격 분류:

| 성격 | 건수 | 처리 방향 |
|---|---|---|
| 시범경기·올스타전 | **47** (46 + 1) | 2026-12-22 lifecycle 폐기 완료(백업: `data/repair_backups/exhibition_inning_chunks_20261222T114902Z.json`) |
| 정규시즌·포스트시즌 | **58** | `game` 행 생성 후 상세 크롤 대상 |
| 달력 규칙 없는 연도 | 2018·2021·2022·2023·2025 등 | 날짜상 정규시즌. 연도 규칙 부재로 None |

- 따라서 `fully_consistent`는 원천 크롤 없이는 참이 될 수 없습니다.

## 4. 최종 검증 (2026-12-23 KST)

정리 작업을 모두 마친 뒤 다시 측정했습니다.

**`audit_rag_index`**

| 항목 | 값 |
|---|---|
| `consistent` / `damage` | **true / 0** |
| findings | **0** |
| `incomplete` | **21** — 전부 `REINDEX_REQUIRED` 문서화 예외 |
| `primary_count` / `vector_count` | **380,790 / 380,790** |
| `deleted` | 15,831 |

**검색 골든 30건 재측정** (라벨 정정 후, 정리 전 기준선과 비교)

| 변형 | Recall@5 | MRR | hit_rate | Precision@5 | 커버리지 결손 |
|---|---|---|---|---|---|
| BM25 | 0.9462 | 0.7844 | 0.9667 | 0.2200 | 0 |
| ANN | 0.9795 | 0.9611 | 1.0000 | 0.2267 | 0 |

두 변형 모두 정리 전과 **동일**합니다. 청크 폐기·임베딩 보충이 검색 품질을 훼손하지 않았습니다. ANN p95는 10.3초로 호스트 지연 변동 폭 안입니다.

## 5. 판정

- 저장소 정합성: **정상**(damage 0, 두 저장소 동일).
- 미완성 140건 중 6건 백필·8건 취소 라인업 폐기·47건 시범/올스타 폐기·15건 2024 포스트시즌 백필·4건 취소 이닝 폐기·2건 존재하지 않는 경기/올스타 이닝 폐기·11건 2021 포스트시즌 백필·6건 2022 한국시리즈 백필·19건 2018 WO 표기 중복 폐기 → **21건**(전부 `REINDEX_REQUIRED`, 크롤 대기 0).
- **stale 21건 분류(2026-12-22)**: `markdown_docs:docs_kbo_chatbot_kb_v2#part1~19` 19건 + `player_season_batting:id=7322#part1~2` 2건. 전부 임베딩을 보유합니다. 전자는 원천 문서가 로컬에 없어 재생성 불가, 후자는 자연키 청크보다 분할본이 더 풍부합니다(`RAG_IDENTITY_PHASE_B_PLAN.md` §8·§14). 재색인·삭제는 정보 손실이므로 상태를 바꾸지 않고 **문서화된 예외**로 수용합니다. `fully_consistent`는 이 21건 때문에 false이고, 손상 게이트(`consistent`)는 true입니다.
- **2024 포스트시즌 배치(2026-12-22)**: `crawl_schedule --year 2024 --months 10`으로 `game` 행을 생성하고 15경기의 상세(이닝·라인업·박스스코어)를 수집했습니다. 기존 이닝 청크 15건은 임베딩만 보충했습니다(백업: `data/repair_backups/rag_embedding_backfill_2024post_20261222T141717Z.json`; 15/15 유효). `20241021SSHT0`은 아직 `game` 행이 없어 1건 남았습니다.
- **2021-03-28 취소 경기 이닝 청크 4건 폐기(2026-12-23)**: 라인업과 같은 이유. 백업: `data/repair_backups/cancelled_inning_chunks_20261222T151502Z.json`.
- **2021-11 포스트시즌 11경기는 크롤할 수 없습니다(2026-12-23)**: `crawl_schedule --year 2021 --months 11`이 전건 `season_id unresolved`로 스킵했습니다. `kbo_seasons`의 포스트시즌 기간이 비어 있고, 달력 규칙(`SEASON_DATE_RULES`)은 **2023~2026만** 존재합니다. 같은 이유로 2018·2022도 막힙니다. 해결하려면 해당 연도의 포스트시즌 기간을 먼저 채워야 합니다.
- **올스타 이닝 청크 2건 정리**: `20240706WEEA0_line`은 이미 `DELETED`였고, `20250712EAWE0_line`은 폐기했습니다(백업: `data/repair_backups/allstar_inning_chunks_20261222T152207Z.json`).
- **`20241021SSHT0` 폐기**: `game` 행이 없고 2024 한국시리즈 개막전이 열리지 않았습니다(10-22 행은 `CANCELLED`, 10-23은 더블헤더). 이닝 원천 0행 확인 후 청크를 폐기했습니다(백업: `data/repair_backups/nonexistent_game_inning_chunk_20261222T152251Z.json`).
- **시즌 기간 기록(2026-12-22)**: 2021 WC/준PO/PO/KS와 2022 KS의 `kbo_seasons` 기간을 경기 ID의 시리즈 구성(같은 두 팀의 반복)으로 확정해 채웠습니다(백업: `data/repair_backups/kbo_seasons_postseason_windows_20261222T153603Z.json`).
- **2021 포스트시즌 11경기**: 일정 크롤이 정확한 시즌 ID(202102/202103/239/240)로 경기 행을 생성하고 상세를 수집했습니다. 기존 이닝 청크 11건 임베딩 보충(백업: `data/repair_backups/rag_embedding_backfill_2021post_20261222T155216Z.json`).
- **2022 한국시리즈 6경기**: 동일하게 처리(시즌 246, 백업: `data/repair_backups/rag_embedding_backfill_2022post_20261222T155521Z.json`).
- **2018 19건은 누락이 아니었습니다**: 청크 키는 `WO`(옛 프랜차이즈 표기), `game` 행은 같은 경기의 `NX` 표기입니다. `NX` 청크 19건이 모두 ACTIVE·임베딩 보유였고 본문은 경기 ID 한 줄만 달랐습니다. `WO` 중복 19건을 폐기했습니다(백업: `data/repair_backups/wo_franchise_duplicate_chunks_20261222T155620Z.json`).
- 골든 집계는 라벨 정정 후 기준선으로 기록합니다.
