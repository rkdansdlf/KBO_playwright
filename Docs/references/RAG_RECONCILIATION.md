# RAG Store Reconciliation Contract

서로 다른 시점에 빌드된 RAG 저장소(primary `rag_chunks` vs staging sparse/vector)를
비교할 때 발생하는 **시점 드리프트 오탐**을 제거하기 위한 재비교 계약.

**계약 본문은 "도구"와 "백엔드 해석" 두 절이다.** 그 아래 `2026-08-28` 항목들은
그 시점의 실측 기록이며 현재 구성을 서술하지 않는다 — 읽을 때 날짜를 먼저 볼 것.

**작성 배경(2026-08-23, 역사)**: `data/archive/workspace_cleanup_20260823/rag_reconciliation_20260823/`의
후속 조치다. 당시 결론은 staging sparse↔vector는 일관, adb↔staging은
"공유 불변 소스 스냅샷 없이는 비교 불가"(좌 유일 15,992 / 우 유일 13,760 / 해시 불일치 668).
그때는 Oracle이 저장소였으므로 "adb↔staging"이 곧 교차 비교였다 — 지금은 그렇지 않다.

## 도구

- `python3 -m src.cli.rag.reconcile_rag_stores export --side {primary,staging} --out <file.ndjson>`
- `python3 -m src.cli.rag.reconcile_rag_stores compare --left <a.ndjson> --right <b.ndjson> [--as-of ISO8601] --output-dir <dir>`

두 side는 **백엔드 이름이 아니라 세션 해석 결과**로 정의된다. 이 구분을 놓치면
설정이 바뀔 때 문서가 조용히 거짓이 된다 — 실제로 그렇게 됐다(아래 "백엔드 해석").

- `primary` = `get_rag_index_session()` — `RAG_INDEX_DB_URL`이 있으면 그 세션, 없거나
  `DATABASE_URL`과 같으면 **운영 DB로 폴백**한다.
- `staging` = `get_vector_session()` — `PGVECTOR_URL`이 있으면 pgvector, 없고 운영 DB
  dialect가 oracle이면 `primary`와 **같은 세션으로 폴백**한다(`is_oracle_vector_backend()`).

매니페스트는 NDJSON 한 줄 = 청크 1개:

```
{"source_table": "...", "source_row_id": "...", "content_hash": "...",
 "index_version": "...", "index_status": "ACTIVE", "embedding_present": true,
 "updated_at": "2026-08-22T17:40:39+09:00" | null}
```

## 백엔드 해석

side 이름이 백엔드를 함의하지 않는다. 무엇을 비교하게 되는지는 환경이 결정한다.

| 환경 | `primary` | `staging` | 역할 | 비교의 의미 |
| --- | --- | --- | --- | --- |
| `PGVECTOR_URL` 설정 (현재 운영) | 운영 DB (`RAG_INDEX_DB_URL` 없음) | pgvector | `sparse` / `dense` | **독립된 두 스토어** — 실제 교차 검증 |
| `PGVECTOR_URL` 미설정 (Oracle legacy) | Oracle (레거시, 미사용) | — | `dense` / `dense` | **비교 불가** — 운영 DB는 PostgreSQL |

`role`은 side 이름이 아니라 `get_vector_session()`의 해석에서 파생된다(그 세션이 dense
검색이 읽는 저장소다). 그래서 Oracle 단일 저장소에서는 `primary`가 `sparse`가 아니라
**`dense`**이고, 그 상태에서 임베딩 검사를 면제하면 **검사해야 할 유일한 쪽을 면제**하게
된다. export 시점에 각 행에 `role`이 기록되므로, 나중에 읽는 쪽이 파일 이름으로 추측할
필요가 없다.

두 번째 행이 위험하다. `staging`이 `primary`로 폴백하면 두 매니페스트가 같은
세션에서 나오므로 `unexplained == 0`이 **구성상 보장**되고, 그것을 독립 검증으로
읽으면 안 된다. `2026-08-28 Exporter Verification`의 "clean self-comparison"이
정확히 이 경우다.

**현재 운영 구성 (2026-10-16 갱신)**: 두 저장소 모두 PostgreSQL이다 —
`DATABASE_URL` = `100.81.73.13:5432/bega_prod`(컨테이너 `172.18.0.3`),
`PGVECTOR_URL` = `100.81.73.13:5435/kbo_rag_retired_202610`(컨테이너 `172.17.0.2`).
`RAG_INDEX_DB_URL`은 설정돼 있지 않다. **Oracle은 이 배포의 RAG 저장소가 아니다** —
`build_rag_index`가 "Oracle production builds must not use PGVECTOR_URL"로 두 구성을
상호 배타로 강제하므로, `PGVECTOR_URL`이 설정된 이 배포는 Oracle 빌드가 될 수 없다.

구 `55433/kbo_rag`는 **폐기 개명**되어 접속하지 않는다. 포트는 열려 있으나 `.env`의
비밀번호 4종 × 사용자 3종 = **12조합이 모두 password 인증에 실패**했다(2026-10-16).
즉 55433은 이 저장소의 자격증명을 받지 않는 **다른 컨테이너**이며, `PGVECTOR_URL`을
55433으로 되돌려도 도구는 동작하지 않는다.

`rag_chunks` 행 수는 저장소마다 다르고 **재색인·재플랫폼으로 변동한다** —
`bega_prod` 583,265행(10/16), `kbo_rag_retired_202610` 228,681행(10/16 스냅샷).
행 수를 인용할 때는 **저장소와 조회 시각을 함께** 볼 것. `223,114`·`228,681` 같은
값은 2026-10-10~11 시점의 `PGVECTOR_URL` 저장소 수치다.

## 스냅샷 의미론 (as-of 분류)

양쪽 모두 실시간으로 변하므로, 키 단위 차이를 `updated_at` 기준으로 3분류한다.

| 분류 | 조건 | 해석 |
| --- | --- | --- |
| `UNEXPLAINED_*` | 양쪽 `updated_at <= as_of`인데 해시/버전/상태 불일치 또는 한쪽 부재 | 진짜 드리프트 — 수동 조사 대상 |
| `TIME_EXPLAINABLE` | 공통 키인데 한쪽이라도 `updated_at > as_of` | 비교 창 백그라운드 변경 — 정상 |
| `*_ONLY_AFTER_CUTOFF` | 한쪽에만 있고 그쪽 `updated_at > as_of` | 후행 동기화 예정분 — 정상 |

`updated_at`이 없는 매니페스트(null)는 as-of 분류를 적용하지 않고 기존 방식대로
불일치로 집계한다(보수적). `--as-of` 미지정 시 전부 UNEXPLAINED 규칙으로 계산.

## 절차

1. primary/staging 각각 `export` (타깃 DB 쓰기 잠금 없음, read-only)
2. `compare --left <a.ndjson> --right <b.ndjson>` — 컷오프는 사이드카에서 자동 적용된다(아래 "컷오프가 산출물에 실리도록 한다")
3. `unexplained_count == 0` 이면 PASS. 남으면 `*_keys.txt`의 키로 소스 테이블별 원인 조사
4. 결과 요약 JSON은 `reports/rag_reconciliation/<실행시각>/comparison_summary.json`에 기록
   (`reports/`는 gitignore — 대용량 산출물 보관 규칙은 `Docs/runbooks/WORKSPACE_HYGIENE.md`)

### 컷오프가 산출물에 실리도록 한다 (2026-10-11)

**정정 — 이전 판본의 이 절은 "as-of가 실행 불가였다"고 적었는데 틀렸다.**
`--as-of <ISO>`는 **항상 동작했다.** 실측 증거가 남았다:
`data/archive/workspace_cleanup_20260823/rag_reconciliation_20260823/comparison_summary_asof_20260820T1630.json`
이 `as_of: 2026-08-20T16:30:00+09:00`, `time_explainable_count: 193,545`로 이 도구의
자체 리포트 형식이다. 8월 20일에 실제로 그렇게 썼다.

없었던 것은 기능이 아니라 **자기 측정**이다. `export`가 자신이 언제 나간 시각을
기록하지 않았으므로(매니페스트 필드 7개, 코드베이스 전체에 `exported_at` 부재)
운영자가 컷오프를 **도구 밖에서 기억하거나 따로 손으로 넣어야** 했고, 보고서에도
그 시각이 어디서 왔는지가 남지 않았다. 즉 이전 상태는 "죽은 기능"이 아니라
**외부 입력에 의존하고 출처가 기록되지 않는 컷오프**였다.

이제 `export`가 **사이드카 `<manifest>.meta.json`**에 `exported_at`·`side`·`rows`를
기록하고, `compare`가 그 값에서 스스로 컷오프를 정하며, 무엇을 적용했는지를
보고서에 밝힌다. 매니페스트 안에 헤더 줄을 넣지 않은 이유는 계약이 "한 줄 = 청크 1개"이기
때문이다 — 헤더를 인식해야 하는 판독기는 그것을 청크로 읽거나, 청크를 헤더로 오인해
버릴 수 있다. 별도 파일은 어느 쪽도 될 수 없다.

`compare`의 컷오프 결정 순서:

1. `--as-of <ISO>` 명시 지정
2. **양쪽 사이드카가 모두 있을 때만** 그중 이른 시각
3. 그 외에는 컷오프 없음(전부 UNEXPLAINED — 보수적)

**2번이 "양쪽 모두"를 요구하는 이유**: 한쪽 시각만으로 자르면 반대편을 그 시각에
측정한 적이 없는데도 그 시각으로 묶는다. 오래 전에 export한 파일이 있으면 자기
타임스탬프만 낡아 모든 차이가 배경 변경으로 분류된다 — 조용한 면제다.

`--as-of`를 생략해 2번이 적용되면 출력에 `as_of_source: "manifest"`가 함께 나온다.
**컷오프의 출처를 보고하는 이유**는 그것이 보고서의 **의미**를 바꾸기 때문이다 —
컷오프가 있으면 그 이후 차이는 배경 변경이고, 없으면 같은 차이가 드리프트다.
어느 규칙이 적용됐는지 모르면 어느 주장을 읽고 있는지도 모른다. 그래서 출처가
호출 방식에 남지 않고 보고서에 실린다.

실측(2026-10-11): 양쪽 228,681행, `unexplained=0`, `as_of_source=manifest`, `is_clean=true`.

## 2026-10-10 최초 교차 검증 실측

두 side가 실제로 분리된 뒤(위 "백엔드 해석") **처음 돌린** 비교다. `--as-of` 없이 실행했다.

| 항목 | 값 |
| --- | --- |
| left / right 행 수 | 228,681 / 228,681 |
| 공통 키 | 228,681 (한쪽만 있는 키 **0**) |
| `unexplained_count` | **221,656** |
| `unexplained_by_issue` | `EMBEDDING_MISSING` 단일 종류 |
| `CONTENT_HASH_MISMATCH` / `_MISSING` | 0 |
| `INDEX_STATUS_MISMATCH` / `INDEX_VERSION_MISMATCH` | 0 |

**식별자·해시·버전·상태는 네 종류 모두 일치**하고, 차이는 오직 한 가지 — 운영 DB의
벡터 컬럼이 채워지지 않은 것이다.

| 저장소 | 컬럼 | 타입 | 채워진 행 |
| --- | --- | --- | --- |
| `primary` (운영 DB, 5432) | `embedding_vector` | `json` | **7,025** / 228,681 |
| `staging` (pgvector, 55433) | `embedding` | `vector` | **228,681** / 228,681 |

양쪽 `index_status` 분포는 동일하다(ACTIVE 226,660 / DELETED 2,021).

> **(2026-10-16 정정)** 위 표의 컬럼명·타입·저장소 라벨은 틀렸다. 실측(2026-10-16) 기준으로 두
> PostgreSQL 저장소의 dense 컬럼 이름은 모두 `embedding`(`vector(1536)`)이고 `embedding_vector`
> 컬럼은 어느 쪽에도 없다 — 그 이름은 모델 매핑에만 있었다. `228,681`은 5435(`PGVECTOR_URL`)의
> 행 수이며 5432(`DATABASE_URL`)는 583,265행이다. 모델은 `embedding`으로 정정했고 Oracle 방언은
> `OracleEmbeddingColumnUnsupportedError`로 명시적으로 거부한다. 아래 "비대칭은 설계상" 결정의
> 근거(운영 검색이 그 컬럼을 읽지 않는다)는 그대로 유효하다.

**판정: 설계상 비대칭이며, 게이트가 뒤처진 것이다 (2026-10-11 결정).** 근거의 무게가
한쪽으로 기울었고, 처음 "결함일 수 있다"고 적었던 항목은 철회한다.

- **`_pair_findings`의 양쪽 요구가 잘못이다.** `left.embedding_present is False **or** right...`는
  sparse 저장소에도 dense 컬럼을 요구하는데, **sparse 검색은 그 컬럼을 읽지 않는다.**
  PostgreSQL sparse 검색은 `RagSearchEngine._postgresql_candidates()`가 `to_tsvector` +
  `plainto_tsquery`로 수행하고, 그 세션은 `get_rag_index_session()`(운영 DB)이다.
  dense는 `vector_search_repository`가 `get_vector_session()`(pgvector)**만** 쓴다.
  즉 저장소 역할이 실제로 갈려 있으므로 이 검사는 **한쪽만 소유한 컬럼을 비교**하고 있다.
- **`rag_chunk_terms`를 sparse 근거로 쓰지 말 것**: 운영 DB에 4,287,429행이 있지만,
  PostgreSQL 검색 경로가 그 테이블을 사용한다는 증거가 아니다. 그 테이블을 읽는 것은
  `OracleSparseSearchRepository`이며 Oracle 분기에서 쓰인다. 행 수는 데이터가 존재한다는
  근거일 뿐 검색 경로의 근거가 아니다 — 별도 성능·정합성 검증 대상으로 둔다.
- **Oracle 단일 저장소는 면제 대상이 아니다.** `is_oracle_vector_backend()`는
  `PGVECTOR_URL`이 없고 운영 DB가 Oracle일 때 native VECTOR를 고른다. 그 구성에서는
  두 side가 같은 세션에서 나오므로 **dense 검사가 그대로 적용되어야** 한다.

**운영 `bega_prod`의 `embedding_vector` 221,656건을 채우지 않는다.** 운영 검색이 읽지
않는 컬럼이고, 백필은 임베딩 비용과 쓰기 위험만 추가한다. 향후 dense 저장소를 통합하기로
결정하면 그때 별도 마이그레이션으로 다룬다 — 현재 결함 수정과 미래 아키텍처 전환을
섞지 않는다.

**따라서 이 게이트의 수정 방향은 역할별 검사 분리다**: sparse side는 임베딩 검사에서
제외하고, dense side는 활성 청크에 대해 필수로 요구한다. identity·content hash·
index version·index status 일치는 **양쪽 모두 그대로 필수**다. `embedding_present`가
`None`(측정 불가)인 경우는 dense에서 `False`와 구분해 실패 처리해야 한다 — 현재 구현이
`is False`만 보므로 측정 실패가 통과할 여지가 있다.

`unexplained=0`을 독립 검증으로 인용하려던 계획은 이 결과로 **보류**된다. 게이트를 고친 뒤
재측정해야 하며, **221,656건이 사라졌다는 이유만으로 `is_clean=True`를 확정하면 안 된다** —
두 저장소가 같은 228,681개 identity인지, dense 벡터의 차원·제로 벡터가 정상인지까지
함께 확인해야 한다.

## 2026-10-11 게이트 수정 후 재측정

역할별 검사로 고친 뒤 다시 쟀다. **`EMBEDDING_MISSING`은 0이 됐고, 대신 다른 차이가 드러났다.**

| 항목 | 수정 전 | 수정 후 |
| --- | --- | --- |
| 공통 키 | 228,681 | 214,681 |
| `unexplained_count` | 221,656 | **28,000** |
| 종류 | `EMBEDDING_MISSING` | `MISSING_IN_LEFT` 14,000 + `MISSING_IN_RIGHT` 14,000 |
| 해시·버전·상태 불일치 | 0 | 0 |

**수정이 오경보만 없앤 게 아니라 진짜 신호를 드러냈다.** 221,656건의 소음이 28,000건을
가리고 있었고, 그것이 이 게이트를 고친 실질적 이유다.

### 드러난 28,000건은 진행 중인 재색인이다 (결함 아님)

양쪽 모두 `game_play_by_play` 14,000건씩이고 **키 체계가 다르다**:

- `MISSING_IN_LEFT`(운영 DB에만) — 숫자 행 ID: `1991502`, `1991505`
- `MISSING_IN_RIGHT`(pgvector에만) — 복합 ID: `20210403SSWO0_107`, `20210403SSWO0_122`

같은 PBP 청크가 두 저장소에서 **다른 `source_row_id` 체계로 색인**되어 있다. 두 export를
대조하니 이 차이는 export 사이에 생겼고, 양쪽이 **같은 방향으로** 움직였다.

| export | PBP 키 수 | 숫자형 잔여 (primary) | 숫자형 잔여 (staging) |
| --- | --- | --- | --- |
| 1차 | 125,218 | 121,449 | 121,449 |
| 2차 | 125,218 | **54,100** | **40,100** |

즉 숫자 → 복합 ID 재색인이 **진행 중**이고, pgvector가 운영 DB보다 앞서 있다. 키 수는
양쪽 125,218로 동일하므로 유실이 아니다 — 아직 옮겨지지 않은 구간이 `MISSING_IN_*`로
보이는 것이다. **재색인이 끝나면 사라질 차이이며, 게이트에 반영할 대상이 아니다.**
`is_clean=False`를 결함으로 읽지 말 것. 다만 재색인이 멈춘 채 이 상태가 고정되면
그때는 조사 대상이다.

## 주의

- 운영 DB의 `rag_chunks.created_at/updated_at` 컬럼은 추적 마이그레이션 밖에서 추가된 것일 수 있다.
  export는 해당 컬럼 조회를 시도하고 실패하면 timestamps 없이 재시도한다(fallback).
- reconciliation은 절대 양쪽 저장소를 수정하지 않는다(read-only). 수정은
  `propagate_rag_index.py` / `tombstone_rag_chunks.py` 등 전용 경로로만.

## 2026-08-23 갭 원인 규명 결과

보관 매니페스트(08-22 17:40 export) 재분석. staging 전용 13,760청크의 정체:

| 원인 | 건수 | 내용 |
| --- | --- | --- |
| 팀 코드 ID 드리프트 | 4,321 | player_season_batting 2,424 + pitching 1,897. staging은 정규화 코드(KIA/SSG/DB/HH/KH/LG), 프로덕션은 원본 코드(HT/SK/OB/BE/NX/MBC)로 `source_row_id` 구성 → 동일 데이터가 다른 키로 존재 |
| 역사 데이터 미인덱스 | 9,252 | game 8,242(1982~2000 + 2001×3 + 2018×2), team_standings_daily 584(1982), game_lineups 74, game_play_by_play 350, awards 2. **프로덕션 rag_chunks에는 1980·1990년대 game 청크가 0건** (staging은 각 2,725/4,980건) |
| 잔여 시즌 스탯 갭 | 187 | 코드 치환으로도 해소 안 되는 batting 104 + pitching 83 |

**근본 원인(추정)**: 프로덕션 리빌드(08-21)는 역사 백필 소스(1982~2001)를 인덱싱하지 않았고,
staging 빌드(08-20)는 역사 백필이 반영된 소스에서 전체 스코프로 실행됨.
또한 선수 시즌 ID에 팀 코드가 포함되어 코드 정규화 시점 차이가 identity 불일치를 만듦.

**후속 조치 권고**:
1. 프로덕션에 역사 소스(1982~2001) 재인덱스 — 실행 절차는
   `Docs/runbooks/OPERATIONAL_RUNBOOK.md` §3-3 참조
2. `source_row_id`의 팀 코드 자리를 연도·선수만 남기거나, 코드 정규화 규칙을 양쪽 동일 적용
   (identity 계약: `Docs/references/rag_source_contract.json` 갱신 필요)
3. `awards` 등 autoincrement 숫자 ID는 저장소 간 불안정 — 안정 키(year+award_type+player_name 등)로 전환 검토

정합성 게이트(주간 권장): 양쪽 매니페스트를 export 후
`python3 -m src.cli.rag.reconcile_rag_stores compare --fail-on-unexplained`.
`<공통 시점>`을 손으로 넣지 않는다 — 사이드카에서 스스로 정하고 어떤 규칙을
적용했는지 `as_of_source`로 보고한다(양쪽 사이드카가 없을 때만 컷오프 없이 전부
UNEXPLAINED로 계산된다).
unexplained > 0이면 원인 조사, TIME_EXPLAINABLE만 증가하면 정상 증분.

증거: `data/archive/workspace_cleanup_20260823/rag_reconciliation_20260823/gap_resolution_summary.json`, `exhaustive_resolution.json`

## 2026-08-28 Oracle Tombstone Audit

The production single-store audit reported 2,021 deleted rows while keeping the
index consistent. A read-only identity audit confirmed that all 2,021 deleted
rows were historical team-code rekeys, not missing source records:

- `player_season_batting`: 1,175 deleted legacy identities, each with exactly
  one current `REGULAR/KBO1` row under a canonical team code.
- `player_season_pitching`: 846 deleted legacy identities, each with exactly
  one current `REGULAR/KBO1` row under a canonical team code.
- Legacy-to-canonical mappings were `BE→HH`, `HT→KIA`, `MBC→LG`, `OB→DB`,
  and `SK→SSG`.
- All deletions were updated in the same bounded batch at
  `2026-08-27T01:33:02` through `2026-08-27T01:33:25`.

This is classified as `EXPECTED_IDENTITY_REKEY`; no restore, purge, or full
reindex is indicated. Evidence is preserved in
`data/recovery/rag_tombstone_identity_rekey_audit_20260828.json`.

The classification is reproducible with the read-only audit command:

```bash
python3 -m src.cli.rag.audit_rag_tombstones --json --fail-on-unexplained
```

The default command only reports findings. `--fail-on-unexplained` is the
explicit gate for automation; it never restores, purges, or reindexes rows.

## 2026-08-28 Exporter Verification

The identity exporter now selects the backend-specific vector column:
`embedding_vector` for Oracle native VECTOR and `embedding` for PostgreSQL
pgvector. The previous generic `embedding` expression produced a false
`EMBEDDING_MISSING` result against Oracle even though the native vector audit
was healthy.

After the fix, primary and staging exports each contained `221,554` rows and
the reconciliation reported `unexplained=0`. This local environment has no
`PGVECTOR_URL`, so `staging` intentionally falls back to the canonical Oracle
session; the result is a clean self-comparison, not independent PostgreSQL
staging evidence. An independent staging gate remains pending until a
separate pgvector endpoint or preserved staging manifest is available.

> **이 절은 2026-08-28 시점 기록이다.** 그때는 `PGVECTOR_URL`이 없어 `staging`이
> `primary`로 폴백했고, 그래서 `unexplained=0`이 구성상 보장되는 자기 비교였다.
> **이후 `PGVECTOR_URL`이 설정되어 두 side가 분리됐고, 2026-10-10에 처음 재실행했다**
> — 결과는 위 "2026-10-10 최초 교차 검증 실측" 참고. **`unexplained=0`이 아니다**
> (221,656건, 전부 `EMBEDDING_MISSING`). 따라서 이 절의 `unexplained=0`은 여전히
> 독립 검증으로 인용할 수 없다 — 이유가 "안 돌려서"에서 "돌렸는데 깨끗하지 않아서"로
> 바뀌었을 뿐이다.

## Tombstone Gate Policy

`rag_audit_sentinel_job` currently runs the sparse/vector consistency and sparse
postings checks only. The tombstone classifier remains a separate read-only
command because a deleted game or document can be intentional and is not
automatically an identity rekey.

- Use `audit_rag_tombstones --json` for report-only monitoring.
- Use `--fail-on-unexplained` only for an explicit review gate; it does not
  restore, purge, or reindex rows.
- Do not add the fail flag to the daily sentinel until approved intentional
  deletion identities have a documented allowlist or source-level reason.
## 2026-10-12 진행 중인 백필 갭 실측 — `unexplained=393`은 결함이 아니다

첫 실전 조건이 왔다. 양쪽 export 시각이 갈리고 그 사이에 데이터가 추가됐다.

| 항목 | 값 |
| --- | --- |
| left / right 행 수 | 229,124 / 228,731 |
| 공통 키 | 228,731 |
| `unexplained_count` | **393** |
| 종류 | `MISSING_IN_RIGHT` 393 |
| 출처별 | `milestone` 353 + `press_release` 40 |
| `time_explainable_count` | **0** |
| `as_of_source` | `manifest` (컷오프 적용) |
| `is_clean` | false |

### 판정: 대기 중인 백필 — 조치하지 않는다

`MISSING_IN_RIGHT` 393건은 **모두 primary에만 있고 pgvector에는 없다.** 두 저장소의
타임라인을 보면 성격이 분명하다:

| 시점 | primary(`DATABASE_URL`) | pgvector(`PGVECTOR_URL`) |
| --- | --- | --- |
| 10/11 15:57 | `press_release` 40 | `press_release` 40 — **같은 스냅샷** |
| 10/11 22:15 | `press_release` 80, **`milestone` 353** 추가 | 변화 없음 |
| 10/12 10:47 (실측) | 80 + 353 | 40 |

identity 대조가 이를 확정한다 — **pgvector의 `press_release` 40건은 primary 80건의 부분집합**
(교집합 40, pgvector만 0). 마지막 수정 시각도 정확히 일치한다(양쪽 모두 10-11 15:57).
즉 **pgvector는 10/11 15:57 시점에 박힌 스냅샷이고**, 이후 추가분 40건과 `milestone` 353건은
`milestone`가 pgvector에 **0건**인 것까지 포함해 **아직 백필이 돌지 않았다.**

야간 `rag_vector_backfill`(02:30)이 이 갭을 닫는 정상 진행 중 상태다. **게이트가 드리프트를
발견한 게 아니라, 진행 중을 올바르게 드러낸 것이다.**

### 왜 `TIME_EXPLAINABLE`이 0인가 — 그리고 왜 그래야 하는가

컷오프는 적용됐는데(`as_of_source=manifest`) 0건만 분류했다. 이건 **맞는 동작**이다.
`TIME_EXPLAINABLE`의 정의는 "기준 시각 **이후에** 쓰여 상대편 export에 아직 안 비친 행"이고,
이 393건은 컷오프(10:47)보다 **앞선** 10/11 15:57~22:15에 쓰였다. 시점 차이가 아니라
**백필 대기**이므로 그 범주가 아니다.

여기서 한 가지 정직한 한계를 남긴다. 컷오프를 staging 스냅샷 시각인 10/11 15:57로
**명시**했다면 `press_release` 40건은 `TIME_EXPLAINABLE`로, `milestone` 353건은
`UNEXPLAINED`로 갈려 **대기 중과 실제 누락을 구분해줬을 것**이다. 현재는 둘 다
`MISSING_IN_RIGHT` 393으로 뭉뚱그려진다.

**그래도 세분화하지 않는다.** 두 가지 때문이다.
(1) 백필이 정상적으로 05:30에 돌아가면 이 분기는 **영영 실행되지 않는다** — 절대 실패할
수 없는 로직을 게이트에 넣는 것은 게이트가 아니다(이 저장소의 다른 지점에서도 같은 논리로
차원 게이트를 만들지 않았다).
(2) 이 개선이 필요하다는 판단 자체가 **실측으로 검증되지 않은 상태**다. 지금 보이는 숫자가
393으로 곧 닫힐 값인데, 그때를 거쳐도 목적이 없다고 확인된 뒤에야 설계할 대상이 생긴다.

### 남는 실측 공백

이 절은 `TIME_EXPLAINABLE`이 0이 아닌 사례를 아직 **보여주지 못했다.** 위 393건도
분류가 0이었으므로, 컷오프가 실전에서 값을 하는 순간은 아직 오지 않았다. 무관해 보이지만
아니며 — 10/11의 28,000건 PBP 차이는 이 기능이 없었으면 하드 드리프트로 보고됐을 차다.
데이터가 실제로 두 저장소에서 서로 다른 시점에 쓰이는 재색인 상황이 있어야 발동한다.

## 2026-10-12 기록 정정 — 393건 중 40건은 "대기"가 아니라 **중복**이었다

위 절의 판정(`393 = 야간 백필이 닫을 대기분`)은 **40건에 대해 틀렸다.** 353건
(`milestone`)은 맞았지만, `press_release` 40건은 대기 중인 신규 데이터가 아니라
**같은 40건이 legacy 키로 한 번 더 만들어진 중복**이었다.

### 원인

`src/services/rag_indexer.py`의 `index_press_releases`가 `meta.source_row_id =
str(r.id)`를 썼고, `RagChunkRepository`는 그 필드를 identity 폴백으로 쓴다. 반면
census의 자연키는 KBO 공고번호(`notice_id`)다. 그래서 이 인덱서가 돌 때마다 같은
공고가 `id` 키로 한 벌 더 생겼다 — 소스 40행에 대해 sparse 80청크(내용 동일),
pgvector 40청크.

### 그대로 뒀다면 벌어졌을 일

"pgvector가 primary보다 40 뒤처졌다 → 백필이 메운다"는 판단대로 05:30 백필이 돌면,
그 백필은 이 40건을 **중복 그대로 pgvector에 복사**해 80건으로 만든다. 갭이 닫히는
것처럼 보이면서 오염이 양쪽으로 퍼진다. 실제로 백필 preview가 `gap_rows: 393`을
보고했고, 중복 40건을 tombstone한 뒤에야 `353`이 됐다.

### 조치

| 순서 | 작업 | 결과 |
| --- | --- | --- |
| 1 | `index_press_releases`가 `stable_press_release_source_row_id(r.notice_id)`를 쓰도록 수정 | 커밋 `00e8e862` |
| 2 | sparse의 `id` 키 40청크 tombstone (내용 동일 확인 후) | `gap_rows 393 → 353` |
| 3 | 백필 실행 | `copied=353 failed=0`, `is_clean: true` |

### 이 정정이 바꾸는 판단

위 절의 "393은 곧 닫힐 값이므로 세분화하지 않는다"는 **393이 순수 대기분일 때만**
성립한다. 실제로는 그 안에 중복이 섞여 있었고, **중복과 대기는 백필을 돌리기 전에
구분해야 하는 대상**이었다 — 구분 없이 돌리면 중복이 복제된다. 즉 "절대 실패할 수
없는 분기는 게이트가 아니다"라는 논리는 이 사례에서 **전제가 틀렸다.**

### 함께 고친 게이트 오보

`reconcile_rag_stores`의 export가 `rag_chunks` **전체 행**을 선택해(`index_status`
필터 없음) primary가 tombstone한 행을 `MISSING_IN_RIGHT`로 **영구 오보**했다. 위
40건을 tombstone한 순간부터 매 실행마다 40건이 drift로 보고될 상태였다. 양쪽 export에서
DELETED를 제외하도록 고쳤다 — 방향이 중요하다. 한쪽만 제외하면 의도적 부재가 누락으로
보이고, 양쪽을 제외하면 **반대 방향 drift(pgvector는 ACTIVE인데 primary가 DELETED)는
`MISSING_IN_LEFT`로 그대로 탐지**된다.

실측 결과: 양쪽 226,432행, `unexplained_count: 0`, `is_clean: true`.

## 2026-10-16 재플랫폼 — dense 컬럼 정합, 정본 미결, 자연키 이관 누락

### 두 저장소의 dense 컬럼은 이제 `embedding`이다

`32c5fffb`(2026-10-16)가 `RagChunk`의 컬럼 매핑을 `embedding_vector`에서 `embedding`으로
정정했다. 그 이전에는 모델만 `embedding_vector`(JSON)를 가리켜 `select(RagChunk)`가
`UndefinedColumn`으로 실패했고, 빌더 증분 선택·전파·게이트가 **함께** 깨져 있었다.
Oracle 방언은 `OracleEmbeddingColumnUnsupportedError`로 **명시적으로 거부**한다 —
Oracle의 물리 `EMBEDDING`은 레거시 JSON이라 그대로 쓰면 벡터 인덱스를 조용히 오염시킨다.

실측(2026-10-16):

| 저장소 | 컬럼 수 | `embedding` | `index_status` | `index_version` | 행 |
| --- | --- | --- | --- | --- | --- |
| `5432/bega_prod` | 33 | 있음 | 있음 | 있음 | 583,265 |
| `5435/kbo_rag_retired_202610` | 23 | 있음 | 있음 | 있음 | 228,681 |

즉 **모델이 요구하는 컬럼이 두 저장소 모두에 있다.** "저장소 코드와 호환 불가"라는
2026-10-13 관측은 당시 `bega_prod`가 30컬럼(`embedding`·`index_status` 없음)이던 시점의
것이며, 지금은 유효하지 않다.

### 자연키는 `bega_prod` 583K 인덱스로 이관되지 않았다

2026-10-11~12에 이 작업이 부여한 자연키가 새 인덱스에 **없다**(실측):

| 키 | `bega_prod` 583K |
| --- | --- |
| `awards/2025_MVP_NONE_폰세` | 0건 |
| `awards/2025_골든글러브_외야수_안현민` | 0건 |
| `team_events/2026-06-27` | 0건 |
| `press_release/9646` | 0건 |

583K 인덱스의 `source_row_id`는 다른 규약을 쓴다 — `id=N`, `season_id=N`,
`id=N#part2`가 테이블마다 섞이고, `game` 청크가 참조하는 `id=1..999`는 도메인
`game.id`(6320~597890)와 대응하지 않는다. 즉 재플랫폼은 이 작업과 **다른 키 체계**로 만든 별개 인덱스이고(아래 "정본 판단
근거"의 실측 참조), 이 작업의 자연키는 그쪽에 반영되지 않았다.

### 정본 판단 근거 — 새 인덱스의 신원은 도메인과 분리돼 있다 (2026-10-16 실측)

`bega_prod` 583K의 `source_row_id`는 도메인 테이블의 PK가 **아니다**.

| 테이블 | 도메인 `id` 범위 | 청크 `source_row_id` 범위 | 대응 |
| --- | --- | --- | --- |
| `game` | 6320 ~ 598,409 | **1 ~ 6,241** | **0 / 6,199** |
| `game_batting_stats` | 29,129,541 ~ 36,549,718 | 291,750 ~ 440,838 | **0 / 139,189** |
| `game_lineups` | 27,570,699 ~ 36,810,818 | 304,292 ~ 453,356 | — |
| `game_summary` | 42,543 ~ 234,056 | 88,194 ~ **814,774,416** | — |

`game`은 1부터 시작하는 자체 순번이고, `game_summary`는 도메인 최대값의 3,500배가
넘는 값을 포함한다. 즉 새 인덱스는 **도메인 행을 특정할 수 없는 키**를 쓴다 —
재색인·증분 갱신에서 어느 행인지 되짚을 수 없고, 이 저장소의 자연키·reconcile 계약과
근본적으로 다른 체계다.

따라서 **"컬럼이 맞는다"와 "신원이 맞는다"는 다른 문제**다. `32c5fffb` 이후 두 저장소
모두 모델 컬럼(`embedding`/`index_status`/`index_version`)을 갖지만, **신원이 도메인에
매이는 쪽은 폐기 저장소뿐**이다.

### 커버리지는 상호 보완적이다 — 정본 단일 선택은 손실이다

| 새 인덱스(583K) 전용 | 폐기 인덱스(228K) 전용 |
| --- | --- |
| `game_batting_stats` 139,189 | **`game_play_by_play` 125,218** |
| `game_inning_scores` 129,996 | `player_basic` 8,066 |
| `game_lineups` 139,066 | `team_standings_daily` 5,603 |
| `game_summary` 73,166 | `game_highlights` 3,850 |
| `game_pitching_stats` 49,100 | `teams` 47 · `press_release` 40 |
| `game_metadata`+`game_flow_summary` 10,782 | `team_events` 50 · `stat_rankings` 48 |
| `kbo_seasons` 667 | `kbo_definitions` 25 · `futures_schedule` 254 |

폐기 인덱스에 `game_batting_stats`가 **0**이고, 새 인덱스에 `game_play_by_play`가
**0**이다. 어느 쪽을 정본으로 삼아도 반대편 영역이 빈다 — 다만 새 인덱스의 게임 통계는
신원을 되짚을 수 없으므로, 그 영역은 새 인덱스에서 가져올 것이 아니라 **도메인에서
폐기 방식(도메인 id 기반)으로 다시 뽑아야** 한다.

### 현재 상태

- 사용자 결정(2026-10-16): 폐기 저장소(5435)를 정본으로 유지 — **신원 정합 근거로 정당하다**.
- `.env`의 `PGVECTOR_URL`은 `5435/kbo_rag_retired_202610`을 가리킨다(2026-10-13 변경,
  백업 `.env.bak_20261013_221338`).
- 폐기 쌍의 sparse 짝(`5435/kbo`, 223,114행)은 08-21~09-24 스냅샷이라
  dense(10-09~10-10)와 시점이 다르다 — 교차 검증의 짝으로는 한계가 있다.

### `bega_prod` 583K 인덱스에 벡터 인덱스가 없다 (2026-10-16 실측)

`pg_indexes`에 `ivfflat`·`hnsw`가 **없다**(pkey와 `content_tsv` GIN만). 583,265행에서
dense 검색은 **전수 스캔**이 된다. 런북 §9.7의 "HNSW 인덱스: 보류"와 같은 상태이며,
PostgreSQL dense 경로를 활성화할 때 함께 생성해야 한다.

## 2026-10-19 실측 — 저장소 상태와 감사 게이트의 짝

### 양 저장소

| side | 저장소 | rows | max_id | 마지막 쓰기 (UTC) |
| --- | --- | ---: | ---: | --- |
| `primary` | `DATABASE_URL` / `bega_prod` | 606,640 | 1,325,772 | 2026-10-19 14:23 |
| `staging` | `PGVECTOR_URL` / `5435 kbo_rag_retired_202610` | 228,681 | 236,807 | **2026-10-10 19:15** |

staging은 10-10 이후 쓰기가 없다 — 폐기 개명(10-13) 뒤로 갱신되지 않는 스냅샷이고,
`max(updated_at)`이 그 시각에 고정돼 있다. primary는 계속 자란다.

`game_play_by_play`는 10-18에 "폐기 전용 125,218 / 새 인덱스 0"이었는데, 10-19
primary에 **7,274행**이 있다(14:23 갱신). 새 인덱스가 PBP를 부분적으로 인덱싱하기
시작했다는 뜻이며, 도메인 288만 행 대비로는 여전히 미미하다.

### 드라이버 표기 결함 — `vector_engine` import 크래시 (수정됨)

`39b1081f`가 psycopg2를 의존성에서 제거한 뒤에도 `.env`의 `PGVECTOR_URL`은
`postgresql+psycopg2://`를 지정한다. `create_engine`은 이 URL에서 `import_dbapi`로
`ModuleNotFoundError`를 던지는데, `_VECTOR_ENGINE_EXCEPTIONS`가
`(SQLAlchemyError, RuntimeError, OSError)`뿐이라 **잡히지 않고 모듈 import가 죽었다**.
`vector_engine`을 import하는 호출자 — `vector_search_repository`, `build_rag_index`,
`audit_rag_index`, `reconcile_rag_stores` 등 — 는 `is_pgvector_available()`로 물어볼
기회조차 얻지 못하고 **무관한 import 줄에서 `ImportError`**를 받았다.

수정은 예외 튜플에 `ImportError`를 넣는 것이다. 드라이버 부재는 **설정 상태**이고,
가용성 가드가 보고하도록 존재하는 바로 그 상태다. 실증: `.env`를 고치지 않고도
`import src.db.vector_engine`이 성공하고 `is_pgvector_available()`이 `False`를
반환한다. 드라이버 자체는 설치돼 있다(psycopg 3.3.6) — 남은 것은 URL 표기 한 줄이며,
환경 파일이므로 저장소가 아니라 배포가 고칠 몫이다.

**이 결함은 로컬 환경에서 확인한 것이다.** 아래 원격 incident는 `exit 1`(도달 가능 +
내용 불일치)이므로 그 호스트에서는 dense 저장소가 열렸다. 같은 원인으로 묶으면 안 된다.

### 감사 게이트는 서로 다른 신원 체계의 두 저장소를 짝지어 비교한다

`RAG_INDEX_DB_URL`이 없으면 `primary`는 `DATABASE_URL`, `staging`은 `PGVECTOR_URL`로
해석된다("백엔드 해석" 절). 현 구성에서 그 둘의 공통 신원은 **534건(0.236%, 10-18
실측)**이므로 `audit_index_sessions`의 비교는 구조적으로 항상 불일치를 낸다.

`scheduler:rag_audit_sentinel:warning`이 10-17·10-18에 열렸고 메시지는
"retrievable chunks are missing embeddings or sparse postings"였는데, primary의 임베딩
누락은 **실측 0건**이다(606,640 / 606,640, 최근 7일 생성분도 100%). 감사 도구는 저장소
불가를 `EXIT_STORE_UNREACHABLE = 2`로 정확히 분리하므로, 이 메시지가 뜻하는 것은
"인덱스 내용이 일관되지 않다"이며 "임베딩이 없다"가 아니다. 짝 자체가 성립하지 않는
구성이 원인 후보다.

`audit_index_sessions`는 양쪽 **전체 행**의 신원 5컬럼(`source_table`, `source_row_id`,
`content_hash`, `index_version`, `index_status`)을 메모리로 올려 비교한다 — 835,321행
기준이며, 이 짝에서는 매일 같은 대량 findings를 다시 만든다.

**따라서 감사를 살리려면 짝을 맞추거나(단일 저장소 모드) 비교 대상을 바꿔야 한다.**
현 상태로는 같은 경고가 매일 반복되고, 어떤 조치로도 닫히지 않는다 — `alert_success`는
`exit_code == 0`에서만 나오고, 이 구성은 그 코드에 도달할 수 없다.
