# 양현종 KIA 신원 병합 실행 기록 (3632 → 77637) — 2026-12-18

> **현황 (2026-12-18)**
> - 병합·기본 행 정정(`team KH→KIA`, `position NULL→투수`)·`2010 WE` 중복 행 정리·RAG lifecycle 폐기·검색 골든 2건 반영 완료.
> - 후속 재산출 비교 대상: **2020 시즌**, **2010 KIA 29G**.
> - `77637`의 legacy 청크 `id=6575`(2024 KS)와 `rag_golden_benchmark_dataset.json`은 이번 범위에서 **미수정 유지**.
> - `55370`(2006년생 KH 3루수)은 동명이인으로 유지 → 팀·역할 미지정 프로필 질의는 `AMBIGUOUS` 지속.

## 결론

`player_basic` 3632(KIA·투수)를 77637(KIA·투수)로 병합했습니다. 3632를 참조하던 도메인 행
172건(`player_season_pitching` 18 포함)은 전부 77637로 이관되거나 충돌 병합됐고, 병합 후
3632 참조는 0건입니다. `players.id=3632`는 이 선수가 아니라 **권윤민(77632)** 이므로 손대지
않았습니다. `2010 WE REGULAR` 행(`player_season_pitching.id=467687`)은 경기 근거가 0건인
KIA 행의 복제라 백업 후 삭제했고, 그 청크는 lifecycle로 폐기했습니다.

## 근거

### 동시 출전 실측 (§15와 같은 방법)

`PLAYER_REGISTRY_INTEGRITY_AUDIT_20261207.md` §15 표에는 **양현종 행이 없습니다**(박세웅·김현수·김도영만).
이번에 같은 방법으로 직접 쟀습니다.

| 테이블 | 3632 경기 | 77637 경기 | 겹침 |
|---|---|---|---|
| `game_pitching_stats` | 7 | 571 | **0** |
| `player_game_pitching` | 7 | 412 | **5** |

겹친 5경기(`20120525LGHT0`·`20120616LGHT0`·`20120628HTLG0`·`20200904HTLT1`·`20201007HHHT1`)는
안타·실점·자책·탈삼진이 모두 동일하고, 볼넷(2/3/1 vs 0) 3건·이닝 2 vs 0 1건·승패 스냅샷
(9-6, 9-8 vs 0-0) 2건만 달랐습니다. **동일 인물 이중 등록의 강한 증거이지만 §15의 "스탯까지
동일" 기준을 전부 충족하지는 않습니다.**

### 기본 행 비교 (병합 전)

| 필드 | 3632 | 77637 |
|---|---|---|
| team | **KIA** | **KH (키움)** |
| position | 투수 | **NULL** |
| status | active (`canonical_fb`) | active (`profile`) |
| draft_info | `07 KIA 2차 1라운드 1순위` | NULL |
| birth_date (player_basic) | NULL | NULL |
| birth_date (players) | NULL (players.id=47744) | **1988-03-01** (players.id=3633, debut 2007) |
| updated_at | 2026-05-20 | 2026-10-24 |

## 병합 정책 (충돌 행)

`scripts/maintenance/merge_player_identity.py`가 컬럼 단위로 판정합니다.

1. modern이 NULL이면 legacy를 채택.
2. 시즌 승패(W-L)는 **legacy가 부분 스냅샷이 아니고 공식 프로필이 타당 범위(`0 < W+L`, 각 30 이하)** 면
   modern이 0이 아니어도 legacy를 채택. 부분 스냅샷(2020: 2G)이거나 legacy가 `0-0`·NULL이면 modern 유지.
3. 시즌 카운팅 컬럼은 경기 단위 합계(`player_game_pitching`, legacy 이닝아웃이 NULL일 때만
   `game_pitching_stats` 추가)와 일치하는 쪽을 우선. legacy가 부분 스냅샷이면 modern 유지.
4. modern이 단일 시즌 불가능(승/패 30 초과·1,200아웃 초과)이면 누적 오염으로 보고 legacy 채택.
5. 경기 행에 승/패 2 이상(시즌 스냅샷)은 복사하지 않음.

Dry-run과 apply가 4개 컬럼에서 달랐던 것은 apply 트랜잭션이 먼저 경기 행을 77637로 재연결해
합산이 바뀌었기 때문입니다(2011 G 28 vs 29, 2011 피안타 116 vs 117, 2012 탈삼진 22 vs 26,
2015 자책 51 vs 50). **2011 G만 승인된 dry-run 값 29로 보정**했고(백업:
`player_season_pitching_467734_2011G_20261217T232638Z.json`), 나머지 3개는 병합 후 경기 합산이
적용값을 지지해 유지했습니다. 이 순서 의존성은 다음 병합 전에 도구에서 `plan-first`로 고쳐야 합니다.

## 실행

```
KBO_ALLOW_PLAYER_MERGE=1 ./venv/bin/python -m scripts.maintenance.merge_player_identity \
    --legacy-id 3632 --modern-id 77637 --apply --set-position 투수 --set-team KIA
```

`--apply`는 `KBO_ALLOW_PLAYER_MERGE=1` 없이는 exit 3으로 거부됩니다. 병합 전에 `TABLE_SPECS`에
`external_season_stats`·`game_play_by_play`·`game_summary`·`player_movements`를 추가했습니다 —
이 네 테이블이 `player_basic`에 RESTRICT FK를 가져(3632 참조 139건) 기존 도구로는 기본 행 삭제가
불가능했습니다. JSON 컬럼(`extra_stats`) 바인딩도 함께 수정했습니다.

## 백업 / 롤백 근거

- 병합 전 3632 참조 원본 174행: `data/repair_backups/player_3632_premerge_references_20261217T181550Z.json`
- 병합 트랜잭션 매니페스트: `data/repair_backups/player_identity_merge_20261217T181747Z_{basics,legacy_rows,modern_updates}.csv`
  (삭제 legacy 행 원본, modern 변경 전/후 68행)
- `2010 WE` 원본 행: `data/repair_backups/player_season_pitching_467687_2010WE_20261217T182748Z.json`
- 2011 G 보정 전 행: `data/repair_backups/player_season_pitching_467734_2011G_20261217T232638Z.json`
- RAG 청크 106건 백업(임베딩 제외): `data/repair_backups/player_3632_rag_cleanup_20261217T233101Z.{json,csv}`

## 검증 (병합 후 실측, bega_prod)

| 항목 | 값 |
|---|---|
| `player_basic` 3632 | **0행** |
| `player_basic` 77637 | 1행, `team=KIA`, `position=투수` |
| `player_basic` 55370 | 1행, `team=KH`, `position=3루수` — 무변경 |
| 도메인 테이블 3632 참조 | **0** (`game_play_by_play` 129→0, `external_season_stats` 6→0, `game_summary` 2→0, `player_movements` 2→0 포함) |
| `players` 레지스트리 | 47744(3632) 삭제 · 3633(77637) 유지 · 3632(권윤민 77632) 무관 유지 · 850(55370) 유지 |
| `player_season_pitching` 77637 | 25행 |
| 2010 REGULAR | **KIA 1행**(29G·498아웃·16-8) · WE 0행 |
| RAG 3632 | 24행 전부 `DELETED` (ACTIVE 0) |
| RAG `77637_2010_WE_REGULAR` | `DELETED` |
| RAG 77637 | ACTIVE 79 · DELETED 3 |
| 재인덱싱 임베딩 | **20/20** `vector_dims=1536`, `vector_norm>0` (2026 포함) |
| 인덱스 | GIN 2개(`content_tsv`, `search_tsvector`)·ivfflat(`embedding`) 모두 `indisvalid=true` |

## RAG lifecycle

- **선행 재인덱싱**: `player_basic:77637` + 시즌 17행 = **18건** 임베딩·upsert. `77637_2020_KIA_REGULAR`는 내용이 같아 **생략**. `rag_chunk_terms`(sparse)와 `embedding`(dense)이 같은 upsert 경로에서 갱신됩니다.
- **후행 폐기**: 3632의 ACTIVE 22건(`player_season_pitching` 19 = 18행 + 2026 잔재, `player_basic` 1, `player_movements` 2) + `77637_2010_WE_REGULAR` 1건 = **23건**을 `ACTIVE → DELETE_PENDING → DELETED`로 전이. 직접 DELETE 없음.
- **스모크 검색**:
  - `양현종 2026 성적` → 3632 **미노출**, `77637_2026_KIA_REGULAR` **2위**. 1위는 `77637_2026_KH_REGULAR`(타격)로, 77637에 붙은 KH 타격 청크가 별도 조사 대상입니다.
  - `양현종 프로필` → `player_basic:77637` **1위**, `player_basic:55370` 2위, 3632 미노출. 55370 동명이인 때문에 모호성은 남습니다.

## 골든셋

| 라벨 | 변형 | Recall@5 | MRR | hit_rate | Precision@5 | 커버리지 결손 |
|---|---|---|---|---|---|---|
| 원본 (`3632`) | BM25 | 0.0 | 0.0 | 0.0 | 0.0 | **2** |
| 원본 (`3632`) | ANN(vector) | 0.0 | 0.0 | 0.0 | 0.0 | **2** |
| 정정 (`77637`) | BM25 | **1.0** | 0.6667 | **1.0** | 0.2 | 0 |
| 정정 (`77637`) | ANN(vector) | **1.0** | **1.0** | **1.0** | 0.2 | 0 |

- `rag_golden_queries.json`: `prod_pitch_006` `3632_2026_KIA_REGULAR` → `77637_2026_KIA_REGULAR`, `prod_profile_030` `player_basic:3632` → `player_basic:77637`.
- 라우팅 100건: intent/route/entity accuracy 각 **1.0**, entity false positive **0.0**. 라벨이 규칙 파생 in-sample이므로 외부 기준 **NOT_VERIFIED** 병기.
- 양현종 라우팅 재판정: `stat_pitch_021`(2024 KIA 양현종 방어율)은 2024 KIA 시즌 행이 77637에만 있어 **VALID**. `entity_053`(2024 양현종 선수 정보)은 77637(KIA·투수)과 55370(KH·3루수)이 공존해 **AMBIGUOUS 유지**. 라우팅 골든 파일에는 3632 참조가 없어 수정하지 않았습니다.

## 남은 것 / 발견

1. **2020 시즌**과 **2010 KIA 29G**는 후속 재산출 비교 대상입니다.
2. `77637`의 legacy 청크 `id=6575`(2024 KS)는 유지했습니다.
3. `rag_golden_benchmark_dataset.json`은 수정하지 않았습니다 — 3632 참조 5건(`kbobench_factoid_006`·`comp_034`·`comp_040`·`slang_126` 등)이 남아 있습니다.
4. `55370`은 동명이인으로 유지합니다. 다만 `player_identities`의 양현종 행이 55370(`players.id=850`)에 붙어 있고, `player_season_pitching:55370_2026_KIA_REGULAR` 같은 잔재 청크도 검색에 노출됩니다(투구 원본 행 0). 별도 정비 대상입니다.
5. 스모크 1위를 차지한 `77637_2026_KH_REGULAR`(타격) 청크는 투수 77637에 붙은 타격 데이터로 보여 별도 확인이 필요합니다.
6. `merge_player_identity.py`는 현재 계획·적용을 테이블 단위로 교차 실행합니다. 다음 병합 전에 **plan-first**로 바꿔 dry-run과 apply를 구조적으로 일치시켜야 합니다.

## 후속 실측 (2026-12-21)

- **2010 KIA 29G 확인**: 시즌 행 `517516`(29G·498아웃·79실점·75자책)이 `game_pitching_stats` 합계(29G·498·79·75)와 정확히 일치. `player_game_pitching`에는 2010 행이 없다.
- **2020 재산출 비교**: 시즌 행 `471956`(29G·480아웃·94실점·85자책·3-6) vs 두 경기 테이블 합계 **31G·517아웃·99실점·90자책**. 병합 후 `player_game_pitching`과 `game_pitching_stats`가 517/99/90으로 **일치**하므로, 시즌 행이 2경기(37아웃·5실점·5자책) 짧습니다. 수동 행 수정 대신 시즌 재산출(player→team)로 고쳐야 하며 아직 쓰지 않았습니다.
- **55370 잔재 청크 정리**: `player_season_pitching:55370_2026_KIA_REGULAR`(ACTIVE)은 원본 투구 행이 0이라 lifecycle 폐기(`DELETED`). 백업: `data/repair_backups/player_55370_rag_cleanup_20261221T135830Z.json`. `player_identities`의 양현종 행이 55370(`players.id=850`)에 붙은 것은 유지합니다(2006년생 3루수 본인 행).
- **`77637_2026_KH_REGULAR` 타격 청크 조사**: 원본은 `player_season_batting.id=487301`(77637, 2026 REGULAR KH, 12G·36AB, `source=ROLLUP`)이고 청크 `1304115`는 ACTIVE입니다. 77637의 2026 타격 경기 행(`player_game_batting`·`game_batting_stats`·`game_lineups`)은 **0**이며 KIA 투수 신원과 모순됩니다. 55370은 자기 2026 KH 행(`487576`, 15G·40AB)과 경기 행을 보유합니다. **데이터 오귀속**으로 판정해 행 `487301`을 삭제하고(백업: `data/repair_backups/player_season_batting_487301_2026KH_20261221T141002Z.json`) 청크 `1304115`를 lifecycle 폐기했습니다(`DELETED`; 백업: `data/repair_backups/player_77637_2026KH_rag_cleanup_20261221T141021Z.json`). 77637 타격 행은 2007 KIA 1건만 남습니다.

## 실행 (2026-12-21)

- **2020 재산출**: `recalc_player_stats --season 2020 --pitching-only --dry-run` 결과 **287명**이 재작성 대상입니다. 범위가 넓어 전체 적용은 보류하고(별도 티켓), 아래 좁은 보정만 수행했습니다.
- **2020 전체 재산출 영향 분석(읽기 전용, 2026-12-22)**: 페이로드 287 vs 현재 행 347. 실제 값이 바뀌는 선수 **286명 / 319컬럼**, 다운그레이드(양수→0/NULL) **8컬럼**(`900504` 3건, `74359`·`60264`·`55995`·`50357`·`50298` 각 1건), `source`가 `AGGREGATED`로 바뀌는 선수 **285명**(대부분 `MANUAL_RECALC`). 페이로드가 없는 현재 행 60건은 모두 team이 있어 삭제 대상이 아닙니다. 77637은 이제 `source`만 다릅니다. 따라서 전체 적용은 별도 티켓에서 다운그레이드 8건과 source 전환을 검토한 뒤 결정해야 합니다.
- **다운그레이드 8건 내역**: `kbb` 6건(파생 비율, `walks_allowed=0`이라 0.0으로 계산됨)과 `900504`의 `walks_allowed 23→0`·`home_runs_allowed 2→0`. `900504`는 pseudo ID이고 경기 행의 walks/HR 합이 0으로 비어 있어, 저장된 23·2가 더 그럴듯합니다. 즉 전체 재산출을 다운그레이드 가드 없이 실행하면 안 됩니다.

## 2020 가드 배치 (2026-12-22)

- `scripts/maintenance/repair_pitcher_season_batch.py`로 287 페이로드를 가드 적용했습니다: **4행 / 25컬럼** 갱신, 다운그레이드 **8건 스킵**, `source` 등 meta **286건 보존**, unmatched 0. 백업: `data/repair_backups/pitcher_season_batch_2020_20261222T014207Z.json`. `900504`·`kbb`처럼 다운그레이드뿐인 행은 쓰지 않았습니다.
- **LT 팀 투구 재계산**: 팀 행이 `4,351아웃·855실점·782자책·1,174K`로 선수 합계와 일치합니다. KH·NC는 이미 일치해 쓰지 않았습니다.
- **RAG 재인덱싱**: 변경된 4개 시즌 청크(`64051`·`68529`·`69974`·`78536` 2020)를 갱신했습니다(백업: `data/repair_backups/player_2020_batch_rag_reindex_20261221T164332Z.json`; 4/4 ACTIVE·1536차원·양수 norm·`content_tsv` 존재).
- **55370/entity_053 종결**: `PlayerIdResolver.resolve_id`는 `team_code`가 없으면 `None`을 반환하는 설계 계약이므로 identity 행 추가로는 모호성이 해소되지 않습니다. 라우팅 `entity_053`은 `AMBIGUOUS` 유지, 파일·DB 변경 없음.
- **2020 `source` 정책(2026-12-22)**: 값이 일치하는 279쌍은 `source`만 다릅니다(현재 분포 `MANUAL_RECALC` 302·`PROFILE` 42·`AGGREGATED` 3, 페이로드는 전부 `AGGREGATED`). 일괄 재라벨링은 실제로 재작성하지 않은 값의 출처를 바꾸는 것이라 하지 않았습니다. 재적용 dry-run은 `0행 / 0컬럼 / 다운그레이드 8 스킵 / meta 286 보존`으로 **멱등**입니다.
- 2020 전체 재산출(나머지 282명, `source` 전환 포함)은 여전히 별도 티켓입니다.
- **2020 77637 단일 행 보정**: `scripts/maintenance/repair_pitcher_season_single_row.py`(신규)로 `player_season_pitching.id=471956`의 14개 컬럼을 공식 집계 페이로드로 UPDATE했습니다(`31G·31GS·517아웃·172.3이닝·99실점·90자책·149K·64볼넷·746TBF`). `source=MANUAL_RECALC`와 `team_code=KIA`는 보존했습니다. 백업: `data/repair_backups/player_season_pitching_77637_2020_id471956_20261221T232702Z.json`. 적용 중 병행 세션이 이닝 480→517을 먼저 고쳐(14:24:06) 그 컬럼은 diff에서 빠졌고, PK + pre-image 가드 UPDATE는 1행만 갱신한 뒤 별도 연결에서 `G=31 outs=517 RA=99 ER=90 SO=149 W-L=3-6`을 검증했습니다.
- **KIA 2020 팀 투구**: 선수 시즌 합계가 팀 행과 이미 정확히 일치했습니다(3,728아웃·889실점·815자책·1,178K). `recalc_team_stats --season 2020 --team-id KIA --pitching-only --dry-run`의 변경도 0이라 팀 쓰기는 생략했습니다.
- **2020 RAG 청크**: `77637_2020_KIA_REGULAR` 1건 재인덱싱(백업: `data/repair_backups/player_77637_2020_rag_reindex_20261221T142822Z.json`). 결과 `ACTIVE`·`vector_dims=1536`·`vector_norm=10.25`·`content_tsv` 753자, 스모크 질의 `양현종 2020 성적`에서 **1위**. `rag_chunk_terms`는 Oracle 전용 경로(`_term_index_enabled`가 oracle dialect에서만 참)라 PostgreSQL에서 0행이 정상이며, PG sparse는 `content_tsv`/GIN이 담당합니다.
- **벤치마크 골든**: `rag_golden_benchmark_dataset.json`의 3632 참조 7곳(5개 엔트리: `kbobench_factoid_006`·`comp_034`·`comp_040`·`slang_126`, `player_id` 필드 포함)을 77637로 교체했습니다. 교체 대상 청크 3종(`77637_2026_KIA_REGULAR`·`77637_2024_KIA_REGULAR`·`player_basic:77637`)은 모두 ACTIVE·임베딩 보유를 확인했습니다.
- **plan-first 전환**: `merge_player_identity._execute`가 전 테이블 계획을 먼저 세운 뒤 적용하도록 `_TablePlan`으로 분리했습니다. dry-run과 apply의 `modern_updates`가 동일함을 고정하는 회귀 테스트를 추가했습니다(도구 테스트 30건, `tests/maintenance` 77 passed).

## 신원 잔여 감사 (2026-12-22)

- **진단 도구**: `scripts/investigations/audit_yang_hyeonjong_77637_55370.py` (읽기 전용, PostgreSQL에서 `SET TRANSACTION READ ONLY`). 출력: `data/repair_backups/audit_77637_55370.json`.
- **77637 타격 / RAG**: `player_season_batting`에 `77637_2026_KH_REGULAR` 행은 없고(12-21 삭제 완료) 청크 `1304115`도 `DELETED`입니다. 77637의 타격 행은 2007 KIA(`id=2741`) 1건뿐이며, 55370의 타격 5행·게임 타격 36경기는 전부 KH 소속으로 2006년생 3루수 본인 데이터입니다. → **종결**.
- **55370 투구 / RAG**: `player_season_pitching` 0행, `game_pitching_stats` 0행, 청크 `1304339` `DELETED`. → **종결**.
- **`player_identities` 3633 누락 보완**: `players.id=3633`(77637, KIA 투수)에 primary 신원 행이 없어 `id=3798`(`name_kor='양현종'`, `is_primary=TRUE`, notes에 77637·1988-03-01 명시)을 추가했습니다. `players.id=850`(55370)의 기존 행 `id=1239`는 그대로 둡니다(동명이인 각자 primary). 롤백: `DELETE FROM player_identities WHERE id = 3798;`.
- **새 발견 (후속)**: 2007 KIA 타격 `id=2741`에 ACTIVE 청크가 둘입니다 — `1114030`(구규약 `id=2741`, 163자, `indexed_at` NULL)과 `1624290`(현행 `77637_2007_KIA_REGULAR`, 483자). `content_hash`가 달라 단순 중복이 아니므로 임의 폐기하지 않고 `RAG_IDENTITY_PHASE_B_PLAN.md`의 재키 작업으로 넘깁니다.
- **전수 진단 (같은 날, 읽기 전용)**: `players` 7,718행 중 **4,240행(55%)에 신원 행이 없습니다**(ACTIVE 2,038/4,969, RETIRED 2,202/2,749). 기존 신원 3,797행 중 3,796행이 primary라 "일부만 primary" 문제가 아니라 "신원 자체가 없음"입니다. 같은 이름인데 일부만 신원이 있는 **동명이인 혼재 그룹은 1,241개 이름 / 3,419행**으로, 양현종은 그중 하나입니다. `(name, birth_date)` 중복 `players` 행은 8그룹/16행뿐이라 대량 중복이 주원인은 아니며, birth_date가 NULL인 레거시 행이 동일인 판정을 어렵게 합니다. 결과: `data/repair_backups/identity_gap_diagnostics.json`.
- **백필은 별도 계획**: 4,240행 일괄 INSERT는 동일인 판정 규칙(이름+생년+팀 이력, NULL 생년 처리) 없이 하면 동명이인을 잘못 묶습니다. `player_identities`에 `(player_id, is_primary)` 불변식도 아직 없습니다.

## 현행 KBO ID 구간 신원 백필 (2026-12-22)

- **대상 판정 (읽기 전용)**: 신원 없는 4,240행의 `player_basic_id` 구간 분포는 레거시 `<10,000` **1,712**, 현행 `10,000~899,999` **1,886**, 슈도 `>=900,000` **641**입니다. 현행 구간은 `players.player_basic_id` 공유 0건, 동일 이름+생년 중복 2건, 생년 NULL 23건이라 실질적으로 서로 다른 선수입니다.
- **적용**: `player_basic_id BETWEEN 10000 AND 899999` 로 제한해 **1,886행**을 `player_identities`에 추가했습니다(`notes='backfill_modern_kbo_20261222'`, `is_primary=TRUE`). `WHERE NOT EXISTS` 가드로 재실행은 0행입니다. 백업: `data/repair_backups/identity_backfill_modern_20261222.json`. 롤백: `DELETE FROM player_identities WHERE notes = 'backfill_modern_kbo_20261222';`.
- **결과**: 신원 없는 선수가 4,239 → **2,353**(ACTIVE 951 · RETIRED 1,402)으로 줄었고 현행 구간 누락은 0입니다.
- **주의 — 동명이인 지표는 개선되지 않았습니다**: 부분 커버리지를 세는 "혼재 그룹"은 1,240 → 1,645개 이름, "정확히 한 명만 식별되는 그룹"은 1,097 → 1,360으로 **오히려 늘었습니다**. 아무도 식별되지 않던 그룹에 한 명이 생겼기 때문이며, 이 지표는 위험도가 아니라 부분 커버리지를 잽니다. 이름 기반 단일 매칭 위험은 남은 레거시·슈도 행을 정리해야 줄어듭니다.
- **레거시 쌍 triage (읽기 전용, 1,706쌍)**: 전부 `Track_C_has_rag_active`입니다(도메인 참조 4,344행, ACTIVE RAG 청크 3,944건, `player_identities` 참조 0). **참조가 0인 고아 스텁 쌍은 없으므로 일괄 삭제 대상은 0건**이고, 병합(값 충돌 시 `merge_player_identity`)과 RAG 폐기 절차가 필요합니다.

## 레거시 선수 병합 실행 (2026-12-22)

- **도구**: `scripts/maintenance/merge_duplicate_players`. 테이블 목록을 FK 카탈로그에서 유도하도록 확장했습니다(`58fa6a72`) — 하드코딩 목록에 없던 `player_season_baserunning` 1행이 전체 적용을 롤백시킨 것이 계기입니다. 충돌 키는 각 테이블의 PK·유니크 제약에서 유도합니다.
- **적용**: 스모크 10쌍(16:02 KST) 후 전체 1,299쌍(17:42 KST). `players` **1,308행**과 `player_basic` **1,308행**을 삭제하고, 도메인 참조 **1,456행**을 재배치했습니다(`game_play_by_play` 962 · `player_movements` 459 · `external_season_stats` 35). 유니크 키 충돌 1쌍은 도구가 통째로 건너뛰었습니다.
- **결과**: `players` 7,717 → **6,409**, `player_basic` 8,063 → **6,755**. 삭제된 `player_basic` 을 가리키는 고아 참조 0건(PostgreSQL FK 강제 + 사후 확인).
- **롤백 매니페스트**: `data/audit/player_merge_backup_20261222T084254Z_{basics.csv,players.json,repoints.csv}` (스모크분은 `...T070234Z_*`). `test_merge_backup_supports_rollback` 이 매니페스트만으로 복원됨을 고정합니다.
- **남은 1쌍(보류)**: 전용주 `2662 → 69047`. `player_season_fielding` 2026 KT/P 유니크 키가 충돌합니다 — 레거시 `111086`(`FALLBACK_BACKFILL`, 1경기, 대부분 NULL) vs 정본 `111555`(`CRAWLER`, 63경기, 전체 값). 레거시 행은 정본에 완전히 포함되므로 삭제가 합리적이지만, 도구 계약 밖의 쓰기라 별도 승인 대상입니다.

## 슈도 선수 정리 (2026-12-22~23)

- **감사 도구**: `scripts/maintenance/audit_pseudo_players.py`(읽기 전용). 이름이 아니라 **경기 증거**로 판정하고, 참조 프로필은 FK 카탈로그 + `rag_chunks`(텍스트 player_id, FK 없음)를 모두 센다. 회귀 7건.
- **처리 결과 (640행 기준)**: 실선수로 병합 **92**(`merge_player_identity --apply`, 쌍별 백업 매니페스트) · RAG-only 자리표시자 삭제 **429**(고아 청크 415 lifecycle 폐기 후) · 미참조 삭제 **21** · **남음 98**.
  - 백업: `data/repair_backups/pseudo_unreferenced_20261222.json`, `pseudo_rag_only_20261222.json`, `pseudo_rag_restore_20261222.json`, `player_merge_backup_*`.
  - 최종 `players` **5,866**, `player_basic` **6,212**. 최종 감사: `pseudo_players_audit_final.json`.
- **수정 기록**: 처음 tombstone 대상을 "RAG 참조가 있는 행"으로 골랐으나 그중 62행은 RAG 외 도메인 참조도 가졌다. 40개 청크를 백업 후 `ACTIVE`로 복원했다(`pseudo_rag_restore_20261222.json`). lifecycle상 수동 예외이며, 이후 대상은 `refs == {rag_chunks}` 로 한정했다.
- **남은 98행은 자동 규칙으로 결정할 수 없다**:
  - `no_counterpart` 58: 동명 실선수가 없음. 다수는 그 사람의 유일한 등록 행(예: 이승화 2,322행, 윤상균 479행)이라 삭제가 아니라 **실 id 부여/재키**가 필요하고, `필(1회)`~`필(9회)` 9행은 파서 산출물로 보이는 이름(`(N회)`)이다.
  - `no_game_overlap` 28: 동명 후보는 있으나 해당 경기에 등장하지 않음. 슈도 행이 그 선수의 경기 행을 전부 들고 있어 양의 증거가 없는 경우가 포함된다.
  - `no_game_refs` 9: 시즌/매치업 행만 있음(경기 없음).
  - `ambiguous` 2 · `partial` 1: 후보 복수 또는 일부만 설명(예: 김태훈 900736 → 62360 9경기 vs 79847 1경기).
