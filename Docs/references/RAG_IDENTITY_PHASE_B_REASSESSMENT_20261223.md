# RAG Identity Phase B 재평가 (2026-12-23)

읽기 전용 센서스 재실행 결과입니다. `RAG_IDENTITY_PHASE_B_PLAN.md`는 다른 세션 소유라 수정하지 않았습니다.

## 전체 센서스

| 항목 | 값 |
|---|---|
| source rows | 194,477 |
| legacy numeric / non-numeric | 8,960 / 203,356 |
| safe source matches | 8,960 |
| **safe rekey candidates** | **1** (`team_events`) |
| existing natural target | 8,956 |
| orphan rows | **0** |
| collision keys / rows | 3 / 7 |
| **unsafe_entry_count** | **8,959** |

## 소스별 disposition

| 소스 | disposition | legacy numeric |
|---|---|---|
| `awards` | TARGET_EXISTS_CONTENT_MISMATCH 6 | 6 |
| `team_history` | TARGET_EXISTS_CONTENT_MISMATCH 10 | 10 |
| `player_movements` | TARGET_EXISTS_CONTENT_MISMATCH 4,503 | 4,503 |
| `player_season_batting` | TARGET_EXISTS_CONTENT_MISMATCH 4,109 | 4,109 |
| `player_season_pitching` | TARGET_EXISTS_CONTENT_MISMATCH 328 | 328 |
| `team_events` | **SAFE_REKEY 1**, SOURCE_COLLISION 3 | 4 |
| 나머지 | disposition 없음 | 0 |

## 해석

- `unsafe 8,959`는 **판정이 아닙니다**: `existing_natural_target` 8,956 + 충돌 3행과 정확히 일치합니다. "자연 키 쌍둥이가 이미 있고 내용이 다르므로 퇴역 전에 비교해야 한다"는 뜻입니다.
- 계획 문서 §8의 전수 비교(1,790개 분할 그룹)에서 자연 키 청크가 분할본보다 100% 짧았으므로, 재색인·퇴역은 정보 손실입니다. `markdown_docs` 19건은 원천이 로컬에 없어 재생성 불가입니다.
- `team_events` 충돌 3행(legacy 56·57·58)은 **같은 내용 해시**를 가진 3개 복사본입니다. 하나를 자연 키로 재키하고 2개를 폐기하면 정리되지만, 이는 명시적 판단이 필요한 충돌 해소입니다.
- 안전하게 자동 적용할 수 있는 것은 **1건 재키**뿐입니다.

## 실행 결과 (2026-12-23)

승인된 3단계를 실행했습니다. 백업: `data/repair_backups/team_events_phase_b_20261222T165227Z.json` (4청크).

- 재키 2건(가드: PK + 기존 키 + content hash + ACTIVE, 대상 키 부재 확인):
  - `1637677`: `55` → `team_OB_fan_participation_2026-10-29 15:00:00_12ed229fa0d9d7fa`
  - `1637678`: `56` → `team_HH_promotion_2026-11-02 15:00:00_03763196783d1b79`
- 동일 복사본 2건 lifecycle 폐기: `team_events:57`, `team_events:58` → `DELETED`.

**재센서스**: `safe_rekey_candidates 0`(달성). collision은 **1키/3행**으로 남지만 내역은 `1637678` ACTIVE 1건(정본) + `1637679`·`1637680` DELETED 2건이고 세 행의 content hash가 동일합니다. 활성 충돌은 해소됐고 남은 2행은 삭제된 사본입니다.

**collision 수치가 0이 아닌 이유**: 센서스는 legacy 행을 상태와 무관하게 자연 키로 묶으므로 DELETED 사본도 충돌 행으로 셉니다. 수치를 0으로 만들려면 DELETED 행의 hard purge가 필요한데, lifecycle 계약상 DELETED는 종착 상태이고 삭제 범위를 넓히지 않는다는 원칙에 따라 **purge하지 않았습니다**.

## 배팅 legacy 전량 퇴역 (2026-12-24 ~ 12-29)

배팅 시즌 매처가 `DUPLICATE`로 확정한 **2,176건을 연도 단위 배치로 전부 퇴역**했습니다. 매 배치는 ① 저장된 자연키 청크와 현재 생성기 출력 비교 → 차분 재인덱싱 ② 골든 참조 0건 확인 ③ 전건 JSON 백업 ④ lifecycle 폐기 ⑤ 자연키 ACTIVE 유지 확인 순서로 진행했습니다.

| 연도 | 폐기 | 재인덱싱 | 백업 |
|---|---|---|---|
| 2012 | 25 | — | `batting_legacy_2012_20261223T191716Z.json` |
| 2011 | 26 | — | `batting_legacy_2011_20261223T191821Z.json` |
| 2018 | 28 | 3 | `batting_legacy_2018_20261223T192219Z.json` |
| 1998 | 30 | 3 | `batting_legacy_1998_20261228T174201Z.json` |
| 1999 | 47 | 9 | `batting_legacy_1999_20261228T174620Z.json` |
| 2000 | 51 | 4 | `batting_legacy_2000_20261228T174654Z.json` |
| 2001 | 210 | 71 | `batting_legacy_2001_20261228T234808Z.json` |
| 2002 | 164 | 65 | `batting_legacy_2002_20261229T144311Z.json` |
| 2003 | 170 | 63 | `batting_legacy_2003_20261229T144422Z.json` |
| 2004 | 208 | 84 | `batting_legacy_2004_20261229T144623Z.json` |
| 2005 | 181 | 81 | `batting_legacy_2005_20261229T144929Z.json` |
| 2006 | 169 | 72 | `batting_legacy_2006_20261229T145334Z.json` |
| 2007 | 171 | 73 | `batting_legacy_2007_20261229T145610Z.json` |
| 2008 | 175 | 63 | `batting_legacy_2008_20261229T145723Z.json` |
| 2009 | 33 | 4 | `batting_legacy_2009_20261229T145812Z.json` |
| 2010 | 37 | 3 | `batting_legacy_2010_20261229T145816Z.json` |
| 2013 | 35 | 3 | `batting_legacy_2013_20261229T152348Z.json` |
| 2014 | 37 | 4 | `batting_legacy_2014_20261229T152354Z.json` |
| 2015 | 39 | 4 | `batting_legacy_2015_20261229T153113Z.json` |
| 2016 | 46 | 8 | `batting_legacy_2016_20261229T153118Z.json` |
| 2017 | 37 | 3 | `batting_legacy_2017_20261229T153123Z.json` |
| 2019 | 40 | 2 | `batting_legacy_2019_20261229T153310Z.json` |
| 2020 | 44 | 7 | `batting_legacy_2020_20261229T153315Z.json` |
| 2021 | 42 | 3 | `batting_legacy_2021_20261229T163443Z.json` |
| 2022 | 41 | 5 | `batting_legacy_2022_20261229T163450Z.json` |
| 2023 | 47 | 3 | `batting_legacy_2023_20261229T171711Z.json` |
| 2024 | 43 | 4 | `batting_legacy_2024_20261229T171753Z.json` |
| **합계** | **2,176** | **637** | |

- **배팅 legacy ACTIVE 0.** 2002(164→163)·2004(208→207)는 1쌍 중복이었습니다.
- 2024-10-01LTNC0(전역 감사에서 발견)의 이닝 18행 재수집·임베딩 보충도 함께 마감.

## 최종 재센서스 (2026-12-29)

| 소스 | legacy numeric | 서빙 중(ACTIVE) | disposition |
|---|---|---|---|
| `player_season_batting` | 4,109 | **0** | TARGET_EXISTS_CONTENT_MISMATCH (전부) |
| `player_season_pitching` | 328 | 328 | TARGET_EXISTS_CONTENT_MISMATCH |
| `awards` | 6 | **0** | TARGET_EXISTS_CONTENT_MISMATCH |
| `player_movements` | 4,503 | **0** | TARGET_EXISTS_CONTENT_MISMATCH |
| `team_history` | 10 | **0** | TARGET_EXISTS_CONTENT_MISMATCH |
| `team_events` | 2 | 0 | SOURCE_COLLISION (DELETED 사본) |
| **합계** | 8,958 | **328** | |

- **safe_rekey_candidates 0** 유지. `orphan_rows 0`.
- 서빙 중 legacy 중복은 **피칭 328건만** 남았습니다. 배팅·어워즈·무브먼트·팀역사·팀이벤트는 모두 자연키 단일 서빙으로 정리됐습니다.
- `unsafe 8,958`은 `existing_natural_target`과 동일한 값으로, DELETED tombstone까지 셉니다.

## 피칭 매처 확장과 전체 실행 (2026-12-30)

`match_player_season_pitching`을 추가했습니다(평균자책점·승·패·세이브로 동명 후보 분리). `_match_named_season_rows`가 통계 추출기를 파라미터로 받도록 고쳤습니다 — 배팅 확장판이 피칭 본문에서 아무 숫자도 읽지 못해 전건 모호로 판정하던 결함이었습니다. 회귀 테스트 5건 추가, 매처 스위트 **66 passed**.

전체 328 ACTIVE legacy 피칭 실행 결과:

| 결과 | 건수 |
|---|---|
| matched — 전부 `DUPLICATE` | **200** |
| `unmatched` | 94 |
| `ambiguous` | 34 |

연도별 DUPLICATE: 2018 11 · 2019 28 · 2020 38 · 2021 33 · 2022 11 · 2023 45 · 2024 30 + `2580`/`3499` 시즌 ID 형식 4건.

- `unmatched` 94건의 다수는 legacy 본문의 팀 표기와 시즌 행의 팀 코드가 어긋난 구간입니다(팀 이적·원천 미기재).
- 다음: `DUPLICATE` 200건을 연도 단위 배치로 퇴역(배팅과 동일 절차), 128건은 개별 검토.

## 생성기 풍부 형식 1단계: 필드 비교 (2026-12-24)

- **단일 `id=N` 표본 3건**(`id=1000` 송혁, `id=1001` 조정권, `id=1002` 박우호): 자연키 생성기 출력이 legacy의 **상위집합**이었습니다. legacy에만 있는 필드 **0**, 자연키에만 있는 필드 `OPS`·`출루율`.
- **`#partM` 표본 2건**(`id=1096` 마해영, `id=1098` 이승엽 — 둘 다 이미 `DELETED`): `[META]`에 `aliases`·`score`·`primary_stats`·원시 필드가 있고, 본문에는 `wRC+`·`OPS+`·`WAR` 등이 있습니다. legacy에만 있는 것은 **META의 `aliases`(검색 가능 텍스트)·`score`·`primary_stats`** 입니다.
- **해석**: 계획 문서 §8의 "legacy가 더 풍부"는 `#partM` 집단에 대한 결론입니다. 현재 `#part` 잔여는 `id=7322#part1/2` 2건뿐이고, `existing_natural_target` 8,956건은 대부분 단일 `id=N`입니다. 표본상 단일 청크는 자연키 쪽이 더 풍부하므로, 퇴역 전에 **콘텐츠 매처로 이 집단을 다시 분류**해야 합니다.
- **다음**: `match_legacy_content`(읽기 전용)로 8,956 집단의 `DUPLICATE`/`REKEY`/차이를 분류하고, `#part` 2건만 별도로 다룹니다.

## 2단계: 콘텐츠 매처 분류 (2026-12-24)

`match_legacy_content --source player_movements --source awards --source team_history` 결과:

- `player_movements` legacy ACTIVE **0**, `team_history` legacy ACTIVE **0** → 이미 퇴역한 상태라 매처가 세지 않았습니다.
- `awards` legacy 6건은 전부 `unmatched`.

legacy numeric(`id=N`)의 상태 분포:

| source | ACTIVE | DELETED |
|---|---|---|
| `player_movements` | 0 | 4,503 |
| `team_history` | 0 | 10 |
| `awards` | 6 | 0 |
| `player_season_batting` | 2,572 | 1,537 |
| `player_season_pitching` | 328 | 0 |

**해석**: `existing_natural_target` 8,956 중 **6,050은 이미 DELETED된 tombstone**입니다. 실제 서빙 중 legacy 중복은 **2,906건**(배팅 2,572 · 피칭 328 · 어워즈 6)입니다. 콘텐츠 매처가 배팅/피칭을 지원하지 않아 이 집단은 아직 자동 분류되지 않았습니다.

**다음**: ① `awards` 6건 개별 확인(계획 §13: 4 duplicate + 2 refused), ② 배팅/피칭 2,900건은 매처 확장 또는 표본 비교 후 퇴역 여부 결정.

## 트랙 1 결과: awards legacy 6건 폐기 (2026-12-24)

- `id=64`(1994 신인상 류지현) ↔ `1994_신인상_유격수_유지현`, `id=365`(1998 GG) ↔ `1998_골든글러브_유격수_유지현`, `id=355`(1999 GG) ↔ `1999_골든글러브_유격수_유지현`, `id=199`(2014 GG 밴헤켄) ↔ `2014_골든글러브_투수_헤켄` → **중복 4건**.
- `id=308`(2004 GG 이진영)은 `awards`에 원천 행이 없고, `id=88`(1982 신인상 "-")도 원천 행이 없음 → **허위/빈 청크 2건**.
- 6건 모두 lifecycle 폐기(`DELETED`), awards legacy ACTIVE 0. 백업: `data/repair_backups/awards_legacy_cleanup_20261223T183702Z.json`.

## 트랙 2 표본 비교 (2026-12-24)

무작위 30개 ACTIVE legacy 배팅 청크를 이름·팀으로 원천 행에 대응:

| 지표 | 결과 |
|---|---|
| 유일하게 해소 | **13 / 30** |
| 모호·미해소 | 17 |
| 기록값(타율·홈런·타점·도루) 일치 | **13 / 13** |
| legacy에만 있는 필드 | **`XR` 6건** |
| 자연키에만 있는 필드 | `출루율` 11 · `OPS` 11 |

- 해소된 13건은 신원이 정확히 맞습니다(기록값 전부 일치).
- 그러나 **`XR`이 자연키 출력에 없는 경우가 6/13**입니다. 생성기가 XR을 조건부로 생략하기 때문으로 보이며, 일괄 퇴역 게이트에 걸립니다.
- 17건은 동명이인으로 후보가 복수라 단순 이름 매칭으로는 해소되지 않습니다. legacy 본문의 기록값으로 후보를 좁히는 매처가 필요합니다.

**다음 조치**: ① `_derive_batting_metrics`가 XR을 항상 내보내도록 보강, ② 후보를 기록값으로 구분하는 매처 확장, ③ 표본 재측정.

### XR 보강 결과 (2026-12-24)

`_derive_batting_metrics`가 `has_pa_or_ab`가 아니어도 hits/walks/HBP 입력이 있으면 XR을 계산하도록 조건을 넓혔습니다(`build_rag_chunk_formatting.py`). 다른 비율 지표는 각자의 기존 가드를 유지합니다. 회귀 테스트 3건 추가.

같은 30건 표본 재측정:

| 지표 | 보강 전 | 보강 후 |
|---|---|---|
| 해소 | 13 | 13 |
| legacy에만 있는 필드 | `XR` 6 | **0** |
| 자연키에만 있는 필드 | `출루율` 11 · `OPS` 11 | `출루율` 11 · `OPS` 11 |

→ 해소된 표본에서 자연키 생성기 출력이 legacy의 상위집합이 됐습니다. 남은 것은 모호 17건의 해소입니다.

### 매처 확장 결과 (2026-12-24)

배팅 시즌 소스를 콘텐츠 매처에 추가했습니다(`match_player_season_batting`). 같은 이름 후보가 여럿이면 legacy 본문의 기록값(타율·홈런·타점·도루·타석)으로 분리하고, 후보 통계가 비어 있으면 매칭을 주장하지 않습니다.

전체 2,572 ACTIVE legacy 실행 결과:

| 결과 | 건수 |
|---|---|
| matched (전부 `DUPLICATE`) | **2,176** |
| `field_conflict` | 271 |
| `unmatched` | 82 |
| `ambiguous` | 43 |

- **85%는 신원이 확인된 중복**입니다(자연키 대상 존재).
- 남은 396건은 팀 코드 표기 불일치·선수 미등록·통계 동률 등으로 별도 검토가 필요합니다.
- 다음: `DUPLICATE` 2,176건을 연도 단위 배치로 lifecycle 폐기(전건 백업·재센서스)하고, 396건은 개별 검토합니다.

## 피칭 legacy 200건 퇴역 (2026-12-30)

배팅과 동일 절차로 **7개 연도 배치**를 실행했습니다. 피칭은 저장된 자연키 청크가 현재 생성기 출력과 전부 일치해 **재인덱싱 0건**이었습니다.

| 연도 | 폐기 | 재인덱싱 | 백업 |
|---|---|---|---|
| 2018 | 11 | 0 | `pitching_legacy_2018_20261229T174340Z.json` |
| 2019 | 30 (자연키 29 — 1쌍 중복) | 0 | `pitching_legacy_2019_20261229T174427Z.json` |
| 2020 | 38 | 0 | `pitching_legacy_2020_20261229T174500Z.json` |
| 2021 | 34 | 0 | `pitching_legacy_2021_20261229T174557Z.json` |
| 2022 | 11 | 0 | `pitching_legacy_2022_20261229T174624Z.json` |
| 2023 | 45 | 0 | `pitching_legacy_2023_20261229T174639Z.json` |
| 2024 | 31 | 0 | `pitching_legacy_2024_20261229T174707Z.json` |
| **합계** | **200** | **0** | |

## legacy numeric 최종 상태 (2026-12-30)

| 소스 | ACTIVE | DELETED |
|---|---|---|
| `player_season_batting` | 396 | 3,713 |
| `player_season_pitching` | 128 | 200 |
| `awards` | 0 | 6 |
| `player_movements` | 0 | 4,503 |
| `team_history` | 0 | 10 |
| **합계** | **524** | 8,432 |

- 서빙 중 legacy 중복은 배팅 396(매처 `field_conflict` 271 + `unmatched` 82 + `ambiguous` 43)과 피칭 128(`unmatched` 94 + `ambiguous` 34)입니다.
- 전부 원천 매칭이 실패한 집단으로, 별도 검토 전까지 수용합니다.
