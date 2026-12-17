# Golden Label Proposal — Player Identity (2026-12-07)

> **현황 (2026-12-18 갱신)**: `prod_pitch_007`(박세웅)은 **적용 완료** —
> `player_season_pitching:1784_2026_LT_REGULAR` → `player_season_pitching:64021_2026_LT_REGULAR`.
> 분리 평가(단일 케이스, 최신 인덱스): BM25 Recall@5/MRR/hit `0.0/0.0/0.0` → `1.0/1.0/1.0`,
> ANN(vector) `0.0/0.0/0.0` → `1.0/1.0/1.0`. 원본 라벨은 1784 청크가 lifecycle 폐기되어
> 더 이상 검색 가능하지 않다.
> `prod_pitch_006`(양현종)과 `prod_profile_030`도 **적용 완료** — `3632`↔`77637` 병합 후
> `player_season_pitching:77637_2026_KIA_REGULAR`, `player_basic:77637`로 교체했다.
> 분리 평가(2케이스, 최신 인덱스): 원본 라벨 BM25·ANN 모두 Recall@5/MRR/hit `0.0`(커버리지 결손 2)
> → 정정 라벨 BM25 `1.0/0.6667/1.0`, ANN `1.0/1.0/1.0`(커버리지 결손 0). 상세는
> `PLAYER_IDENTITY_MERGE_YANG_HYEONJONG_20261218.md`.

상태: **제안만 문서화**. 골든셋 원본 파일은 수정하지 않았습니다. 적용은 Tier 1 페어 판정(§`PLAYER_REGISTRY_INTEGRITY_AUDIT_20261207.md` §9) 확정 후 별도 변경으로 수행합니다.

근거 데이터: `data/repair_backups/player_tier1_collision_comparison_20261207.csv` (분할 클러스터 277개 이름의 충돌 키별 값 비교).

## 1. 검색 골든 (`rag_golden_queries.json`, 30건)

| 케이스 | 현재 라벨 | 제안 | 근거 |
|---|---|---|---|
| `prod_pitch_006` 양현종 | `player_season_pitching:3632_2026_KIA_REGULAR` | **3632 유지가 아님** — Tier 1 병합 판정 시 `77637_2026_KIA_REGULAR`로 교체. 병합 보류 시 이 케이스는 평가에서 제외 표기 | 3632에 2026 원본 행 없음(실측). 77637 REGULAR 2026: 26GS 12승 124.2IP 실재 + 해당 RAG 청크 존재 확인. 단 77637의 과거 겹침 행 17쌍은 누적값 패턴이라 병합 시 legacy 값 보존이 전제 |
| `prod_pitch_007` 박세웅 | `player_season_pitching:1784_2026_LT_REGULAR` | **1784 → 64021 교체 제안** (Tier 1 확정 시) | 1784에 2026 행 없음. 64021 2026 REGULAR: 27GS 147.1IP 타당한 단일 시즌 값 + 청크 존재. 겹침 11쌍은 현대 행이 누적/오염값이라 병합 시 legacy 값 보존 필요 |
| 나머지 선수 케이스 16건 | 유지 | 변경 없음 | 2026 REGULAR 원본 행 존재 재확인 완료 |

## 2. 라우팅 골든 (`rag_routing_golden_queries.json`, 선수 케이스 49건)

| 케이스 | 현재 판정(본 감사) | 제안 |
|---|---|---|
| `stat_pitch_028` 류현진 2023 한화 방어율 | SOURCE_DATA_ERROR | **expectedRoute STRUCTURED → DOCUMENT로 교체 제안**, 또는 케이스 제거. 근거: 류현진은 2023년 KBO에 없었음(MLB) — 양 후보 모두 2023 시즌 행 부재. 없는 원본 행을 기대하는 라벨은 유지 불가 |
| `entity_052` 류현진 프로필 2023 | VALID로 정정 | 변경 없음. 프로필 질의는 시즌 행이 필요 없고 기본 행이 존재함. 이전 분류의 SOURCE_DATA_ERROR는 시즌 행 기준이라 과잉이었음 |
| `stat_bat_005` 양의지 (DB, 2022) | AMBIGUOUS | 변경 없음. 시즌 행 팀코드가 NC로 기록돼 라벨 팀(DB)과 어긋남 — 데이터 쪽 표기 문제로 별도 확인 필요 |
| AMBIGUOUS 6건 (양현종·김광현·켈리·박세웅 프로필/통계) | 유지 | 변경 없음. Tier 1 병합 확정 후 재분류 |

## 3. 적용 조건

1. Tier 1 페어(양현종 3632↔77637, 박세웅 LT 1784↔64021)의 정본 ID가 현대 ID로 확정될 때만 §1의 교체를 적용합니다.
2. 적용 시 평가 결과는 원본 라벨 기준과 정정 라벨 기준을 분리 보고합니다(검색기 개선과 라벨 정정의 효과를 섞지 않음).
3. Holdout 동결본은 본 제안의 영향을 받지 않습니다(별도 초안 유지).
