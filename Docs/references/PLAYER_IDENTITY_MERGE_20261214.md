# 박세웅 LT 신원 병합 실행 기록 (1784 → 64021) — 2026-12-14

> **현황 (2026-12-18 갱신)**
> - 남은 것 1(RAG 청크): **완료**. 1784의 ACTIVE 13건(`player_season_pitching` 12 + `player_basic` 1)을 `ACTIVE → DELETE_PENDING → DELETED`로 전이했다(milestone 1건은 기존 DELETED 유지). 실측: 1784 ACTIVE/INDEXED 0, DELETED 14. 64021 정본은 12개 시즌 전부 ACTIVE·임베딩 보유로 대체 커버를 확인했다.
> - 남은 것 6(골든 라벨): **완료**. `rag_golden_queries.json`의 `prod_pitch_007`을 `player_season_pitching:64021_2026_LT_REGULAR`로 교체하고 BM25/ANN을 분리 평가했다(단일 케이스 Recall@5/MRR/hit: 원본 0.0/0.0/0.0 → 정정 1.0/1.0/1.0, 두 검색기 모두).
> - 남은 것 2(`player_identities` 제외)는 코드에 반영됐고, 3~5(provenance·부분 프로필·2015/2016 값)는 재산출 후속 비교 대상으로 남아 있다(이번 제외 범위).
> - 백업: `data/repair_backups/player_1784_rag_cleanup_20261217T164514Z.{json,csv}` (29행, 임베딩 제외).

## 결론

`player_basic` 1784(LT·투수, legacy)를 64021(LT, modern 정본)로 병합했고
64021의 포지션을 `포수` → `투수`로 정정했습니다. 도메인 테이블에서 1784를
참조하는 행은 0건이며, 64021의 경기·시즌 행 수는 병합 전과 같습니다.

## 근거

- `PLAYER_REGISTRY_INTEGRITY_AUDIT_20261207.md` §15: 1784의 14경기가 64021의
  경기와 전부 겹치고 스탯도 동일 → 동일 인물 이중 등록 확정, 64021 정본.
- 64021은 투구 경기 327행(`game_pitching_stats`)을 보유 → 기본 행 포지션
  `포수`는 메타데이터 오기재.
- 1784↔64021 시즌 11쌍은 unique key가 겹쳐 `merge_duplicate_players.py`가
  페어 전체를 건너뜁니다(도구의 의도된 안전 계약). 이번에는 검토된 페어이므로
  `merge_player_identity.py`로 값 보존 병합을 수행했습니다.

## 병합 정책 (충돌 행)

`scripts/maintenance/merge_player_identity.py`가 컬럼 단위로 판정합니다.

1. modern이 NULL이고 legacy에 값이 있으면 legacy를 채택.
2. 결정 컬럼(wins/losses/saves/holds)이 0이고 legacy가 0이 아니면 legacy.
3. `player_season_pitching` 카운팅 컬럼은 경기 단위 합계와 일치하는 쪽을
   우선하고, legacy가 부분 스냅샷이면(`innings_outs` < modern의 80%) modern
   유지, 그 외에는 legacy(공식 프로필) 보존.

적용 결과 47개 컬럼 값이 보존됐습니다(경기 decision 11, 시즌 36).
경기 행은 이닝아웃·피안타·자책·탈삼진·승패·세이브가 이미 동일하고 modern에
없던 `decision`만 채워졌습니다.

## 실행

```
KBO_ALLOW_PLAYER_MERGE=1 python3 -m scripts.maintenance.merge_player_identity \
    --legacy-id 1784 --modern-id 64021 --apply --set-position 투수
```

`--apply`는 `KBO_ALLOW_PLAYER_MERGE=1` 없이는 exit 3으로 거부됩니다.
백업은 커밋 전에 같은 트랜잭션에서 기록됩니다.

## 백업 / 롤백 근거

- 병합 전 전 테이블 원본:
  `data/repair_backups/player_identity_backup_20261213T182846Z/`
  (19개 테이블 2,181행 + `player_basic` 2행, `manifest.json` 포함)
- 병합 트랜잭션 매니페스트:
  `data/repair_backups/player_identity_merge_20261213T233855Z_{basics,legacy_rows,modern_updates}.csv`
  (삭제 행 원본 33행, modern 변경 전/후 47행, 기본 행 2행)

## 검증 (병합 후 실측, bega_prod)

| 항목 | 값 |
|---|---|
| `player_basic` 1784 | 0행 (64021만 1행, `position=투수`) |
| `game_pitching_stats` / `player_game_pitching` | 327 / 266 (변화 없음) |
| `player_season_pitching` | 15 (변화 없음, 행 수 보존) |
| `matchup_pitcher_team_split` | 59 (변화 없음) |
| `players` 레지스트리 | 1784 행 삭제, 64021 행 유지 |
| 매니페스트 대조 | 47/47 값이 DB와 일치 |

## 남은 것 / 발견

1. **RAG 청크 14건은 아직 `player_id='1784'`입니다.** 계약
   (`PLAYER_IDENTITY_CONTRACT.md` §6)에 따라 시즌 행에서 재생성하고 기존
   청크는 lifecycle 전이(`ACTIVE → DELETE_PENDING → DELETED`)로 정리해야
   합니다. 이번 작업 범위가 아니며 write guard가 필요한 별도 절차입니다.
   구성: `player_season_pitching` 12 ACTIVE + `player_basic` 1 ACTIVE +
   `milestone` 1 DELETED.
2. **`player_identities`의 1784는 이 선수의 참조가 아닙니다.**
   `player_identities.player_id`는 `players.id` FK이고 `players.id=1784`는
   `player_basic` 64017(박주환)입니다. 따라서 해당 행은 건드리지 않았습니다.
   `merge_duplicate_players.py`의 TABLES에 이 테이블이 들어 있던 것은 잠재
   결함이라 제거하고 회귀 테스트를 추가했습니다.
3. **혼합 provenance**: 시즌 행의 `source`가 `MANUAL_RECALC`/`AGGREGATED`인
   채 legacy 프로필 값이 섞였습니다. 값 출처를 구분할 라벨이 없어 그대로
   두었습니다.
4. **2025 승/패는 부분 프로필 값(3/8)을 채택**했습니다(modern 0/0보다는
   낫다는 판단). 전체 시즌 재산출 시 다시 비교해야 합니다.
5. **2015·2016 등은 modern의 0 아닌 승패(1/10 등)를 유지**했습니다. 공식
   프로필(2/11 등)과 다르므로 재산출 후속 비교 대상입니다.
6. 골든 라벨 `player_season_pitching:1784_2026_LT_REGULAR`은 이제 존재하지
   않는 행을 가리킵니다. `PLAYER_GOLDEN_LABEL_PROPOSAL_20261207.md`의
   64021 교체안을 적용할 시점입니다.
