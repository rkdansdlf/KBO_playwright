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

## 결정

- **쓰기 없음.** 계획 문서 §5의 apply 차단 조건(샘플 감사·교차 저장소 검증)이 유지됩니다.
- 다음 승인이 있다면: ① `team_events` 1건 재키, ② 3개 동일 복사본 중 1개 유지·2개 lifecycle 폐기, ③ 재센서스로 collision 0 확인.
