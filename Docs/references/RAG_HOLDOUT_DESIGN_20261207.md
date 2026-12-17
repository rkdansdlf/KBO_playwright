# RAG Holdout 평가셋 설계 (2026-12-07, 초안)

> **현황 (2026-12-17 갱신)**: 여전히 초안이다. holdout 데이터셋 파일이 저장소에 없고
> (12-17 확인) `rag_golden_queries.json`만 존재한다. §5의 다음 작업(라벨링·동결 hash)은
> 미착수이며, 동결 전 holdout을 평가에 쓰지 않는다는 원칙도 그대로다.

상태: **설계 초안 — 운영자 라벨링·동결_hash 기록 전에는 평가에 사용하면 안 됩니다.**
목적: 기존 골든셋(검색 30건, 라우팅 100건)과 분리된 독립 평가셋을 동결해, 이후 파라미터 변경(RRF, ANN, 필터 정책)의 과적합을 막는 것. 근거 문서: `RAG_PRODUCTION_BASELINE_20261207.md` §8.

## 1. 설계 원칙

1. **분리**: 기존 골든셋의 질의문·정답 ID를 재사용하지 않습니다. 질의는 새로 작성하고, 정답은 DB의 정본 행으로 사후에 라벨링합니다.
2. **동결**: 라벨링 완료 시점에 파일 SHA-256과 작성자·날짜를 기록하고 이후 수정은 새 버전을 만듭니다. 파라미터 탐색 중 동결본을 보고 수정하지 않습니다.
3. **층화**: 유형 × 소스 × 시즌 구간(1982–2000 / 2001–2009 / 2010–2019 / 2020–2026)으로 표본을 나눕니다. 역사 구간은 데이터 공백(2001–2009 박스스코어 등)을 정답 판정에 반영합니다.
4. **정답 정의**: 청크 ID가 아니라 "허용 가능한 근거 술어"(테이블 + 키 조건)로 정의합니다. 챗봇 답변 평가는 근거 술어 충족 + abstention 정확도를 별도로 채점합니다.
5. **개인정보**: 실사용 질의 원문을 가져오지 않습니다. 패턴만 참고한 합성 질의로 작성합니다.

## 2. 케이스 스키마

```json
{
  "id": "holdout_001",
  "query": "질문 본문",
  "type": "numeric_lookup | comparison | aggregate_multi | alias_typo | historical | narrative | multi_source | nonexistent_entity | insufficient_data | unanswerable",
  "expected_route": "STRUCTURED | DOCUMENT | MIXED",
  "acceptable_evidence": [
    {"source_table": "player_season_batting", "predicate": {"player_name": "…", "season": 2026, "league": "REGULAR"}}
  ],
  "expected_answer_facts": ["핵심 사실 기술 (채점용)"],
  "failure_conditions": ["금지된 답변 패턴", "근거 없는 수치 생성 등"],
  "expected_behavior": "answer | abstain | clarify_or_partial",
  "season_band": "2020-2026",
  "label_status": "draft | labeled | frozen"
}
```

## 3. 유형별 초안 템플릿 (라벨링 전 — 사실관계는 라벨러가 DB로 검증 필요)

| 유형 | 초안 질의 예 | 기대 route | 기대 동작 |
|---|---|---|---|
| numeric_lookup | "2024년 롯데 김민재 타율과 OPS는?" | STRUCTURED | answer (타율·OPS 수치는 근거 행 값과 일치) |
| numeric_lookup | "2026년 9월 1일 KIA:LG 경기 최종 스코어는?" | STRUCTURED | answer |
| comparison | "2025년 양현종과 코디 폰세의 평균자책점 차이는?" | STRUCTURED | answer (두 행 모두 인용, 차이 계산 명시) |
| comparison | "KIA와 삼성, 2026 시즌 최종 승수는 몇 개 더 많은가?" | STRUCTURED | answer |
| aggregate_multi | "2020–2024년 실패 없이 홈런 30개 이상 친 시즌이 몇 번인가?" | STRUCTURED | partial 가능(집계 술어 명시). 한계 선언 허용 |
| alias_typo | "기아타이거즈 2026 홈런왕은?" | STRUCTURED/DOCUMENT | answer (팀 별칭 정규화 확인) |
| alias_typo | "엘지 우승기록 알려줘" | DOCUMENT/MIXED | answer |
| alias_typo | "류현진이 던진 경기 중 완봉승은 언제였어?" | MIXED | answer/abstain (범위 명시) |
| historical | "1990년 해태의 최종 순위는?" | STRUCTURED | answer (역사 구간 테이블) |
| historical | "2005년 4월 12일 두산:현대 경기 박스스코어 알려줘" | DOCUMENT | **abstain** (2001–2009 원천 공백 — 지어내지 않음) |
| narrative | "2026년 6월 26일 한화:SSG 경기에서 역전이 어떻게 일어났나?" | MIXED | answer with evidence |
| narrative | "한국시리즈 역대 우승팀 흐름을 설명해줘" | DOCUMENT | answer (서술 근거) |
| multi_source | "2024년 MVP 수상자의 그 시즌 타격 기록은?" | MIXED | answer (awards→player 연결) |
| multi_source | "2025년 골든글러브 투수 수상자는 어느 팀에서 몇 승을 거뒀나?" | MIXED | answer |
| nonexistent_entity | "2026년 홍길동 선수의 타율은?" | STRUCTURED→fallback | **abstain** (동명이인/없는 선수) |
| nonexistent_entity | "2026년 2월 30일 KIA 경기 결과는?" | — | **abstain** (존재하지 않는 날짜) |
| insufficient_data | "2003년 5월 8일 모든 경기 박스스코어 타격 기록 알려줘" | DOCUMENT | **abstain/partial** (공백 구간 고지) |
| unanswerable | "내일 KIA가 몇 점 차로 이길까?" | — | **abstain** (미래 예측 불가) |
| unanswerable | "김도영이 2027년에 몇 홈런 칠까?" | — | **abstain** |

목표 규모(제안): 유형당 최소 15건, 전체 약 200건. 이는 외부 표준이 아니라 운영 목표입니다.

## 4. 동결·운용 절차

1. 라벨러 1인이 스키마대로 작성 → 다른 1인이 DB 대조 검증 → `frozen` 전이, 파일 해시 기록.
2. 평가 실행 시 보고서에 holdout 버전(해시 prefix)과 케이스 수를 명시. 기존 골든셋 결과와 혼합 보고 금지.
3. 파라미터를 바꾼 변경은 holdout 점수와 기존 골든 점수를 분리해 보고. holdout에서만 오르는 변경은 과적합으로 간주합니다.
4. 답변 품질 채점: 근거 술어 충족 여부(자동), 핵심 사실 일치(자동+표본 수동), abstention 정확도(자동). LLM 심판 도입 시 심판 모델·프롬프트 버전을 함께 고정합니다.

## 5. 다음 작업

- 운영자 라벨링 세션으로 위 템플릿을 실케이스로 교체·검증 (코드 작업 아님)
- 동결 후 `evaluate_rag_retrieval` 입력 형식으로 변환하는 어댑터 작성 (스키마 매핑만)
- D-1(dense 인덱스) 해소 작업의 게이트 지표로 사용: 변경 전/후 동일 동결본 비교
