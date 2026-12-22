# KBO 경기 데이터 대안 원천 조사 (2026-12-22)

목적: Naver `api-gw` 차단과 KBO 공식 robots 차단 이후, **경기 단위 boxscore/PBP**
(특히 2024·2025 올스타 2경기와 `20260711WEEA0` 상세)를 확보할 수 있는 합법적 경로를 찾는다.

기존 문서와의 관계: `HISTORICAL_DATA_SOURCE_INQUIRY.md`(KBO 아카이브 문의 초안),
`blocked_sources.md`(차단 소스), `external_stats_sources.md`(FanGraphs/STATIZ 시즌 통계),
`CRAWLING_LIMITATIONS.md`를 대체하지 않고 **경기 단위 원천**만 추가 조사한다.

## 1. 접근 제약 (조사 시 확인)

| 원천 | robots/약관 | 실측 |
|---|---|---|
| KBO 공식 | robots 전면 차단(`Disallow: /`), 2026-09 약관 개정으로 자동 대량 수집 제한 | 수집하지 않음 |
| Naver `api-gw` | IP 단위 애플리케이션 차단(2026-12-14 확정) | 우회하지 않음 |
| STATIZ | robots `User-agent: * / Allow: /` (참조·검색 허용, AI 학습 불허) | 미인증 요청 **403** — 세션 필요 |
| Wayback Machine | 아카이브 이용 약관 | KBO 2024 올스타 기록 페이지 스냅샷 존재 확인 |
| NamuWiki | 위키 라이선스(CC BY-NC-SA), 저장소에 기존 어댑터 존재 | 파싱 가능성 있으나 값 검증 필요 |

## 2. 후보 매트릭스

| 후보 | 보유 데이터 | 올스타 boxscore 적합성 | 접근 | 판정 |
|---|---|---|---|---|
| **KBO 공식 API** (`GetBoxScoreScroll`/`GetScoreBoardScroll`) | 정본 boxscore·이닝 스코어 | 최상 | robots/약관 차단, 아카이브 구매 문의 경로만 | **보류** (공식 문의) |
| **STATIZ** (`boxscore.php`) | 경기 boxscore | 높음 (미검증) | 세션 필요, robots Allow | **1순위 기술 후보** |
| **Wayback Machine** | KBO History 페이지(라인스코어·승/세/패·MVP·관중) | 중간(요약만, boxscore 아님) | 공개 | **보조 검증용 (지금 가능)** |
| **NamuWiki** 올스타 페이지 | 타격/투구 표(일부) | 중간 | 위키, 파싱 필요 | 보조(교차검증) |
| **Wikipedia** 시즌 문서 | 올스타 요약 + 선발 타자 라인 일부 | 낮음 | 공개 | 보조 |
| **HuggingFace `slothman3878/kbo_playbyplay`** | 2023–2026 PBP | **없음** — 파이프라인이 all-star를 명시적으로 제외 | 공개 | **부적합** |
| **datapopcorn-assets** | KBO 스코어보드 기반 정규시즌 스냅샷 | 없음(올스타 근거 미확인) | 공개 | 부적합 가능성 높음 |
| **MyKBOStats API (parse.bot)** | 경기 상세 boxscore API | 높음 | 유료(credit) | 예산 승인 시 |
| **Sportradar / Data Sports Group** | KBO 경기·PBP API | 높음 | 유료 상용 | 예산 승인 시 |
| GitHub 스크레이퍼(`dialektike/KBO-league`, `kbo-data-portal/collector`) | 코드만(데이터 미공개 확인) | 간접 | KBO 공식에 의존 | 부적합(같은 차단) |
| **Kaggle KBO Player Stats** | 시즌 집계 | 없음 | 공개 | 부적합 |
| **Yagoonara** | 정규시즌 경기 결과, 포스트시즌 일부 | 올스타 미기재 | 공개 | 부적합 |

## 3. 핵심 발견
1. **STATIZ가 가장 현실적인 기술 경로다.** robots가 참조 목적 수집을 허용하고, 저장소에는
   이미 STATIZ 어댑터(`STATIZ_COOKIE` 세션)가 있다. 다만 이 Mac에서는 미인증 요청이 403이므로
   **인증 세션이 있어야** 수집할 수 있고, 올스타 boxscore 제공 여부는 **아직 미검증**이다.
2. **지금 즉시 가능한 것은 Wayback의 KBO 기록 페이지**다. 2024 올스타 기록 페이지 스냅샷
   (2026-07-15)이 존재하며, 여기서 라인스코어·승/세/패 투수·MVP·관중을 읽을 수 있다.
   이는 full boxscore가 아니지만 **추후 수집분의 정합성 검증 기준**으로 충분히 유용하다.
3. **공개 PBP 데이터셋은 올스타를 제외한다.** `slothman3878/kbo_playbyplay`는 2023–2026
   PBP를 제공하지만 파이프라인에서 시범·올스타를 명시적으로 드롭하므로 이번 목적에는 쓸 수 없다.
4. **유료 API**(MyKBOStats, Sportradar, DSG)는 확실한 대안이지만 비용·라이선스 승인이 필요하다.
5. **공식 경로**는 KBO 아카이브 문의(기존 초안)이며 아직 회신이 없다.

## 3.1 Wayback 실측 결과 (2026-12-22)

KBO 공식 올스타 HISTORY 페이지의 Wayback 스냅샷에서 **요약 기록**을 읽었다(운영 KBO에
직접 접속하지 않음).

| 연도 | 라인스코어 | 승/세/패 | 장소·관중 |
|---|---|---|---|
| 2024 | 나눔 **4 : 2** 드림 | 승 류현진 · 세 주현상 · 패 김민 | 인천 문학, 22,500 |
| 2025 | 드림 **6 : 8** 나눔 | 승 폰세 · 세 김서현 · 패 박세웅 | 대전, 16,850 |

- 저장소의 팀 코드 대응은 2024 `WE 4:2 EA`, 2025 `EA 6:8 WE`와 일치한다(WE=나눔, EA=드림).
- 같은 페이지에 1982년부터의 전 경기 스코어·결정 투수·관중이 나열돼 있어, 보유한 13개
  올스타 경기의 점수 교차검증에도 쓸 수 있다(후속).
- 이 데이터는 **요약 수준**이며 full boxscore(선수별 타격·투구)는 아니다.

## 3.2 STATIZ 접근 실측

`https://statiz.co.kr/robots.txt`는 `Allow: /`(참조·검색 허용, AI 학습 불허)이나,
`http://statiz.co.kr/schedule.php?opt=7&sy=2024` 요청은 **403**이었다. 저장소 문서대로
인증 세션(`STATIZ_COOKIE`)이 필요한 구조이며, 올스타 boxscore 보유 여부는 세션 없이는
확인할 수 없다.

## 4. 권고

- **단기(지금)**: Wayback에서 2024/2025 올스타 라인스코어·승패 투수·MVP를 뽑아
  `docs` 수준의 검증 기준으로 남긴다(쓰기 없음). 이후 수집분과 대조한다.
- **중기**: STATIZ 인증 세션으로 2024/2025/2026 올스타 boxscore 수집을 시험한다.
  robots가 참조 목적만 허용하므로 **로컬 분석·검증 용도**로 한정하고 재배포는 하지 않는다.
  값은 NamuWiki/Wikipedia/Wayback 라인스코어로 교차검증한다.
- **대안**: 유료 API 예산이 가능하면 MyKBOStats/Sportradar가 가장 정확하다.
- **지속**: KBO 공식 문의를 유지한다(유일한 정본 경로).
- **금지**: robots/차단 우회, KBO 자동 수집, AI 학습 목적 사용은 하지 않는다.

## 5. 미해결

- STATIZ의 올스타 boxscore 보유 여부(403으로 미검증).
- STATIZ 세션 확보 방법(운영자 로그인 필요).
- NamuWiki 표의 정확도와 라이선스 범위.
- KBO 공식 문의 회신.
