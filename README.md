<div align="center">

<img src="docs/readme/kkodakji-keyart.jpg" width="860" alt="코딱지 키 아트: 코딩의 원리를 딱 깨우치는 지름길">

# 코딱지

### 게임 속 학습 행동을 실시간 이벤트 파이프라인으로 모아 학습 진단으로 바꾸는 교육 게임 플랫폼

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.9.1-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.1-00ADD4)
![MongoDB](https://img.shields.io/badge/MongoDB-7.0-47A248?logo=mongodb&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white)
![Django](https://img.shields.io/badge/Django-5.2-092E20?logo=django&logoColor=white)
![Godot](https://img.shields.io/badge/Godot-4.7-478CBF?logo=godotengine&logoColor=white)

[**▶ itch.io에서 플레이**](https://kingdoms1212.itch.io/kkotackji) · [**🎤 발표자료(HTML)**](docs/presentation/코딱지_프로젝트_발표.html) · [**📄 기존 README(팀 통합 원본)**](README_ORIGINAL.md) · [**📚 문서 목차**](docs/README.md)

</div>

> 엔코아 AI 캠퍼스 MLOps 2기 3차 프로젝트 1팀(4명) · 2026.11 ~ 2026.12
> 이 README는 프로젝트를 총괄한 **서정길**이 설계한 **아키텍처·컨셉 흐름·예외 처리·연동 구조**와 **AI 활용 방식**을 중심으로 정리했습니다. 실행 방법과 팀 공통 안내는 [기존 README](README_ORIGINAL.md)에 그대로 있습니다.

---

## 목차

1. [한눈에 보기](#1-한눈에-보기)
2. [내 역할](#2-내-역할)
3. [컨셉 흐름: 게임 행동이 학습 진단이 되기까지](#3-컨셉-흐름-게임-행동이-학습-진단이-되기까지)
4. [아키텍처](#4-아키텍처)
5. [예외 처리 설계](#5-예외-처리-설계)
6. [연동 설계](#6-연동-설계)
7. [성능 개선: 경로는 그대로, 처리 방식만 바꾸기](#7-성능-개선-경로는-그대로-처리-방식만-바꾸기)
8. [AI 활용: 요청서로 AI 코딩 에이전트를 지휘하기](#8-ai-활용-요청서로-ai-코딩-에이전트를-지휘하기)
9. [팀과 문서](#9-팀과-문서)

---

## 1. 한눈에 보기

코딱지는 자료구조·알고리즘·SQL·데이터 탐색을 **Godot 3D 섬 월드(섬 7개)와 미니게임 24종**으로 배우는 교육용 게임입니다. 플레이어의 학습 행동(문제 시작, 조작 성공·실패, 힌트, 시도 결과)은 이벤트로 수집되고, **FastAPI 수집기 → Kafka → Spark Structured Streaming + Delta Lake → MongoDB·원격 DB**를 거쳐 관리자 화면에서 "어느 게임, 어느 조작에서 막히는지"를 보여 줍니다.

| 🎮 콘텐츠 | ⚡ 실시간 처리 | ⏱ 반영 시간 | 🛡 장애 내성 |
|:---:|:---:|:---:|:---:|
| 미니게임 **24종** · 섬 **7개** | 유입 **초당 200건**을 그대로 따라감 | 게임 행동 → 관리자 화면 평시 **10~18초** | MongoDB **130초 정지**에도 수집 계속 · Spark 재시작 **0회** |
| 🚀 **원격 적재 약 3.4배** | ⌛ **적재 대기 48.8초 → 2.9초** | 🔁 **Silver MERGE 5.35초 → 1.55초** | 🪶 **쉬는 중 Kafka CPU p95 81~123% → 5~6%** |
| 초당 57.0건 → 193.6건 | 큐 대기 ~ 적재 완료 평균 | 중앙값 | JVM CLI 헬스체크 → 프로토콜 헬스체크 |

<sub>모든 수치는 같은 로컬 PC(Windows 11 ARM64, WSL2 Docker, Spark 4코어)에서 직접 잰 값이며 운영 환경 수치가 아닙니다. 근거: [구조 비교와 최적화](docs/presentation/NODEVERSE_파이프라인_구조비교_최적화.md) · [Silver MERGE 보완](docs/changes/2026-11-21_silver_merge_scaling.md)</sub>

| 3D 월드 로비 | 관리자 실시간 현황 |
|:---:|:---:|
| <img src="docs/readme/game-lobby.jpg" width="420" alt="코딱지 로비와 3D 섬 월드"> | <img src="docs/readme/dashboard-live.jpg" width="420" alt="관리자 실시간 현황"> |

---

## 2. 내 역할

**프로젝트 총괄 · 전체 시스템 설계 · 통합 검토**

초기 파이프라인 코드는 파이프라인 담당 팀원이 구현했고, 저는 **전체 구조와 데이터 계약을 설계하고, 문제를 측정·진단해 보완 방향을 요청서로 지시하고, 결과를 다시 측정해 검증하는 역할**로 1~8차 보완을 주도했습니다.

| 영역 | 한 일 |
|---|---|
| 시스템 설계 | 게임·파이프라인·서버 세 파트가 공유하는 이벤트 계약과 흐름 설계. 실시간 갈래와 분석 갈래를 나눈 2갈래 구조, 단계별 실패 격리 원칙 수립 |
| 학습 지표 설계 | 해결률·오답률·재시작·다시 하기 정의. 되돌리기처럼 판정이 없는 조작은 오답률에서 제외하는 규칙 결정 |
| 신뢰성·성능 보완 지휘 | CPU·지연·장애 상황을 직접 측정해 원인을 특정하고, 관찰·요청·확인 기준을 담은 요청서로 1~8차 보완 지시 및 결과 검증 |
| 통합·운영 | 세 파트 원본 저장소를 모노레포로 통합, 변경 구현서·인수인계 문서 작성, 발표 자료·대본 제작 |

---

## 3. 컨셉 흐름: 게임 행동이 학습 진단이 되기까지

"외우지 말고, 움직여라." 학습자는 스택에 블록을 쌓고 SQL로 문을 여는 식으로 **직접 조작하며** 배우고, 그 조작 하나하나가 학습 데이터가 됩니다.

```mermaid
flowchart LR
    A["🎮 게임 조작<br/>문제 시작·성공·실패·힌트"] --> B["📦 이벤트<br/>event_id(UUIDv7)·session_id"]
    B --> C["⚡ 실시간 파이프라인<br/>검증·중복 제거·집계"]
    C --> D["📊 실시간 현황<br/>최근 1분·실패 급증 경고"]
    C --> E["🧠 학습 분석<br/>재시작·다시 하기·오답률"]
    E --> F["🛠 운영자 조치<br/>막히는 게임의 단계 안내 점검"]
```

지표는 **미니게임 하나** 단위로 계산합니다. 한 번의 **실행**은 게임에 들어가서 나올 때까지, 레벨 1회 도전이 **시도**, 그 안의 행동 하나가 **조작**입니다.

| 지표 | 정의 | 의미 |
|---|---|---|
| 해결률 | 완료한 실행 ÷ 시작한 실행 | 끝까지 풀어내는 비율 |
| 오답률 | 잘못된 조작 ÷ 판정된 조작 (다시 시작·되돌리기·토큰 입력 제외) | 개념을 잘못 이해한 정도 |
| 재시작 | 완료 전, 실패했거나 끝내지 않은 레벨을 다시 시작한 실행 | **막힘 신호** |
| 다시 하기 | 이미 완료한 게임을 다시 푼 실행 | **이해 재확인** |

실시간 화면은 최근 1분 이벤트·5분 활성 세션·30분 시도와 **실패 급증 경고**(5분 창, 시도 20회 이상이면서 실패율 40% 이상 또는 평소의 1.5배 이상)를 보여 줍니다. 전체 정의는 [학습 지표 전체 정의](server/README.md#학습-지표-정의)에 있습니다.

---

## 4. 아키텍처

### 설계 원칙

1. **서버는 학습 이벤트를 직접 받지 않는다.** 게임 → 수집기 → Kafka로만 들어오고, 서버는 결과 저장소를 읽기만 합니다. 대시보드 장애가 수집을 막지 않습니다.
2. **실시간과 분석을 나눈다.** 실시간 지표는 `Gold → MongoDB rt_*`, 분석 화면은 `Silver → outbox → 원격 작업자 → 분석 DB`로 흐릅니다. 원격 DB가 느려져도 실시간 화면은 영향을 받지 않습니다.
3. **앞 단계가 기록을 보관한다.** 게임은 디스크 큐, 수집기는 Kafka(7일 보관), Spark는 쿼리별 체크포인트, 원격 적재는 outbox 상태로 기록을 들고 있어, 어느 단계가 멈춰도 다시 살아나면 같은 ID로 이어서 처리합니다.

<img src="docs/readme/architecture-overview.png" width="900" alt="아키텍처 개요: 수집(게임·수집기·Kafka·DLQ), 스트리밍(Spark·Delta Lake Bronze·Silver·Gold·MongoDB rt_*), 원격 적재·관리자 화면(outbox·원격 작업자·분석 DB·Django)">

<details>
<summary><strong>아키텍처 상세 그림 (컨테이너·토픽·트리거·재시도 설정)</strong></summary>

<a href="docs/architecture/pipeline-architecture-2026-11-25.png"><img src="docs/architecture/pipeline-architecture-2026-11-25.png" width="900" alt="아키텍처 상세"></a>

[원본 SVG](docs/architecture/pipeline-architecture-2026-11-25.svg) · [데이터 흐름과 남은 과제](docs/DATA_FLOW_AND_GAPS.md)

</details>

### 처리 순서

| 순서 | 위치 | 일어나는 일 |
|---|---|---|
| ① | 게임 PC | 학습 행동 → 이벤트 생성 → **디스크 큐에 먼저 저장** → `POST /v2/events` |
| ② | 파이프라인 PC | 수집기가 스키마 검사 후 Kafka에 기록, **`acks=all` 확인 뒤에만 202** 응답 |
| ③ | 〃 | Spark **Bronze**(원본 append) → **Silver**(검증·중복 제거, insert-only MERGE) → **Gold**(1분·5분 창 집계) |
| ④ | 〃 | Gold → 로컬 MongoDB `rt_*` (실시간), Silver → outbox (분석) |
| ⑤ | → DB PC | 원격 작업자가 MySQL 회원, MongoDB 세션·시도·이벤트로 적재 |
| ⑥ | 대시보드 PC | Django가 MySQL·MongoDB를 읽어 관리자 화면에 표시 |
| ⑦ | 파이프라인 PC | 관측소(:8011)가 Spark 진행 상태·적재 대기를 읽어 처리 상태와 경고 표시 |

---

## 5. 예외 처리 설계

> 목표는 "장애가 나지 않게"가 아니라 **"어느 단계가 멈춰도 기록은 잃지 않고, 다시 살아나면 한 번만 반영되게"** 입니다. 재전송은 여러 번 일어날 수 있지만 `event_id`·내용 해시·insert-only MERGE로 결과는 한 번만 반영합니다. (분산 트랜잭션 기반 exactly-once를 보장한다는 뜻은 아닙니다.)

### 세 가지 원칙

| 원칙 | 처음 구조 | 바꾼 구조 |
|---|---|---|
| **실패를 가두기** | 한 곳의 실패가 전체를 멈춤 (쿼리 하나 실패 = Spark 앱 전체 정지) | 실패한 쿼리·창·이벤트만 그 자리에서 다시 처리 |
| **필요한 범위만** | 매번 전체를 읽고 씀 (배치마다 Silver 전체 스캔) | 날짜·ID 범위와 최근 구간만 다루고, 바뀔 때만 씀 |
| **기한과 표시** | 끝없이 기다림 (원격 적재 무한 재시도, CPU 143%) | 기한 → 보류(parked) → 자동 재개, 막힌 상태는 화면에 표시 |

### 장애 지점별 대응

| 장애 지점 | 대응 |
|---|---|
| 게임 네트워크 끊김·강제 종료 | 디스크 큐에 먼저 쓰고 202를 받은 뒤에만 삭제. 다음 실행 때 같은 `event_id`로 재전송(1~60초 간격, 최대 5,000건). 4xx는 그 건만 `rejected/`로 격리해 큐 전체가 막히지 않게 하고, 401은 보관한 채 재시도 |
| 수집기 · Kafka | `acks=all` 확인 뒤에만 202. Kafka가 응답하지 않으면 5초 안에 503 → 게임이 재전송. 복제 3·최소 ISR 2라 브로커 1대가 멈춰도 수집 계속 |
| 잘못된 입력 | 스키마 위반은 422로 거절하고 원문을 DLQ(`nv.dlq.v1`)에 보관. 복구 도구로 계획을 만든 뒤 같은 ID로 재전송 (45건 복구, 기존 기록 변경 0건) |
| Spark | 쿼리별 체크포인트 + Kafka 7일 보관. 감독 루프가 **실패한 쿼리만** 체크포인트에서 재시작하고, 10분 안에 5회를 넘으면 컨테이너 재시작 |
| 중복 · ID 충돌 | 같은 `event_id`는 Silver 상태 저장소와 insert-only MERGE로 걸러짐. 같은 ID에 다른 내용이 오면 `silver.quarantine`에 격리 |
| 로컬 MongoDB | 쓰기 5회 재시도, 끝내 실패한 창은 기록했다가 Gold Delta에서 재게시. **130초 정지 시험에서 수집 계속·Spark 재시작 0회** |
| 원격 적재 | outbox에 8가지 상태(pending·processing·stored·retrying·waiting_context·parked·blocked·quarantined)를 남김. 세션 순번은 지키되 다른 세션은 막지 않음. 운영자 보류와 작업자 선점이 겹치면 **선점 토큰으로 보류가 이기고 늦은 결과는 무시**. 원격 DB가 과거 시점으로 복원돼 원본이 사라졌으면 성공으로 넘기지 않고 `blocked`로 멈춤 |
| 확인 | 관측소가 쿼리 중단, 처리·배치 지연, 적재 대기·중단을 표시하고 경고·복구 이력을 남김 |

<img src="docs/readme/failure-scenarios.png" width="900" alt="장애 시나리오별 처음 구조와 현재 구조 비교">

### 늦게 도착한 기록

며칠 전 플레이 기록이 오프라인 재전송으로 늦게 와도 버리지 않습니다. **실시간 화면은 도착 시각, 분석 화면은 플레이 시각** 기준으로 세고, 늦은 이벤트 정의는 한 모듈로 통일했습니다.

<img src="docs/readme/late-events.png" width="900" alt="늦게 도착한 기록 처리: 2분 이내 모두 반영, 2~5분 실시간 집계에서 빠질 수 있음, 5분 초과 늦은 이벤트로 표시·경고 제외, 6일 초과 거절">

자세히: [장애 복구 보고](pipeline/docs/RECOVERY_2026-11-25.md) · [신뢰성 보완 기록](docs/changes/2026-11-20_pipeline_reliability.md) · [지연 이벤트 처리](pipeline/README.md#지연-이벤트-처리)

---

## 6. 연동 설계

세 파트(게임 Godot, 파이프라인 Python, 서버 Django)와 PC 세 대가 맞물리는 구조라, **경계마다 계약과 책임을 먼저 정했습니다.**

| 연동 구간 | 방식 | 설계 포인트 |
|---|---|---|
| 게임 → 수집기 | `POST /v2/events`, `X-API-Key` 인증 | 한 엔드포인트가 `event_type`으로 학습·업데이트·실행 토픽 세 갈래로 라우팅. 본문 16KB 상한, 미래 시각 5분 초과·카탈로그 불일치는 422 |
| 공통 계약 | [`contracts/`](contracts/README.md) (pydantic 모델·토픽 정의·JSON Schema) | 세 파트가 같은 이벤트 형식을 보도록 한곳에 모으고, 이 폴더를 바꾸는 PR은 세 파트 모두 리뷰 |
| Kafka 토픽 | 학습 토픽은 `session_id` 키 | 같은 세션의 순서를 파티션 안에서 보장. 복제 3·최소 ISR 2·7일 보관 |
| Spark → 원격 DB | outbox 패턴 | Spark가 원격 DB에 직접 쓰지 않고 outbox에 남기면 원격 작업자가 상태를 관리하며 적재. 원격 DB 장애가 스트림을 멈추지 않음 |
| 게임 ↔ Django | `/api/game/*` 직접 호출 | 회원가입·로그인·클라우드 세이브·업데이트 확인은 학습 이벤트와 분리된 동기 API |
| 관측소 → Django | 관측소 판정을 읽기 전용으로 10초 캐시 | 관리자 화면 `알림 현황` 탭에서 파이프라인 장애를 학습 지표와 구분해 표시 |

---

## 7. 성능 개선: 경로는 그대로, 처리 방식만 바꾸기

토픽·이벤트 계약과 처리 경로는 처음과 같습니다. 바꾼 것은 **각 단계의 처리 방식, 실패했을 때의 동작, 쉬는 중의 비용**입니다.

### 대표 사례: 분석 화면이 실시간을 못 따라가던 문제

| 단계 | 내용 |
|---|---|
| **문제** | 원격 적재가 한 건씩 가져와 매번 연결·잠금을 반복해 초당 17~24건. 200건 선점·8스레드로 바꾼 뒤에도 같은 세션의 뒤 순번이 먼저 선점돼 **44%가 재시도** |
| **원인** | Silver 한 배치가 묶음마다 다른 시각으로 쌓여 순번이 역전됨. 이벤트 1건당 DB 왕복 약 26회 |
| **조치** | Silver 배치 적재 시각 통일, 앞 순번 저장 시 대기 행을 함께 깨우기, 회원·세션 정보 캐시로 DB 왕복 26 → 10회 |
| **결과** | 초당 200건 유입 조건에서 12,000건 끝까지 **초당 193.6건**(작업자만 219건), 평균 대기 **48.8초 → 2.9초** |

<img src="docs/readme/deck-remote-writer.png" width="900" alt="원격 적재 대기 48.8초에서 2.9초, 처리량 초당 57.0건에서 193.6건">

### 단계별 보완

| 단계 | 이전 | 바꾼 방법 | 결과 |
|---|---|---|---|
| 수집기 | Kafka가 느려지면 요청 스레드가 최대 12초 묶임 | 대기 5초, 모든 파티션에 리더가 있고 ISR ≥ 2일 때만 준비 상태 | 브로커 1대·Mongo 정지 중에도 202 유지 |
| 헬스체크 | 10초마다 JVM CLI와 mongosh 실행 | 컨테이너는 생존만, 판단은 Python 프로토콜 검사 | 쉬는 중 Kafka CPU p95 81~123% → 5~6% |
| Spark 구조 | 한 파일 484줄, 쿼리 하나 실패 = 앱 전체 정지 | bronze·silver·gold·sinks·periodic 모듈 분리, 실패 쿼리만 재시작 | Mongo 130초 정지에도 재시작 0 |
| Silver MERGE | `event_id` 조건 하나라 배치마다 전체 스캔 | 날짜 범위(−7일~+1일)와 UUIDv7 ID 범위 조건 추가, 자동 압축 대신 작은 파일만 주기 압축 | 5.35 → 1.55초, 디스크 +420MB → +2MB |
| 주기 집계 | 10초마다 이틀 치(21만 행) 집계 | 최근 5분만 먼저 걸러 집계, 바뀔 때만 쓰기 | 첫 집계 5.8 → 2.3초 |

자세히: [구조 비교와 최적화](docs/presentation/NODEVERSE_파이프라인_구조비교_최적화.md) · [Delta 튜닝 비교](pipeline/README.md#delta-튜닝-비교)

---

## 8. AI 활용: 요청서로 AI 코딩 에이전트를 지휘하기

이 프로젝트는 팀원 각자가 AI 코딩 에이전트와 함께 개발했습니다. 저는 **AI가 코드를 쓰게 하는 것보다, AI가 무엇을 지켜야 하고 무엇으로 완료를 판단할지 정하는 일**에 집중했습니다. 구현한 에이전트와 별도로 Codex에 교차 검토를 맡기고, 그 지적은 직접 재현·측정해 확인한 항목만 요청서로 넘겼습니다.

```mermaid
flowchart LR
    M["📏 직접 측정<br/>CPU 표본·지연·장애 재현"] --> R["📝 요청서 작성<br/>관찰·요청·확인 기준·유지할 조건"]
    R --> A["🤖 AI 에이전트 구현<br/>Codex 교차 검토"]
    A --> V["✅ 같은 조건 재측정<br/>테스트·장애 재현"]
    V --> D["📚 변경 구현서<br/>다음 에이전트의 기준 문서"]
    D --> M
```

| 방식 | 내용 | 예시 |
|---|---|---|
| **측정 근거가 있는 요청서** | 막연한 "최적화해 줘" 대신, 컨테이너별 CPU 표본 300개·피크 시각·겹친 작업을 근거로 원인 후보를 짚고 확인 기준을 명시 | [CPU 최적화 요청](pipeline/docs/CPU_OPTIMIZATION_REQUEST_2026-11-20.md) |
| **바꾸면 안 되는 것을 먼저 적기** | AI가 성능을 위해 요구사항을 깎지 않도록, "Bronze·Silver·Gold 축소나 MERGE를 append로 바꾸는 것은 별도 설계 검토"처럼 유지 조건을 요청서에 고정 | [신뢰성 보완 요청](pipeline/docs/RELIABILITY_REVIEW_REQUEST_2026-11-20.md) |
| **재현한 시나리오로 지시** | 메모리 DB에 실패·실행 순서를 주입해 재현한 경쟁 상태(선점 중 운영자 보류, 다음 순번 깨우기 전 쓰기 실패)를 코드 줄 링크와 함께 전달 | [후속 검토 요청](pipeline/docs/PIPELINE_FOLLOWUP_REVIEW_REQUEST_2026-11-21.md) |
| **비교 실험 설계까지 요청** | ZORDER 같은 튜닝은 같은 스냅샷·같은 입력·같은 자원으로 A/B를 구성하게 하고 적용 여부는 결과로 판단 | [Silver ZORDER 검증 요청](pipeline/docs/SILVER_MERGE_ZORDER_REQUEST_2026-11-21.md) |
| **에이전트용 기준 문서** | 파트별 변경 구현서와 인수인계 문서를 "각 담당자의 AI 에이전트가 먼저 읽는 문서"로 작성해, 다음 작업이 같은 규칙 위에서 이어지게 함 | [변경 구현서](docs/changes/) · [인수인계](docs/HANDOFF_2026-11-23.md) |

**AI 기능 연동에서의 판단.** 소개 웹사이트의 코봇 채팅이 브라우저에서 외부 LLM API를 직접 호출해 키가 노출되는 구조임을 통합 검토에서 찾아, 외부 AI 호출을 비활성화하고 서버 경유 호출을 후속 과제로 남겼습니다. 키를 공개 JS에 넣거나 인코딩으로 감춰 배포하지 않는다는 원칙을 문서에 명시했습니다. ([데이터 흐름과 남은 과제 CM-1·CM-2](docs/DATA_FLOW_AND_GAPS.md))

---

## 9. 팀과 문서

| GitHub | 이름 | 역할 |
|:---:|---|---|
| [@kingdoms1212](https://github.com/kingdoms1212) | 서정길 | 프로젝트 총괄·통합 검토 · 전체 시스템 설계 · 학습 지표 설계 · 파이프라인 1~8차 보완 지휘와 신뢰성 개선 · 문서·발표 |
| [@ericsw2727](https://github.com/ericsw2727) | 유성원 (팀장) | 팀 리드 · Django 관리자 대시보드 설계·구현 · 회원·배포 API와 DB 조회 |
| [@junbum8398-blip](https://github.com/junbum8398-blip) | 박준범 | 코딱지 월드 게임 기획·구현 · 회원 로그인·클라우드 세이브·자동 업데이트 · 학습 이벤트 송신 |
| [@jobless-fish](https://github.com/jobless-fish) | 이어진 | 실시간 수집·스트리밍 파이프라인 구현 · 원격 DB 적재와 장애 복구 · 실시간 관측소와 알림 |

| 문서 | 내용 |
|---|---|
| [기존 README (팀 통합 원본)](README_ORIGINAL.md) | 빠른 시작, 폴더 구성, 신뢰성 상세, 추후 예정 |
| [발표자료 (HTML)](docs/presentation/코딱지_프로젝트_발표.html) · [대본 (PDF)](docs/presentation/코딱지_발표_대본.pdf) | 파이프라인 구조와 최적화 과정 |
| [구조 비교와 최적화](docs/presentation/NODEVERSE_파이프라인_구조비교_최적화.md) | 처음 구조와 현재 구조, 1~8차 보완 수치 |
| [게임](game/README.md) · [파이프라인](pipeline/README.md) · [서버](server/README.md) | 파트별 설명서 |
| [문서 목차](docs/README.md) | 보고서·변경 기록·아키텍처 그림 전체 |

---

**개발 기록** · [블로그에서 보기](https://kingdoms1212.tistory.com/category/%ED%94%84%EB%A1%9C%EC%A0%9D%ED%8A%B8/%5BNODEVERSE%5D%20%EC%BD%94%EB%94%B1%EC%A7%80%20%ED%95%99%EC%8A%B5%20%ED%8C%8C%EC%9D%B4%ED%94%84%EB%9D%BC%EC%9D%B8)
