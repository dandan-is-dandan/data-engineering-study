# 04. Batch / Streaming

## 1. Batch Processing과 Stream Processing

데이터 처리 방식은 크게 Batch Processing과 Stream Processing으로 구분된다.

두 방식은 데이터를 처리하는 시점, 처리 단위 및 실행 방식에 차이가 있다.

| 구분 | 정의 |
|---|---|
| Batch Processing | 일정량 또는 일정 기간의 데이터를 모아서 일괄 처리하는 방식 |
| Stream Processing | 지속적으로 유입되는 데이터를 연속적으로 처리하는 방식 |

```mermaid
flowchart TD
    subgraph Batch["Batch Processing"]
        A1["Data Source"] --> B1["Data Collection"]
        B1 --> C1["Batch Processing"]
        C1 --> D1["Target Storage"]
    end

    subgraph Streaming["Stream Processing"]
        A2["Event Source"] --> B2["Event Streaming"]
        B2 --> C2["Continuous Processing"]
        C2 --> D2["Target Storage"]
    end
```

---

## 2. Batch Processing (배치 처리)

### 2.1 정의

일정량 또는 일정 기간의 데이터를 모은 후
하나의 작업 단위로 일괄 처리하는 방식이다.

### 2.2 동작 원리

```mermaid
flowchart LR
    A["Data Source"]
    B["Data Accumulation"]
    C["Scheduled Job"]
    D["Batch Processing"]
    E["Target Storage"]

    A --> B --> D --> E
    C -.-> D
```

예를 들어 쇼핑몰에서 하루 동안 발생한 주문 데이터를
매일 새벽 2시에 집계하여 전날의 총매출액을 계산할 수 있다.

| 주문 발생 시간 | 주문 금액 |
|---|---:|
| 09:00 | 30000 |
| 11:30 | 20000 |
| 14:00 | 50000 |
| 18:00 | 40000 |
| 22:00 | 10000 |

다음 날 배치 작업 결과:

- 총 주문 건수: 5건
- 총매출액: 150000원

### 2.3 사용 사례

- 일별 및 월별 매출 집계
- 정기 보고서 생성
- Data Warehouse 갱신
- 머신러닝 학습 데이터 생성
- 대규모 과거 데이터 분석
- 정기적인 데이터 백업

### 2.4 장점 및 단점

| 장점 | 단점 |
|---|---|
| 대량의 데이터를 효율적으로 처리 | 최신 데이터 반영까지 지연 발생 |
| 실행 일정 및 자원 관리 용이 | 특정 시간에 자원 사용량 집중 가능 |
| 실패한 작업의 재처리가 비교적 쉬움 | 즉각적인 대응이 필요한 업무에 부적합 |
| 운영 복잡도가 비교적 낮음 | 데이터 증가에 따라 실행 시간 증가 가능 |

### 2.5 관련 기술

| 기술 | 역할 |
|---|---|
| Apache Spark | 대규모 분산 배치 처리 |
| Hadoop MapReduce | 분산 배치 데이터 처리 |
| Pandas | 단일 머신 중심 데이터 처리 |
| SQL | 데이터 조회, 변환 및 집계 |
| Apache Airflow | 배치 작업 실행 및 일정 관리 |
| dbt | 분석용 데이터 변환 및 모델링 |

---

## 3. Stream Processing (스트리밍 처리)

### 3.1 정의

지속적으로 발생하고 유입되는 데이터를
연속적으로 처리하는 방식이다.

전체 데이터의 수집이 완료될 때까지 기다리지 않고
데이터 유입에 따라 처리 결과를 생성하거나 갱신한다.

### 3.2 동작 원리

```mermaid
flowchart LR
    A["Event Source"]
    B["Event Streaming Platform"]
    C["Stream Processing Engine"]
    D["Target Storage"]
    E["Dashboard / Alert"]

    A --> B --> C --> D --> E
```

동일한 쇼핑몰 주문 데이터를 스트리밍 방식으로 처리하면
주문 발생에 따라 누적 매출을 갱신할 수 있다.

| 주문 발생 시간 | 주문 금액 | 누적 매출액 |
|---|---:|---:|
| 09:00 | 30000 | 30000 |
| 11:30 | 20000 | 50000 |
| 14:00 | 50000 | 100000 |
| 18:00 | 40000 | 140000 |
| 22:00 | 10000 | 150000 |

배치 작업의 실행 시점까지 기다리지 않고
데이터 유입에 따라 최신 결과를 확인할 수 있다.

### 3.3 사용 사례

- 실시간 금융 거래 이상 탐지
- IoT 센서 데이터 모니터링
- 실시간 주식 거래 데이터 처리
- 서비스 장애 탐지
- 고객 행동 기반 추천
- 실시간 재고 상태 갱신

### 3.4 장점 및 단점

| 장점 | 단점 |
|---|---|
| 낮은 데이터 처리 지연 시간 | 구현 및 운영 복잡도 증가 |
| 이상 상황에 신속하게 대응 | 지속적인 컴퓨팅 자원 사용 |
| 최신 데이터 기반 의사결정 | 지연 도착 및 순서 변경 처리 필요 |
| 지속적인 모니터링 가능 | 중복 처리 및 장애 복구 설계 필요 |

### 3.5 관련 기술

| 기술 | 역할 |
|---|---|
| Apache Kafka | 이벤트 수집, 전달 및 보관 |
| Apache Flink | 스트리밍 데이터 처리 |
| Spark Structured Streaming | Spark 기반 스트리밍 처리 |
| Azure Event Hubs | 이벤트 수집 및 전달 |
| Azure Stream Analytics | 클라우드 스트리밍 데이터 처리 |

Kafka는 이벤트 스트리밍 플랫폼이며
Spark Structured Streaming과 Flink는 데이터 처리 엔진이다.

Kafka에서 데이터를 읽어 실제 변환 및 집계 작업을
수행하도록 구성할 수 있다.

---

## 4. Batch vs Streaming

| 구분 | Batch | Streaming |
|---|---|---|
| 처리 방식 | 일정량의 데이터 일괄 처리 | 지속적으로 유입되는 데이터 처리 |
| 데이터 범위 | Bounded Data 중심 | Unbounded Data 중심 |
| 실행 방식 | 일정 또는 조건에 따라 실행 | 지속적인 처리 |
| Latency | 상대적으로 높음 | 상대적으로 낮음 |
| Throughput | 대량 처리에 유리한 경우가 많음 | 처리량과 지연 시간 모두 고려 |
| 자원 사용 | 특정 시간에 집중 가능 | 지속적인 사용 가능 |
| 장애 복구 | 작업 또는 기간 단위 재처리 | 처리 위치 및 상태 기반 복구 |
| 운영 복잡도 | 상대적으로 낮음 | 상대적으로 높음 |
| 주요 활용 | 정기 집계 및 보고서 | 실시간 분석 및 이상 탐지 |

### 4.1 Bounded Data

시작과 끝이 정해져 있으며 처리 대상의 범위가 유한한 데이터이다.

예시:

- 특정 날짜의 주문 내역 CSV
- 월별 매출 데이터
- 과거 고객 정보 데이터셋

### 4.2 Unbounded Data

끝이 정해져 있지 않고 지속적으로 발생하는 데이터이다.

예시:

- IoT 센서 측정값
- 실시간 주식 거래 이벤트
- 웹 서비스 접속 로그

```mermaid
flowchart TD
    subgraph Bounded["Bounded Data"]
        A1[Start] --> A2[Data 1]
        A2 --> A3[Data 2]
        A3 --> A4[Data 3]
        A4 --> A5[End]
    end

    subgraph Unbounded["Unbounded Data"]
        B1[Start] --> B2[Event 1]
        B2 --> B3[Event 2]
        B3 --> B4[Event 3]
        B4 --> B5["Continued Events"]
    end
```

Unbounded Data는 전체 데이터 입력이 끝날 때까지
기다릴 수 없으므로 지속적인 처리 또는 Window 기반 집계가 필요하다.

---

## 5. Micro-batch Processing

### 5.1 정의

스트리밍 데이터를 짧은 시간 간격의 작은 배치로 나누어
처리하는 방식이다.

Spark Structured Streaming의 대표적인 실행 방식이다.

```mermaid
flowchart TD
    A["Continuous Data Stream"]

    A --> B["Micro-batch 1"]
    A --> C["Micro-batch 2"]
    A --> D["Micro-batch 3"]

    B --> E["Processing Engine"]
    C --> E
    D --> E

    E --> F["Target Storage"]
```

### 5.2 사용 목적

데이터를 개별 이벤트마다 처리하는 경우
작업 실행에 필요한 오버헤드가 증가할 수 있다.

Micro-batch는 데이터를 작은 묶음으로 처리하여
낮은 지연 시간과 효율적인 처리량 사이의 균형을 확보한다.

### 5.3 처리 방식 비교

| 구분 | Batch | Micro-batch | Record-at-a-time |
|---|---|---|---|
| 처리 단위 | 큰 데이터 묶음 | 작은 데이터 묶음 | 개별 이벤트 중심 |
| 실행 간격 예시 | 1시간, 1일 | 1초, 5초 | 이벤트 유입 시 |
| 지연 시간 | 상대적으로 높음 | 상대적으로 낮음 | 낮은 지연 시간 가능 |
| 실행 오버헤드 | 상대적으로 적음 | 실행 간격에 따라 달라짐 | 개별 처리 비용 고려 필요 |

실행 간격은 이해를 위한 예시이며
절대적인 처리 방식의 구분 기준은 아니다.

### 5.4 Micro-batch 실행 간격 예시

초당 100건의 데이터가 일정하게 유입된다고 가정한다.

| 실행 간격 | 배치당 데이터 | 분당 실행 횟수 | 평균 수집 대기 시간 |
|---|---:|---:|---:|
| 1초 | 100건 | 60회 | 0.5초 |
| 5초 | 500건 | 12회 | 2.5초 |
| 10초 | 1000건 | 6회 | 5초 |

위 계산은 연산 시간, 네트워크 지연 및 작업 밀림을
제외한 단순화된 예시이다.

실행 간격이 짧을수록 데이터 반영이 빨라질 수 있지만
작업 실행 빈도와 오버헤드가 증가할 수 있다.

---

## 6. Window

### 6.1 정의

지속적으로 발생하는 스트리밍 데이터를
일정한 시간 범위 또는 이벤트 기준으로 구분하여
집계할 수 있도록 하는 개념이다.

### 6.2 사용 목적

- 최근 5분간 평균 온도 계산
- 1분간 주문 발생 건수 집계
- 최근 10분간 최대 진동값 계산
- 사용자 세션별 클릭 수 집계

### 6.3 Tumbling Window

일정한 크기의 서로 겹치지 않는 시간 구간으로
데이터를 구분하는 방식이다.

5분 단위 Tumbling Window 예시:

| Window | 시작 시간 | 종료 시간 |
|---|---|---|
| Window 1 | 10:00 | 10:05 |
| Window 2 | 10:05 | 10:10 |
| Window 3 | 10:10 | 10:15 |

```text
10:00       10:05       10:10       10:15
  |-----------|-----------|-----------|
     Window 1    Window 2    Window 3
```

일반적으로 시간 구간은 시작 시간을 포함하고
종료 시간을 포함하지 않는 형태로 처리한다.

사용 사례:

- 5분 단위 평균 배터리 온도
- 시간별 매출 집계
- 일정 구간별 이벤트 발생 건수

### 6.4 Sliding Window

일정한 크기의 Window를 설정한 이동 간격에 따라
이동시키면서 데이터를 집계하는 방식이다.

Window Size가 Slide Interval보다 크면
여러 Window의 데이터 범위가 서로 중첩된다.

5분 Window, 1분 Slide 예시:

| Window | 시작 시간 | 종료 시간 |
|---|---|---|
| Window 1 | 10:00 | 10:05 |
| Window 2 | 10:01 | 10:06 |
| Window 3 | 10:02 | 10:07 |
| Window 4 | 10:03 | 10:08 |

```text
10:00  01  02  03  04  05  06  07  08
  |-------------------|
      |-------------------|
          |-------------------|
              |-------------------|
```

사용 사례:

- 최근 5분 평균 온도를 1분마다 갱신
- 최근 10분 거래량 변화 분석
- 이동 평균 기반 이상 탐지

### 6.5 Session Window

이벤트 사이의 비활성 시간을 기준으로
하나의 세션을 구분하는 방식이다.

설정한 Session Gap을 초과하여 새로운 이벤트가 발생하면
별도의 세션으로 구분할 수 있다.

```mermaid
flowchart LR
    subgraph S1["Session 1"]
        A[Click 1] --> B[Click 2]
        B --> C[Click 3]
    end

    C -.->|Inactivity Gap| D

    subgraph S2["Session 2"]
        D[Click 4] --> E[Click 5]
    end
```

사용 사례:

- 사용자 방문 세션 분석
- 쇼핑몰 접속 및 클릭 행동 분석
- 사용자 활동 구간 구분

### 6.6 Window 유형 비교

| 구분 | Tumbling | Sliding | Session |
|---|---|---|---|
| Window 크기 | 고정 | 고정 | 가변 |
| 시간 구간 중복 | 없음 | 가능 | 일반적으로 키별 비중첩 |
| 구분 기준 | 일정 시간 | Window 크기 및 이동 간격 | 이벤트 간 비활성 시간 |
| 사용 사례 | 시간별 집계 | 이동 평균 | 사용자 행동 분석 |

### 6.7 Micro-batch vs Window

| 구분 | Micro-batch | Window |
|---|---|---|
| 정의 | 작은 배치 단위의 처리 방식 | 집계 대상 데이터의 범위 |
| 주요 목적 | 처리 효율 및 실행 관리 | 시간 기반 데이터 집계 |
| 설정 예시 | 1초마다 작업 실행 | 최근 5분 데이터 집계 |

Micro-batch 실행 간격과 Window 크기는 서로 다른 개념이다.

예를 들어 1초마다 Micro-batch를 실행하면서
최근 5분간 평균 온도를 계산할 수 있다.

---

## 7. Event Time / Ingestion Time / Processing Time

### 7.1 정의

스트리밍 데이터에서는 실제 이벤트가 발생한 시간과
수집 및 처리되는 시간이 서로 다를 수 있다.

| 개념 | 정의 |
|---|---|
| Event Time | 데이터가 실제 발생한 시간 |
| Ingestion Time | 수집 시스템에 데이터가 들어온 시간 |
| Processing Time | 처리 엔진에서 데이터를 처리하는 시간 |

### 7.2 시간 흐름 예시

```mermaid
flowchart LR
    A["Sensor<br/>10:00:00"]
    B["Kafka<br/>10:00:03"]
    C["Spark<br/>10:00:05"]

    A --> B --> C

    D["Event Time"] -.-> A
    E["Ingestion Time"] -.-> B
    F["Processing Time"] -.-> C
```

센서 데이터가 실제로 발생한 시간은 10:00:00이지만
네트워크 전송 및 시스템 처리 과정에서 지연이 발생할 수 있다.

### 7.3 Out-of-order Event

네트워크 지연 및 시스템 상태 등에 의해
이벤트가 실제 발생 순서와 다르게 도착하는 현상이다.

| Event | Event Time | Processing Time |
|---|---|---|
| A | 10:00:01 | 10:00:02 |
| B | 10:00:03 | 10:00:09 |
| C | 10:00:05 | 10:00:06 |

```mermaid
flowchart TD
    A["Event Time Order: A, B, C"]
    B["Network Delay"]
    C["Processing Order: A, C, B"]

    A --> B --> C
```

실제 이벤트 발생 시간을 기준으로 정확한 집계가 필요하다면
Event Time 기반 처리 방식을 고려해야 한다.

---

## 8. Watermark

### 8.1 정의

스트리밍 환경에서 이벤트 시간의 진행 정도를 판단하고
지연 도착 데이터의 처리와 오래된 상태의 정리를
관리하기 위한 개념이다.

### 8.2 등장 배경

스트리밍 데이터는 네트워크 지연이나 시스템 장애 등의 이유로
실제 발생 시간보다 늦게 도착할 수 있다.

그러나 모든 지연 데이터를 무한정 기다리면 다음과 같은
문제가 발생할 수 있다.

- Window 집계 결과 확정 지연
- 처리 상태의 지속적인 증가
- 메모리 사용량 증가
- 시스템 운영 비용 증가

Watermark를 활용하여 지연 데이터 처리와
상태 관리 사이의 균형을 확보할 수 있다.

### 8.3 동작 원리

Spark Structured Streaming의 단순화된 계산 예시:

```text
Watermark = Maximum Observed Event Time - Delay Threshold
```

조건:

- 최대 관측 Event Time: 10:15
- 허용 지연 기준: 5분
- 계산된 Watermark: 10:10

```text
10:00        10:05        10:10        10:15
  |------------|------------|------------|
                            ^
                         Watermark

  처리 보장 범위 밖          허용 지연 기준 내
```

| 새롭게 도착한 Event Time | 판단 |
|---|---|
| 10:03 | 처리 보장 범위 밖 |
| 10:07 | 처리 보장 범위 밖 |
| 10:12 | 허용 지연 기준 내 |
| 10:14 | 허용 지연 기준 내 |

실제 이벤트의 처리 및 폐기 여부는 처리 엔진,
Window 종료 시간, 상태 정리 시점 및 연산 종류에 따라 달라진다.

Watermark보다 오래된 이벤트가 반드시 즉시
삭제된다는 의미는 아니다.

### 8.4 Watermark 설정 시 고려 사항

| 허용 지연 기준 | 장점 | 단점 |
|---|---|---|
| 짧은 기준 | 상태 유지 부담 감소 | 지연 이벤트 누락 가능성 증가 |
| 긴 기준 | 더 많은 지연 이벤트 처리 가능 | 상태 저장 및 결과 확정 부담 증가 |

업무에서 요구하는 데이터 정확도와 지연 시간,
이벤트 도착 특성을 고려하여 설정해야 한다.

---

## 9. Stateless / Stateful Processing

### 9.1 Stateless Processing

이전에 처리한 데이터의 상태를 유지하지 않아도
현재 데이터를 처리할 수 있는 방식이다.

사용 사례:

- 데이터 필터링
- 데이터 타입 변환
- 단위 변환
- 개별 레코드의 파생 컬럼 생성

```python
fahrenheit = celsius * 1.8 + 32
```

현재 데이터의 온도값만으로 변환할 수 있으므로
이전에 처리한 데이터의 상태가 필요하지 않다.

### 9.2 Stateful Processing

이전에 처리한 데이터의 결과나 상태를 유지하면서
새로운 데이터를 처리하는 방식이다.

사용 사례:

- 누적 합계
- 이동 평균
- Window 기반 집계
- 이벤트 중복 제거
- Streaming Join
- 사용자 세션 분석

### 9.3 Stateful Processing 예시

센서 데이터가 순차적으로 유입된다고 가정한다.

| 입력 온도 | 누적 합계 | 누적 개수 | 평균 온도 |
|---:|---:|---:|---:|
| 20 | 20 | 1 | 20 |
| 24 | 44 | 2 | 22 |
| 28 | 72 | 3 | 24 |
| 32 | 104 | 4 | 26 |
| 36 | 140 | 5 | 28 |

누적 합계와 데이터 개수를 State로 관리하면
전체 데이터를 매번 다시 읽지 않고 평균을 갱신할 수 있다.

```mermaid
flowchart TD
    A["Incoming Event"]
    B["Processing Engine"]
    C["State Store"]
    D["Updated Result"]

    A --> B
    C -->|Previous State| B
    B -->|Updated State| C
    B --> D
```

### 9.4 Stateless vs Stateful

| 구분 | Stateless | Stateful |
|---|---|---|
| 이전 데이터 상태 | 필요 없음 | 필요함 |
| 상태 관리 | 불필요 | 필요 |
| 처리 복잡도 | 상대적으로 낮음 | 상대적으로 높음 |
| 장애 복구 | 비교적 단순 | 상태 복구 필요 |
| 사용 사례 | 필터링, 타입 변환 | 누적 집계, Window |

Stateful Processing에서는 장애 복구 및
상태 관리 설계가 중요하다.

---

## 10. Checkpoint

### 10.1 정의

데이터 처리 작업의 진행 위치 및 필요한 상태를 저장하여
장애 발생 시 해당 정보를 기반으로 복구할 수 있도록 하는 기능이다.

### 10.2 동작 원리

```mermaid
flowchart TD
    A["Data Processing"]
    B["Checkpoint Saved"]
    C["Continue Processing"]
    D["Failure"]
    E["Restore Checkpoint"]
    F["Resume Processing"]

    A --> B --> C --> D
    D --> E --> F
```

### 10.3 장애 복구 예시

```text
처리 대상 데이터:

0  1  2  3  4  5  6  7  8  9
             ^     ^
        Checkpoint Failure

0~4번 데이터 처리 상태 저장
5~6번 데이터 처리 중 장애 발생
복구 이후 5번 데이터부터 다시 처리
```

Checkpoint에 저장할 수 있는 정보의 예시:

- 처리한 데이터의 위치
- Offset
- Window 집계 상태
- Stateful Processing 상태
- 작업 진행 정보

실제 저장 정보와 복구 방식은 처리 엔진에 따라 달라진다.

Checkpoint만으로 모든 중복 처리 및 데이터 유실 문제가
자동으로 해결되는 것은 아니다.

목적지의 적재 방식과 데이터 전달 보장 방식도 고려해야 한다.

---

## 11. Delivery Semantics (데이터 전달 보장 방식)

분산 시스템에서 장애 및 재시도 발생 시
데이터가 어떻게 전달되고 처리되는지에 관한 보장 방식이다.

### 11.1 At-most-once

데이터가 최대 한 번 전달 또는 처리되는 방식이다.

특징:

- 중복 처리 방지
- 장애 발생 시 데이터 유실 가능
- 재처리 부담이 상대적으로 낮음

### 11.2 At-least-once

데이터가 최소 한 번 전달 또는 처리되도록 하는 방식이다.

특징:

- 재시도를 통한 데이터 유실 방지
- 동일한 데이터가 여러 번 처리될 수 있음
- 중복 제거 및 멱등성 설계 필요

### 11.3 Exactly-once

정의된 보장 범위에서 각 데이터가 최종 결과에
정확히 한 번 반영되도록 하는 방식이다.

특징:

- 최종 결과의 중복 반영 방지
- 트랜잭션 및 상태 관리 필요
- 원천, 처리 엔진, 목적지의 지원 여부 고려

실제 내부 작업이 한 번만 실행된다는 의미는 아니다.

내부적으로 작업이 재실행되더라도 최종 결과에
중복 반영되지 않도록 설계하는 것이 핵심이다.

### 11.4 장애 발생 시 처리 결과 예시

```mermaid
flowchart TD
    A["Input: A, B, C"]
    B["Failure While Processing B"]

    A --> B

    B --> C["At-most-once"]
    B --> D["At-least-once"]
    B --> E["Exactly-once"]

    C --> F["A, C"]
    D --> G["A, B, B, C"]
    E --> H["A, B, C"]
```

위 구조는 각 방식에서 발생할 수 있는
대표적인 결과를 단순화하여 표현한 것이다.

### 11.5 전달 보장 방식 비교

| 구분 | At-most-once | At-least-once | Exactly-once |
|---|---|---|---|
| 전달 및 처리 보장 | 최대 한 번 | 최소 한 번 | 논리적 결과 한 번 |
| 데이터 유실 가능성 | 있음 | 보장 조건 내 없음 | 보장 조건 내 없음 |
| 중복 반영 가능성 | 없음 | 있음 | 보장 조건 내 없음 |
| 구현 복잡도 | 낮음 | 중간 | 높음 |
| 주요 고려 사항 | 데이터 유실 허용 여부 | 중복 제거 및 멱등성 | 트랜잭션 및 상태 관리 |

Kafka 또는 Spark를 사용한다는 이유만으로
전체 데이터 파이프라인의 Exactly-once가 보장되지는 않는다.

End-to-end Exactly-once를 구현하기 위해서는
원천 시스템, 처리 엔진 및 목적지 저장소의
처리 보장 범위를 함께 고려해야 한다.

### 11.6 Deduplication과 Idempotency

| 개념 | 설명 |
|---|---|
| Deduplication | 동일한 이벤트 또는 레코드의 중복 제거 |
| Idempotency | 동일한 작업을 반복해도 최종 결과가 동일한 성질 |

At-least-once 방식에서는 장애 복구 과정에서
동일한 데이터가 재처리될 수 있다.

이때 고유 이벤트 ID 기반 중복 제거 및
멱등적인 적재 방식을 활용할 수 있다.

---

## 12. Batch / Streaming 관련 기술

### 12.1 Batch Pipeline

```mermaid
flowchart TD
    A["Database / CSV / API"]
    B["Apache Spark"]
    C["PostgreSQL / Data Warehouse"]
    D["BI Dashboard"]

    A --> B --> C --> D

    E["Apache Airflow"]

    E -.->|Scheduling| B
    E -.->|Validation| C
```

| 기술 | 역할 |
|---|---|
| Database / CSV / API | 원천 데이터 제공 |
| Apache Spark | 배치 데이터 변환 및 집계 |
| PostgreSQL / DW | 처리 결과 적재 |
| Apache Airflow | 작업 일정 및 의존성 관리 |
| BI Dashboard | 분석 결과 제공 |

Airflow는 배치 작업을 정해진 시점에 실행하고
작업 상태 및 실패 여부를 관리한다.

### 12.2 Streaming Pipeline

```mermaid
flowchart TD
    A["Python Producer / IoT Sensor"]
    B["Apache Kafka"]
    C["Spark Structured Streaming"]
    D["Delta Lake / PostgreSQL"]
    E["Dashboard / Alert"]

    A --> B --> C --> D --> E

    F["Checkpoint Storage"]
    C <--> F
```

| 기술 | 역할 |
|---|---|
| Python Producer | 이벤트 생성 및 발행 |
| Apache Kafka | 이벤트 수집, 전달 및 보관 |
| Kafka Consumer | Kafka 이벤트 읽기 |
| Spark Structured Streaming | 스트리밍 데이터 변환 및 집계 |
| Checkpoint Storage | 작업 진행 상태 및 복구 정보 관리 |
| Delta Lake / PostgreSQL | 처리 결과 적재 |
| Dashboard / Alert | 실시간 모니터링 및 경보 |

### 12.3 Kafka vs Spark Structured Streaming vs Airflow

| 구분 | Kafka | Spark Structured Streaming | Airflow |
|---|---|---|---|
| 분류 | Event Streaming Platform | Stream Processing Engine | Workflow Orchestrator |
| 주요 역할 | 이벤트 전달 및 보관 | 데이터 변환 및 집계 | 작업 실행 및 의존성 관리 |
| 주요 개념 | Topic, Partition, Offset | Window, State, Watermark | DAG, Task, Scheduling |
| 장애 대응 | Replication, Offset 등 | Checkpoint, State Recovery | Retry, Backfill |
| 처리 대상 | 이벤트 | 데이터 | 작업 |

세 기술은 서로 다른 역할을 수행한다.

Airflow는 스트리밍 작업의 시작이나 운영 관련 작업을
관리할 수 있지만 지속적인 이벤트 자체를 처리하는
스트리밍 엔진은 아니다.

---

## 13. 기존 프로젝트와의 연결

### 13.1 Azure 기반 실시간 EV 배터리 이상 탐지 시스템

```mermaid
flowchart TD
    A["Battery Data Simulator"]
    B["Azure IoT Hub"]
    C["Azure Stream Analytics"]
    D["Azure SQL Database"]
    E["Azure Functions API"]
    F["Dashboard / Alert"]

    A --> B --> C --> D --> E --> F
```

| 기존 기술 및 처리 방식 | 관련 개념 |
|---|---|
| Simulator의 지속적인 데이터 생성 | Unbounded Data |
| Azure IoT Hub | Event Ingestion |
| Azure Stream Analytics | Stream Processing |
| 300초 단위 데이터 집계 | Time-based Windowing |
| Azure SQL Database | Data Loading |
| Dashboard 및 Slack 알림 | Data Serving |

300초 단위로 데이터를 집계한다는 이유만으로
Batch Processing이라고 분류할 수는 없다.

지속적으로 유입되는 스트리밍 데이터를
일정한 시간 범위로 집계하는 방식일 수 있다.

### 13.2 Azure 기반 실시간 디지털 트윈 주식 거래 샌드박스

```mermaid
flowchart TD
    A["Trading Agent / Matching Engine"]
    B["Azure Event Hubs"]
    C["Azure Stream Analytics"]
    D["Azure SQL Database"]
    E["Azure Databricks"]
    F["Analysis / Report"]

    A --> B --> C --> D --> E --> F
```

| 기존 처리 과정 | 관련 개념 |
|---|---|
| 거래 에이전트의 주문 발생 | Event Source |
| Azure Event Hubs | Event Streaming |
| Azure Stream Analytics | Stream Processing |
| Azure SQL Database | Data Loading |
| Databricks 60초 주기 분석 | Periodic Processing |
| 자동 보고서 생성 | Data Serving |

60초마다 Databricks 코드를 반복 실행하는 방식과
Spark Structured Streaming의 Micro-batch 방식은
구현 구조에 차이가 있다.

실제 스트리밍 API 사용 여부와 실행 구조를 확인하지 않고
Micro-batch를 사용했다고 단정할 수 없다.

### 13.3 Edge–Cloud 기반 굴착 공사현장 이상징후 감지 및 다현장 안전관리 플랫폼

```mermaid
flowchart TD
    A["Raspberry Pi / MPU6050"]
    B["Azure IoT Hub"]
    C["Azure Functions"]
    D["Azure Data Explorer"]
    E["Azure Digital Twins"]
    F["Azure SQL Database"]
    G["Backend API / Dashboard"]

    A --> B --> C

    C --> D
    C --> E
    C --> F

    D --> G
    E --> G
    F --> G
```

| 기존 기술 및 데이터 | 관련 개념 |
|---|---|
| Raspberry Pi Sensor | Event Source |
| measuredAt | Event Time |
| Azure IoT Hub | Event Ingestion |
| Azure Functions | Event-driven Processing |
| 중복 해시 검증 | Deduplication |
| Azure Data Explorer | Time-series Data Storage |
| Azure Digital Twins | State Management |
| 이상징후 경보 | Event-driven Alerting |

---

## 14. 향후 오픈소스 실습 방향

### 14.1 Batch ETL

```mermaid
flowchart TD
    A["CSV / REST API"]
    B["Python Extract"]
    C["PySpark Transform"]
    D["PostgreSQL Load"]
    E["Data Validation"]

    A --> B --> C --> D --> E

    F["Apache Airflow"]

    F -.-> B
    F -.-> C
    F -.-> D
    F -.-> E
```

실습 목표:

- PySpark 기반 배치 데이터 처리
- PostgreSQL 데이터 적재
- Airflow DAG 작성
- 작업 의존성 설정
- Scheduling 및 Retry 설정
- Backfill을 통한 과거 데이터 재처리
- 중복 적재 방지 및 데이터 검증

### 14.2 Streaming ETL

```mermaid
flowchart TD
    A["Python Producer"]
    B["Kafka Topic"]
    C["Spark Structured Streaming"]
    D["Window Aggregation"]
    E["Delta Lake / PostgreSQL"]
    F["Dashboard / Alert"]

    A --> B --> C --> D --> E --> F

    G["Checkpoint Storage"]
    C <--> G
```

실습 목표:

- Kafka Topic 생성
- Producer 및 Consumer 구현
- Spark Structured Streaming 연동
- Micro-batch 실행 간격 설정
- Event Time 기반 Window 집계
- Watermark를 활용한 지연 데이터 처리
- Checkpoint 기반 장애 복구
- 중복 데이터 처리 및 멱등성 검증

---

## 15. Interview Questions

<details>
<summary>Q1. Batch Processing과 Stream Processing의 차이는 무엇인가?</summary>

Batch Processing은 일정량의 데이터를 모아 처리하는 방식이다.

Stream Processing은 지속적으로 유입되는 데이터를
연속적으로 처리하는 방식이다.

</details>

<details>
<summary>Q2. Bounded Data와 Unbounded Data의 차이는 무엇인가?</summary>

Bounded Data는 시작과 끝이 정해져 있으며
처리 대상 데이터의 범위가 유한하다.

Unbounded Data는 끝이 정해져 있지 않고
지속적으로 발생하는 데이터이다.

</details>

<details>
<summary>Q3. Micro-batch란 무엇인가?</summary>

스트리밍 데이터를 작은 배치 단위로 나누어
짧은 간격으로 처리하는 방식이다.

처리 효율과 데이터 반영 지연 시간 사이의
균형을 확보하기 위해 사용할 수 있다.

</details>

<details>
<summary>Q4. Micro-batch와 Window의 차이는 무엇인가?</summary>

Micro-batch는 처리 엔진의 실행 단위에 관한 개념이다.

Window는 데이터를 함께 집계하는 시간 또는 이벤트 범위에
관한 개념이다.

</details>

<details>
<summary>Q5. Tumbling Window와 Sliding Window의 차이는 무엇인가?</summary>

Tumbling Window는 서로 겹치지 않는 고정 크기의 시간 구간이다.

Sliding Window는 일정한 이동 간격에 따라 Window를 이동시키며
Window 크기가 이동 간격보다 크면 시간 구간이 중첩된다.

</details>

<details>
<summary>Q6. Event Time과 Processing Time의 차이는 무엇인가?</summary>

Event Time은 데이터가 실제 발생한 시간이다.

Processing Time은 처리 엔진이 데이터를 처리하는 시간이다.

네트워크 지연 등의 이유로 두 시간에 차이가 발생할 수 있다.

</details>

<details>
<summary>Q7. Watermark가 필요한 이유는 무엇인가?</summary>

스트리밍 환경에서 늦게 도착하는 데이터를 처리할 기준을 관리하고
집계 결과 확정 및 오래된 상태 정리에 활용하기 위해 필요하다.

</details>

<details>
<summary>Q8. Stateless와 Stateful Processing의 차이는 무엇인가?</summary>

Stateless Processing은 이전 데이터의 처리 상태를
유지하지 않아도 되는 처리 방식이다.

Stateful Processing은 이전 데이터의 처리 결과 또는 상태를
유지하면서 새로운 데이터를 처리하는 방식이다.

</details>

<details>
<summary>Q9. Checkpoint란 무엇인가?</summary>

데이터 처리 작업의 진행 위치 및 필요한 상태를 저장하여
장애 발생 시 해당 정보를 기반으로 복구할 수 있도록 하는 기능이다.

</details>

<details>
<summary>Q10. At-most-once와 At-least-once의 차이는 무엇인가?</summary>

At-most-once는 데이터가 최대 한 번 처리되므로
중복 처리는 방지하지만 데이터가 유실될 수 있다.

At-least-once는 데이터가 최소 한 번 처리되도록 보장하지만
재처리 과정에서 중복이 발생할 수 있다.

</details>

<details>
<summary>Q11. Exactly-once는 실제 데이터가 한 번만 처리된다는 의미인가?</summary>

반드시 실제 작업이 한 번만 실행된다는 의미는 아니다.

내부적으로 작업이 재실행되더라도 정의된 보장 범위에서
최종 결과에 데이터가 정확히 한 번 반영되도록 하는 방식이다.

</details>

<details>
<summary>Q12. Kafka와 Spark Structured Streaming의 차이는 무엇인가?</summary>

Kafka는 이벤트의 전달 및 보관을 담당하는
이벤트 스트리밍 플랫폼이다.

Spark Structured Streaming은 스트리밍 데이터를 읽고
변환 및 집계하는 데이터 처리 엔진이다.

</details>

<details>
<summary>Q13. Airflow를 실시간 스트리밍 처리 엔진으로 사용할 수 있는가?</summary>

Airflow는 유한한 작업의 실행 일정과 의존성을 관리하는
워크플로 오케스트레이션 도구이다.

지속적인 이벤트 자체를 처리하기 위해서는
Spark Structured Streaming이나 Flink 등의
스트리밍 처리 엔진을 사용하는 것이 적합하다.

</details>

<details>
<summary>Q14. 데이터를 5분 단위로 집계하면 Batch Processing인가?</summary>

반드시 그렇지는 않다.

지속적으로 유입되는 데이터를 5분 Window 단위로
집계하는 스트리밍 처리 방식일 수도 있다.

처리 방식의 구분은 집계 시간뿐만 아니라
데이터의 유입 및 실행 구조를 함께 고려해야 한다.

</details>

---

## 16. 핵심 키워드

`Batch Processing` `Stream Processing`
`Bounded Data` `Unbounded Data`
`Micro-batch` `Window`
`Tumbling Window` `Sliding Window` `Session Window`
`Event Time` `Ingestion Time` `Processing Time`
`Out-of-order Event` `Late Arrival` `Watermark`
`Stateless` `Stateful` `State Store`
`Checkpoint` `Fault Tolerance`
`At-most-once` `At-least-once` `Exactly-once`
`Deduplication` `Idempotency`
`Apache Kafka` `Spark Structured Streaming`

---

## 17. References

- [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [Apache Spark Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Apache Flink Documentation](https://flink.apache.org/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
