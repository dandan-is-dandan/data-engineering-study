# 01. Data Engineering

## 1. 데이터 엔지니어링의 정의

데이터 엔지니어링(Data Engineering)은 다양한 출처에서 발생하는 데이터를
수집, 저장, 처리하고 안정적으로 활용할 수 있도록 데이터 시스템을
설계, 구축 및 운영하는 분야이다.

### 핵심 목적

- 다양한 출처의 데이터 수집 및 통합
- 데이터 품질 및 일관성 확보
- 대용량 데이터의 효율적인 처리
- 데이터 파이프라인 자동화
- 안정적인 데이터 제공 및 시스템 운영

### 전체 구조

```mermaid
flowchart TD
    A[Database] --> E[Data Ingestion]
    B[API] --> E
    C[IoT Sensor] --> E
    D[Service Log] --> E

    subgraph DE[Data Engineering]
        E --> F[Data Storage]
        F --> G[Data Processing]
        G --> H[Data Serving]
    end

    H --> I[Data Analytics]
    H --> J[AI / ML]
    H --> K[Application / Dashboard]
```

위 구조는 대표적인 데이터 흐름이며 실제 시스템에서는
저장과 처리의 순서가 달라질 수 있다.

---

## 2. 데이터 엔지니어링의 필요성

| 문제 | 해결 방법 |
|---|---|
| 여러 시스템에 분산된 데이터 | 데이터 수집 및 통합 |
| 서로 다른 데이터 형식 | 스키마 및 형식 표준화 |
| 결측치 및 중복 데이터 | 데이터 정제 및 품질 검증 |
| 대용량 데이터 처리 | 분산 저장 및 분산 처리 |
| 지속적으로 발생하는 데이터 | 스트리밍 파이프라인 구축 |
| 반복적인 데이터 처리 작업 | 스케줄링 및 자동화 |
| 데이터 처리 중 발생하는 장애 | 모니터링 및 실패 복구 |
| 데이터 접근 및 보안 문제 | 권한 관리 및 거버넌스 |

데이터 엔지니어링의 핵심 목적은 신뢰할 수 있는 데이터를
필요한 시점에 안정적으로 제공하는 것이다.

---

## 3. 데이터 엔지니어의 주요 업무

| 업무 | 설명 | 관련 기술 |
|---|---|---|
| Data Ingestion | 원천 시스템에서 데이터 수집 | Kafka, Event Hubs |
| Data Storage | 데이터 저장 및 관리 | HDFS, PostgreSQL, S3 |
| Data Processing | 데이터 정제, 변환, 집계 | Spark, PySpark, SQL |
| Data Modeling | 데이터 저장 및 분석 구조 설계 | DW, DM, Star Schema |
| Data Orchestration | 작업 일정 및 의존성 관리 | Airflow, Databricks Jobs |
| Data Serving | 처리된 데이터를 사용자 및 서비스에 제공 | API, SQL, DW |
| Data Operations | 데이터 시스템의 운영 및 장애 대응 | Linux, Docker, Kubernetes, CI/CD |

### Data Ingestion

API, Database, IoT Sensor, Service Log 등 다양한 원천 시스템에서
데이터를 수집하는 과정이다.

### Data Storage

수집된 데이터를 사용 목적과 데이터 특성에 적합한 저장소에
저장하고 관리하는 과정이다.

### Data Processing

결측치 처리, 중복 제거, 형식 변환, 데이터 결합 및 집계 등을 통해
원천 데이터를 활용 가능한 형태로 가공하는 과정이다.

### Data Modeling

데이터를 효율적으로 저장하고 조회할 수 있도록
테이블 구조, 데이터 관계 및 스키마를 설계하는 과정이다.

### Data Orchestration

데이터 처리 작업의 실행 순서, 일정, 의존성 및 실패 복구를
관리하는 과정이다.

### Data Serving

처리된 데이터를 분석가, AI 모델 및 애플리케이션이
사용할 수 있도록 제공하는 과정이다.

### Data Operations

데이터 시스템의 상태를 모니터링하고 장애 대응,
성능 최적화, 보안 및 배포 등을 관리하는 과정이다.

---

## 4. 데이터 관련 직무 비교

| 직무 | 주요 역할 | 주요 결과물 |
|---|---|---|
| Data Engineer (DE) | 데이터 수집, 처리, 저장 시스템 구축 및 운영 | 데이터 파이프라인, 데이터 플랫폼 |
| Data Analyst (DA) | 데이터 분석 및 비즈니스 문제 해결 | 분석 보고서, 대시보드 |
| Data Scientist (DS) | 통계 및 머신러닝 기반 분석과 예측 | 예측 모델, 분석 결과 |
| ML Engineer (MLE) | 머신러닝 모델 배포 및 운영 | 모델 API, 학습 및 추론 파이프라인 |
| Analytics Engineer (AE) | 분석 목적의 데이터 변환 및 모델링 | 분석용 테이블, 데이터 모델 |

### 직무 간 관계

```mermaid
flowchart TD
    A[Raw Data] --> B[Data Engineer]
    B --> C[Processed Data]

    C --> D[Data Analyst]
    C --> E[Data Scientist]
    C --> F[Analytics Engineer]

    F --> G[Analytics-ready Data]
    G --> D

    E --> H[ML Model]
    H --> I[ML Engineer]

    D --> J[Business Insights]
    I --> K[ML Service]
```

실제 기업에서는 직무 간 업무 범위가 중첩될 수 있으며
조직의 규모 및 서비스 특성에 따라 역할이 달라질 수 있다.

---

## 5. 데이터 엔지니어링의 핵심 품질 요소

| 개념 | 정의 |
|---|---|
| Data Quality | 데이터의 정확성, 완전성 및 일관성 |
| Reliability | 시스템이 요구된 기능을 안정적으로 수행하는 능력 |
| Scalability | 데이터 및 작업량 증가에 대응할 수 있는 확장성 |
| Availability | 필요한 시점에 시스템을 사용할 수 있는 가용성 |
| Latency | 데이터 입력부터 처리 결과가 제공되기까지의 지연 시간 |
| Throughput | 단위 시간당 처리 가능한 데이터의 양 |
| Idempotency | 동일한 작업을 반복해도 최종 결과가 동일한 성질 |
| Data Governance | 데이터 품질, 보안, 접근 권한 및 관리 정책 체계 |
| Data Lineage | 데이터의 출처, 이동 및 변환 이력 |

### 5.1 Latency vs Throughput

| 구분 | Latency | Throughput |
|---|---|---|
| 의미 | 지연 시간 | 처리량 |
| 측정 대상 | 개별 요청 또는 데이터의 처리 시간 | 일정 시간 동안 처리한 데이터 양 |
| 측정 단위 | ms, sec | records/sec, MB/sec |
| 예시 | 센서 데이터 처리에 0.5초 소요 | 초당 10,000건 처리 |

- Latency가 낮을수록 개별 데이터의 처리 지연이 짧다.
- Throughput이 높을수록 단위 시간당 많은 데이터를 처리할 수 있다.
- 두 지표는 독립적인 성능 지표이며 시스템의 목적에 따라 최적화 방향이 달라진다.

### 5.2 Idempotency

멱등성은 동일한 작업을 여러 번 실행하더라도
최종 시스템 상태가 동일하게 유지되는 성질이다.

데이터 파이프라인에서 작업 실패 후 재실행할 때
중복 적재나 데이터 불일치를 방지하기 위해 필요하다.

예시:

- 동일한 주문 데이터를 반복 적재하는 경우
- 단순 INSERT 방식: 중복 데이터 발생 가능
- 고유 키 기반 UPSERT 방식: 동일한 입력에 대해 동일한 결과 유지

단, UPSERT 역시 누적 계산 여부와 갱신 로직에 따라
멱등성이 보장되지 않을 수 있으므로 별도의 설계가 필요하다.

---

## 6. 기존 프로젝트와의 연결

### Azure 기반 실시간 EV 배터리 이상 탐지 시스템

| 사용 기술 | 데이터 엔지니어링 역할 |
|---|---|
| BMW Battery Dataset / Simulator | Data Source |
| Azure IoT Hub | Data Ingestion |
| Azure Stream Analytics | Stream Processing |
| Azure SQL Database | Data Storage |
| SQL Schema | Data Modeling |
| Azure Functions API | Data Serving |
| HTML Dashboard | Data Visualization |
| Slack | Alerting |
| 자동 보고서 생성 | Automation |
| Azure Blob Storage | Object Storage |

### Architecture

```mermaid
flowchart TD
    A[Battery Data Simulator]
    B[Azure IoT Hub]
    C[Azure Stream Analytics]
    D[Azure SQL Database]
    E[Azure Functions API]
    F[HTML Dashboard]
    G[Slack Alert]
    H[Report Generation]
    I[Azure Blob Storage]

    A --> B --> C --> D --> E
    E --> F
    E --> G
    E --> H --> I
```

### 오픈소스 기술과의 관계

| 기존 기술 | 관련 오픈소스 기술 | 공통 역할 |
|---|---|---|
| Azure IoT Hub / Event Hubs | Apache Kafka | 이벤트 수집 및 전달 |
| Azure Stream Analytics | Spark Structured Streaming | 스트리밍 데이터 처리 |
| Azure SQL Database | PostgreSQL | 관계형 데이터 저장 |
| Azure Blob Storage | HDFS / MinIO | 데이터 저장 |
| Databricks Jobs | Apache Airflow | 작업 실행 및 관리 |
| Azure DevOps | GitHub Actions / Jenkins | CI/CD |

각 기술은 일부 역할이 유사하지만 내부 구조와 기능 및
운영 방식이 동일한 것은 아니다.

---

## 7. Interview Questions

<details>
<summary>Q1. 데이터 엔지니어링이란 무엇인가?</summary>

다양한 출처의 데이터를 수집, 저장, 처리하고 안정적으로 활용할 수 있도록
데이터 시스템을 설계, 구축 및 운영하는 분야이다.

</details>

<details>
<summary>Q2. Data Engineer와 Data Analyst의 차이는 무엇인가?</summary>

Data Engineer는 데이터를 활용할 수 있는 시스템을 구축하고 운영한다.
Data Analyst는 제공된 데이터를 분석하여 비즈니스 문제를 해결한다.

</details>

<details>
<summary>Q3. Data Ingestion과 Data Processing의 차이는 무엇인가?</summary>

Data Ingestion은 원천 시스템으로부터 데이터를 가져오는 과정이며
Data Processing은 수집된 데이터를 정제, 변환 및 가공하는 과정이다.

</details>

<details>
<summary>Q4. Latency와 Throughput의 차이는 무엇인가?</summary>

Latency는 개별 데이터의 처리에 걸리는 지연 시간이며
Throughput은 단위 시간당 처리할 수 있는 데이터의 양이다.

</details>

<details>
<summary>Q5. 데이터 파이프라인에서 멱등성이 필요한 이유는 무엇인가?</summary>

작업 실패 후 재실행하거나 동일한 데이터가 반복적으로 입력되는 경우에도
중복 적재 및 데이터 불일치가 발생하지 않도록 하기 위해 필요하다.

</details>

<details>
<summary>Q6. Data Processing과 Data Orchestration의 차이는 무엇인가?</summary>

Data Processing은 실제 데이터의 변환 및 연산을 수행하는 과정이며
Data Orchestration은 이러한 작업의 실행 일정, 순서 및 의존성을 관리하는 과정이다.

</details>

---

## 8. 핵심 키워드

`Data Engineering` `Data Ingestion` `Data Storage`
`Data Processing` `Data Modeling` `Data Orchestration`
`Data Serving` `Data Operations` `Data Quality`
`Reliability` `Scalability` `Availability`
`Latency` `Throughput` `Idempotency` `Data Governance`
`Data Lineage`

---

## 9. References

- [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [Microsoft Learn](https://learn.microsoft.com/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
