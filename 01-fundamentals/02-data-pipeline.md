# 02. Data Pipeline

## 1. 데이터 파이프라인의 정의

데이터 파이프라인(Data Pipeline)은 원천 시스템에서 발생한 데이터를
수집, 저장, 처리 및 적재하여 최종 사용자나 서비스가 활용할 수 있도록
제공하는 일련의 데이터 흐름이다.

특정 기술이나 프로그램을 의미하는 것이 아니라
데이터가 이동하고 가공되는 전체 과정을 의미한다.

### 기본 아키텍처

```mermaid
flowchart TD
    A["Data Source<br/>Database, API, IoT, Log"]
    B["Data Ingestion<br/>데이터 수집"]
    C["Data Storage<br/>원천 데이터 저장"]
    D["Data Processing<br/>데이터 정제 및 변환"]
    E["Data Loading<br/>처리 데이터 적재"]
    F["Data Serving<br/>데이터 제공"]

    A --> B --> C --> D --> E --> F
```

실제 파이프라인에서는 데이터의 특성과 사용 목적에 따라
저장 및 처리 순서가 달라질 수 있다.

---

## 2. 데이터 파이프라인의 구성 요소

### 2.1 Data Source

데이터가 최초로 발생하거나 기존에 저장되어 있는 원천 시스템이다.

| 데이터 원천 | 데이터 예시 |
|---|---|
| RDBMS | 고객 정보, 주문 내역 |
| API | 주식 가격, 기상 정보 |
| IoT Sensor | 온도, 진동, 배터리 전압 |
| Service Log | 접속 기록, 오류 기록 |
| File | CSV, JSON, Excel |
| Web | 상품 정보, 게시글 |

원천 시스템마다 데이터 형식, 발생 주기 및 접근 방식이 다르므로
이를 고려하여 데이터 수집 시스템을 설계해야 한다.

### 2.2 Data Ingestion

원천 시스템으로부터 데이터를 가져오는 과정이다.

대표적인 데이터 수집 방식에는 Push와 Pull이 있다.

#### Push

원천 시스템이 데이터 발생 시 수집 시스템으로 데이터를 전달하는 방식이다.

```mermaid
flowchart LR
    A["Source System"] -->|데이터 전송| B["Ingestion System"]
```

- IoT 센서 데이터 전송
- Webhook 이벤트 전달
- Kafka Producer의 이벤트 발행

#### Pull

수집 시스템이 원천 시스템에 데이터를 요청하여 가져오는 방식이다.

```mermaid
flowchart LR
    A["Ingestion System"] -->|데이터 요청| B["Source System"]
    B -->|데이터 반환| A
```

- REST API 주기적 호출
- 데이터베이스 조회
- Kafka Consumer의 데이터 조회

#### Push vs Pull

| 구분 | Push | Pull |
|---|---|---|
| 데이터 전송 주체 | 원천 시스템 | 수집 시스템 |
| 실행 시점 | 이벤트 발생 시 등 | 요청 발생 시 |
| 주요 특징 | 이벤트 기반 전달 | 수집 주기 및 요청 제어 |
| 사용 사례 | IoT, Webhook | API Polling, DB 조회 |

관련 기술: Kafka, Kafka Connect, Azure Event Hubs, Azure IoT Hub, Airbyte

Kafka는 Producer가 Broker에 데이터를 Push하고
Consumer가 Broker로부터 데이터를 Pull하는 구조를 사용한다.

### 2.3 Data Storage

수집한 데이터를 사용 목적과 특성에 적합한 저장소에
보관하고 관리하는 과정이다.

| 기술 | 분류 | 주요 사용 목적 |
|---|---|---|
| MySQL | RDBMS | 관계형 데이터 저장 |
| PostgreSQL | RDBMS | 관계형 데이터 저장 및 조회 |
| MongoDB | NoSQL | 문서 형태의 데이터 저장 |
| HDFS | Distributed File System | 대용량 파일 분산 저장 |
| Amazon S3 | Object Storage | 대규모 객체 저장 |
| Azure Blob Storage | Object Storage | 클라우드 객체 저장 |
| Redis | In-memory Data Store | 빠른 데이터 조회 및 캐싱 |
| Delta Lake | Table Format / Storage Layer | 데이터 레이크의 테이블 및 트랜잭션 관리 |

데이터의 구조, 데이터 규모, 조회 패턴 및 사용 목적에 따라
적절한 저장 기술을 선택해야 한다.

### 2.4 Data Processing

수집한 데이터를 활용 가능한 형태로 정제하고 변환하는 과정이다.

주요 작업:

- 결측치 처리
- 중복 데이터 제거
- 데이터 타입 및 형식 변환
- 데이터 필터링
- 데이터 결합 및 집계
- 파생 변수 생성
- 데이터 품질 검증

#### 처리 예시

Raw Data

| order_id | product | quantity | price |
|---|---|---:|---:|
| 001 | Keyboard | 2 | 30000 |
| 001 | Keyboard | 2 | 30000 |
| 002 | Mouse | 1 | 20000 |
| 003 | Monitor | NULL | 150000 |

Processing

1. 동일한 주문 레코드 제거
2. 수량이 누락된 데이터 제외
3. quantity × price를 통해 sales 컬럼 생성

Processed Data

| order_id | product | quantity | price | sales |
|---|---|---:|---:|---:|
| 001 | Keyboard | 2 | 30000 | 60000 |
| 002 | Mouse | 1 | 20000 | 20000 |

실제 데이터에서는 업무 기준에 따라 중복 판단 키와
결측치 처리 정책을 설정해야 한다.

#### 주요 데이터 처리 기술

| 기술 | 특징 및 사용 목적 |
|---|---|
| Pandas | 단일 머신 중심의 데이터 처리 |
| SQL | 데이터베이스 내부 데이터 조회 및 변환 |
| Apache Spark | 대규모 분산 데이터 처리 |
| Apache Flink | 스트리밍 및 배치 데이터 처리 |
| Azure Stream Analytics | Azure 기반 스트리밍 데이터 처리 |
| dbt | SQL 중심의 데이터 변환 및 모델링 |

### 2.5 Data Loading

수집하거나 처리한 데이터를 목적지 저장소에 기록하는 과정이다.

대표적인 적재 방식에는 Full Load와 Incremental Load가 있다.

#### Full Load

원천 데이터 전체를 가져와 목적지에 적재하는 방식이다.

```mermaid
flowchart LR
    A["Source<br/>전체 데이터"] -->|Full Load| B["Target<br/>전체 데이터 적재"]
```

- 초기 데이터 적재
- 소규모 데이터 처리
- 전체 데이터 갱신

구현이 상대적으로 간단하지만 데이터 규모가 증가하면
처리 시간과 자원 사용량이 증가할 수 있다.

#### Incremental Load

이전 적재 이후 추가되거나 변경된 데이터를 적재하는 방식이다.

```mermaid
flowchart LR
    A["Source"] --> B["변경 데이터 식별"]
    B -->|Incremental Load| C["Target"]
```

- 대규모 데이터의 주기적 적재
- 변경 데이터 동기화
- 처리 비용 및 시간 절감

변경 데이터 식별과 중복 방지 및 삭제 데이터 처리 등을
추가로 고려해야 한다.

#### Full Load vs Incremental Load

| 구분 | Full Load | Incremental Load |
|---|---|---|
| 적재 범위 | 전체 데이터 | 추가 및 변경 데이터 |
| 처리 시간 | 상대적으로 길 수 있음 | 상대적으로 짧을 수 있음 |
| 자원 사용량 | 상대적으로 많음 | 상대적으로 적음 |
| 구현 난이도 | 낮음 | 높음 |
| 사용 목적 | 초기 적재, 전체 갱신 | 주기적 적재, 변경 데이터 반영 |

### 2.6 Data Serving

처리된 데이터를 최종 사용자나 애플리케이션에서
활용할 수 있도록 제공하는 과정이다.

| 사용자 | 제공 방식 |
|---|---|
| Data Analyst | SQL, 분석용 테이블 |
| Data Scientist | 학습 및 분석 데이터셋 |
| 경영진 | BI Dashboard |
| Application | REST API |
| 운영 담당자 | Monitoring, Alert |

---

## 3. CDC (Change Data Capture)

CDC는 데이터베이스에서 발생한 INSERT, UPDATE, DELETE 등의
변경 사항을 감지하고 다른 시스템으로 전달하는 기술이다.

### 동작 구조

```mermaid
flowchart LR
    A["Source Database"]
    B["CDC<br/>Debezium"]
    C["Kafka"]
    D["Target Database"]

    A -->|변경 사항| B
    B -->|변경 이벤트| C
    C --> D
```

예를 들어 고객의 주소 정보가 변경된 경우
고객 테이블 전체를 다시 적재하는 대신 변경된 정보를 전달한다.

### 주요 특징

- 데이터베이스 변경 사항 추적
- 전체 데이터 재적재 부담 감소
- 지속적인 데이터 동기화
- INSERT, UPDATE, DELETE 이벤트 처리

### 변경 데이터 수집 방식

| 방식 | 설명 |
|---|---|
| Timestamp-based | updated_at 등 수정 시간 기준 조회 |
| Log-based CDC | 데이터베이스 트랜잭션 로그 기반 변경 사항 감지 |
| Trigger-based CDC | 데이터 변경 시 트리거를 통해 변경 정보 기록 |

Timestamp 기반 증분 조회는 단순한 구현이 가능하지만
별도의 삭제 기록이 없으면 DELETE를 감지하기 어렵다.

모든 Incremental Load가 CDC에 해당하는 것은 아니다.

관련 기술: Debezium, Kafka Connect

---

## 4. Data Pipeline vs Workflow

Data Pipeline과 Workflow는 서로 연관되어 있지만
관리 대상과 주요 목적에 차이가 있다.

### Data Pipeline

데이터의 이동 및 처리 흐름에 초점을 둔다.

```mermaid
flowchart LR
    A[CSV] --> B[Apache Spark]
    B --> C[Database]
```

### Workflow

작업의 실행 순서와 일정 및 의존성에 초점을 둔다.

```mermaid
flowchart TD
    A["Scheduled Execution"]
    A --> B["CSV 파일 확인"]
    A --> C["DB 연결 확인"]

    B --> D["Spark Job 실행"]
    C --> D

    D --> E["데이터 적재"]
    E --> F["데이터 품질 검증"]
```

### 비교

| 구분 | Data Pipeline | Workflow |
|---|---|---|
| 관리 대상 | 데이터 | 작업 |
| 주요 목적 | 데이터 이동 및 처리 | 작업 실행 및 의존성 관리 |
| 주요 관심사 | 데이터 형식, 처리량, 저장 위치 | 실행 일정, 성공 여부, 재시도 |
| 관련 기술 | Kafka, Spark, SQL | Airflow, Databricks Jobs |

Apache Spark는 실제 데이터 처리 작업을 수행하며
Apache Airflow는 해당 작업의 실행 일정과 의존성을 관리할 수 있다.

---

## 5. 데이터 파이프라인의 유형

### 5.1 Batch Pipeline

일정량 또는 일정 기간의 데이터를 모아서 처리하는 방식이다.

```mermaid
flowchart LR
    A["Source Data"] --> B["Batch Collection"]
    B --> C["Batch Processing"]
    C --> D["Target Storage"]
```

사용 사례:

- 일별 매출 집계
- 정기 보고서 생성
- 데이터 웨어하우스 갱신
- 대규모 과거 데이터 처리

관련 기술: Spark, SQL, Airflow

### 5.2 Streaming Pipeline

지속적으로 유입되는 데이터를 처리하는 파이프라인이다.

```mermaid
flowchart LR
    A["Event Source"]
    B["Kafka"]
    C["Stream Processing"]
    D["Database"]
    E["Dashboard"]

    A --> B --> C --> D --> E
```

사용 사례:

- 실시간 센서 데이터 처리
- 이상 거래 탐지
- 실시간 서비스 로그 분석
- 실시간 모니터링 및 경보

관련 기술: Kafka, Spark Structured Streaming, Flink

Kafka는 이벤트 스트리밍 플랫폼이며
Spark Structured Streaming과 Flink는 데이터 처리 엔진이다.

### Batch vs Streaming

| 구분 | Batch | Streaming |
|---|---|---|
| 처리 방식 | 일정량의 데이터 일괄 처리 | 지속적으로 유입되는 데이터 처리 |
| 데이터 범위 | Bounded Data 중심 | Unbounded Data 중심 |
| 실행 방식 | 일정 또는 조건에 따른 작업 실행 | 지속적 처리 |
| 지연 시간 | 상대적으로 높음 | 상대적으로 낮음 |
| 운영 복잡도 | 상대적으로 낮음 | 상대적으로 높음 |
| 주요 목적 | 정기 집계 및 대량 처리 | 신속한 데이터 처리 및 대응 |

---

## 6. 데이터 파이프라인 설계 시 고려 사항

| 개념 | 발생 가능한 문제 | 대응 방법 |
|---|---|---|
| Data Quality | 잘못된 데이터 유입 | 스키마 및 데이터 검증 |
| Idempotency | 재실행 시 중복 적재 | 고유 키, 멱등적 UPSERT |
| Fault Tolerance | 서버 또는 작업 장애 | 재시도, 체크포인트, 복구 |
| Scalability | 데이터 처리량 증가 | 분산 처리 및 자원 확장 |
| Monitoring | 장애 발생 여부 확인 불가 | 로그, 메트릭, 알림 |
| Schema Evolution | 원천 데이터 구조 변경 | 스키마 호환성 및 버전 관리 |
| Data Lineage | 데이터 출처 및 이동 이력 불명확 | 데이터 이동 및 변환 이력 관리 |
| Security | 민감 정보 노출 | 접근 권한 및 암호화 |
| Cost Efficiency | 과도한 시스템 운영 비용 | 자원 및 처리 방식 최적화 |

### 6.1 Checkpoint

데이터 처리 작업의 진행 상태를 저장하고
장애 발생 시 저장된 상태를 기반으로 복구할 수 있도록 하는 기능이다.

```mermaid
flowchart LR
    A["Data Processing"] --> B["Checkpoint 저장"]
    B --> C["작업 실행"]
    C --> D["장애 발생"]
    D --> E["Checkpoint 기반 복구"]
    E --> C
```

스트리밍 환경에서는 처리 위치와 상태 등의 정보를
저장하여 작업 재시작 및 복구에 활용한다.

체크포인트만으로 모든 중복 처리나 데이터 유실이
자동으로 방지되는 것은 아니다.

### 6.2 Backfill

과거에 처리하지 못했거나 다시 처리해야 하는 기간의
데이터를 처리하는 작업이다.

예시:

- 12월 1일부터 3일까지 일별 매출 집계 작업 실패
- 실패한 기간에 해당하는 작업을 다시 실행
- 누락된 분석 데이터를 복구

Backfill은 장애 복구뿐만 아니라 새로운 처리 로직을
과거 데이터에 적용하기 위해서도 사용한다.

### 6.3 Schema Evolution

시간이 지나면서 발생하는 데이터 구조의 변경 사항을
관리하고 기존 시스템이 대응할 수 있도록 하는 개념이다.

| 기존 스키마 | 변경된 스키마 |
|---|---|
| order_id | order_id |
| customer_id | customer_id |
| price | price |
| - | discount |

스키마 변경 시 고려 사항:

- 기존 데이터와의 호환성
- 새로운 컬럼의 기본값
- 데이터 타입 변경
- 기존 데이터 처리 로직에 미치는 영향
- 다운스트림 시스템에 미치는 영향

---

## 7. 데이터 파이프라인과 관련 기술

### 전체 기술 아키텍처

```mermaid
flowchart TD
    A["Data Source<br/>API, Database, Sensor"]
    B["Data Ingestion<br/>Kafka, Kafka Connect"]
    C["Data Storage<br/>HDFS, S3, Blob Storage"]
    D["Data Processing<br/>Spark, PySpark, SQL"]
    E["Data Loading<br/>PostgreSQL, DW, DM"]
    F["Data Serving<br/>API, BI, Dashboard"]

    A --> B --> C --> D --> E --> F

    G["Airflow<br/>Workflow Orchestration"]

    G -.-> B
    G -.-> D
    G -.-> E
```

Airflow는 파이프라인의 배치 작업과 실행 의존성을 관리한다.
지속적인 스트리밍 이벤트를 직접 처리하는 엔진은 아니다.

### 기술별 역할

| 기술 | 분류 | 핵심 역할 |
|---|---|---|
| Apache Kafka | Event Streaming Platform | 이벤트 수집, 전달 및 보관 |
| Apache Hadoop | Distributed Computing Framework | 분산 저장 및 처리 환경 |
| HDFS | Distributed File System | 대용량 파일 분산 저장 |
| YARN | Resource Manager | 클러스터 자원 관리 |
| Apache Spark | Processing Engine | 분산 데이터 처리 |
| PySpark | Python API | Python 기반 Spark 개발 |
| Scala | Programming Language | JVM 기반 Spark 개발 |
| Apache Airflow | Workflow Orchestrator | 작업 일정 및 의존성 관리 |
| Linux | Operating System | 프로그램 실행 및 서버 운영 환경 |
| Docker | Container Platform | 애플리케이션 실행 환경 패키징 |
| Kubernetes | Container Orchestrator | 컨테이너 배포 및 운영 관리 |
| DW | Data Warehouse | 전사 분석용 데이터 통합 |
| DM | Data Mart | 특정 목적의 분석용 데이터 구성 |
| CI/CD | Development Practice | 코드 검증 및 배포 자동화 |
| Databricks | Data Platform | 데이터 처리 및 분석 환경 제공 |
| Sqoop | Data Transfer Tool | RDBMS와 Hadoop 간 데이터 전송 |

Sqoop은 은퇴한 Apache 프로젝트로 기존 시스템의
데이터 수집 구조를 이해하기 위한 개념 학습 대상으로 분류한다.

---

## 8. 기존 프로젝트와의 연결

### Azure 기반 실시간 디지털 트윈 주식 거래 샌드박스

기존 프로젝트의 주요 데이터 흐름을
데이터 파이프라인 관점에서 재구성하였다.

```mermaid
flowchart TD
    A["Trading Agent / Matching Engine"]
    B["Azure Event Hubs"]
    C["Azure Stream Analytics"]
    D["Azure SQL Database"]
    E["Azure Databricks"]
    F["Azure Functions"]
    G["Dash / Plotly"]

    A --> B --> C --> D
    D --> E
    E --> F
    F --> G
```

### 기술별 역할

| 사용 기술 | 파이프라인 역할 |
|---|---|
| Trading Agent / Matching Engine | Data Source |
| Azure Event Hubs | Data Ingestion |
| Azure Stream Analytics | Stream Processing |
| Azure SQL Database | Data Storage |
| Azure Databricks | Data Processing / Analytics |
| Azure Functions | Data Serving / Report Generation |
| Dash / Plotly | Data Visualization |

### 오픈소스 기반 재구성 방향

| 기존 기술 | 관련 오픈소스 기술 | 공통 역할 |
|---|---|---|
| Azure Event Hubs | Apache Kafka | 이벤트 수집 및 전달 |
| Azure Stream Analytics | Spark Structured Streaming | 스트리밍 데이터 처리 |
| Azure SQL Database | PostgreSQL | 관계형 데이터 저장 |
| Azure Databricks | Apache Spark / PySpark | 데이터 처리 및 분석 |
| Databricks 반복 실행 작업 | Apache Airflow | 작업 실행 및 관리 |
| Azure 기반 실행 환경 | Linux / Docker | 실행 환경 구성 |

위 기술들은 주요 역할이 유사하지만 내부 구조와
기능 및 운영 방식이 동일한 것은 아니다.

### 향후 실습 방향

- Kafka 기반 거래 이벤트 수집
- PySpark 기반 데이터 정제 및 집계
- Spark Structured Streaming 기반 실시간 데이터 처리
- PostgreSQL 기반 데이터 적재
- Airflow 기반 배치 작업 자동화
- Docker Compose 기반 실행 환경 구축

---

## 9. Interview Questions

<details>
<summary>Q1. 데이터 파이프라인이란 무엇인가?</summary>

원천 시스템에서 데이터를 수집하고 저장, 처리 및 적재하여
최종 사용자나 서비스가 활용할 수 있도록 제공하는 일련의 과정이다.

</details>

<details>
<summary>Q2. Push와 Pull 방식의 차이는 무엇인가?</summary>

Push는 원천 시스템이 수집 시스템으로 데이터를 전달하는 방식이며
Pull은 수집 시스템이 원천 시스템에 데이터를 요청하는 방식이다.

</details>

<details>
<summary>Q3. Full Load와 Incremental Load의 차이는 무엇인가?</summary>

Full Load는 원천 데이터 전체를 적재하는 방식이며
Incremental Load는 이전 적재 이후 추가되거나 변경된 데이터를
적재하는 방식이다.

</details>

<details>
<summary>Q4. CDC란 무엇인가?</summary>

데이터베이스에서 발생한 INSERT, UPDATE, DELETE 등의
변경 사항을 감지하고 다른 시스템으로 전달하는 기술이다.

</details>

<details>
<summary>Q5. Data Pipeline과 Workflow의 차이는 무엇인가?</summary>

Data Pipeline은 데이터의 이동 및 처리 흐름에 초점을 두며
Workflow는 작업의 실행 순서, 일정 및 의존성 관리에 초점을 둔다.

</details>

<details>
<summary>Q6. Kafka, Spark, Airflow의 역할은 어떻게 다른가?</summary>

Kafka는 이벤트 전달 및 보관을 담당하고
Spark는 실제 데이터 연산 및 처리를 담당하며
Airflow는 작업 실행 일정과 의존성을 관리한다.

</details>

<details>
<summary>Q7. Checkpoint와 Backfill의 차이는 무엇인가?</summary>

Checkpoint는 작업의 진행 상태를 저장하여 장애 복구에 활용하는 기능이며
Backfill은 과거 기간에 해당하는 데이터를 처리하거나 재처리하는 작업이다.

</details>

<details>
<summary>Q8. Schema Evolution이란 무엇인가?</summary>

시간이 지나면서 변경되는 데이터 구조를 관리하고
기존 데이터 및 시스템과의 호환성을 고려하여
변경 사항에 대응하는 개념이다.

</details>

<details>
<summary>Q9. 데이터 파이프라인에서 멱등성이 필요한 이유는 무엇인가?</summary>

동일한 작업이 반복 실행되더라도 중복 적재나 데이터 불일치가
발생하지 않도록 최종 결과의 일관성을 유지하기 위해 필요하다.

</details>

<details>
<summary>Q10. 증분 적재에서 고려해야 하는 문제는 무엇인가?</summary>

변경 데이터 식별, 중복 데이터 방지, 삭제 데이터 반영,
마지막 처리 위치 관리 및 장애 발생 시 재처리 등을 고려해야 한다.

</details>

---

## 10. 핵심 키워드

`Data Pipeline` `Data Source` `Data Ingestion`
`Push` `Pull` `Data Storage` `Data Processing`
`Data Loading` `Data Serving` `Full Load`
`Incremental Load` `CDC` `Workflow` `Batch`
`Streaming` `Checkpoint` `Backfill`
`Schema Evolution` `Idempotency` `Fault Tolerance`
`Monitoring` `Data Lineage`

---

## 11. References

- [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Debezium Documentation](https://debezium.io/documentation/)
- [Microsoft Azure Architecture Center](https://learn.microsoft.com/en-us/azure/architecture/)
