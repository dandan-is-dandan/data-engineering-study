# 03. ETL / ELT

## 1. ETL과 ELT의 정의

ETL과 ELT는 원천 시스템으로부터 데이터를 추출하고 변환하여
목적지 저장소에 적재하는 데이터 처리 방식이다.

두 방식 모두 Extract, Transform, Load 단계로 구성되며
데이터를 변환하는 시점과 위치에 차이가 있다.

| 단계 | 의미 | 주요 작업 |
|---|---|---|
| Extract (E) | 데이터 추출 | API 호출, DB 조회, 파일 읽기 |
| Transform (T) | 데이터 변환 | 정제, 표준화, 결합, 집계 |
| Load (L) | 데이터 적재 | Database, DW, Data Lake 등에 저장 |

### ETL vs ELT

```mermaid
flowchart TD
    subgraph ETL["ETL"]
        A1[Extract] --> B1[Transform]
        B1 --> C1[Load]
    end

    subgraph ELT["ELT"]
        A2[Extract] --> B2[Load]
        B2 --> C2[Transform]
    end
```

- ETL: 데이터를 변환한 후 목적지에 적재
- ELT: 데이터를 목적지에 먼저 적재한 후 변환

---

## 2. Extract (데이터 추출)

원천 시스템에서 필요한 데이터를 가져오는 과정이다.

### 2.1 데이터 원천별 추출 방식

| 데이터 원천 | 추출 방법 | 관련 기술 |
|---|---|---|
| RDBMS | SQL 조회 | JDBC, SQLAlchemy |
| External API | HTTP 요청 | Python requests |
| File | CSV, JSON, Excel 읽기 | Pandas, PySpark |
| IoT Sensor | 이벤트 수신 | IoT Hub, Kafka |
| Service Log | 로그 수집 | Kafka, Fluent Bit |
| Database Change | 변경 사항 감지 | CDC, Debezium |

### 2.2 Full Extraction vs Incremental Extraction

| 구분 | Full Extraction | Incremental Extraction |
|---|---|---|
| 추출 범위 | 전체 데이터 | 신규 및 변경 데이터 |
| 주요 목적 | 초기 데이터 수집 | 주기적인 데이터 갱신 |
| 처리 비용 | 상대적으로 높음 | 상대적으로 낮음 |
| 구현 난이도 | 낮음 | 높음 |
| 고려 사항 | 원천 시스템의 부하 | 변경 사항 추적 및 누락 방지 |

#### Full Extraction

```sql
SELECT *
FROM orders;
```

#### Incremental Extraction

```sql
SELECT *
FROM orders
WHERE updated_at > :last_extracted_at;
```

last_extracted_at은 마지막으로 정상 추출한 시점을 의미한다.

실제 운영 환경에서는 동일한 타임스탬프를 가진 데이터,
지연 반영된 데이터 및 삭제된 데이터의 누락을 방지하기 위해
추가적인 추출 기준과 중복 방지 로직이 필요하다.

---

## 3. Transform (데이터 변환)

추출한 데이터를 분석 및 서비스에 활용할 수 있는 형태로
정제하고 가공하는 과정이다.

### 3.1 주요 변환 작업

| 작업 | 설명 | 예시 |
|---|---|---|
| Cleaning | 데이터 정제 | 결측치 및 중복 제거 |
| Standardization | 데이터 표준화 | 날짜 형식 및 단위 통일 |
| Filtering | 데이터 필터링 | 잘못된 데이터 제외 |
| Type Casting | 데이터 타입 변환 | String → Integer |
| Join | 데이터 결합 | 고객 및 주문 테이블 결합 |
| Aggregation | 데이터 집계 | 일별 매출 합계 |
| Enrichment | 데이터 보강 | 외부 데이터 추가 |
| Validation | 데이터 검증 | 스키마 및 허용 범위 확인 |
| Masking | 민감 정보 보호 | 개인정보 마스킹 |
| Derived Column | 파생 컬럼 생성 | 수량 × 단가 |

### 3.2 데이터 변환 예시

#### Raw Data

| order_id | date | quantity | price |
|---|---|---:|---:|
| 1 | 2026/12/01 | 2 | 10000 |
| 1 | 2026/12/01 | 2 | 10000 |
| 2 | 2026-12-01 | 3 | 5000 |
| 3 | 2026/12/02 | NULL | 20000 |

#### Transformation

1. 동일한 레코드 제거
2. 날짜 형식 표준화
3. 수량이 누락된 데이터 제외
4. 매출액 파생 컬럼 생성

#### Transformed Data

| order_id | date | quantity | price | sales |
|---|---|---:|---:|---:|
| 1 | 2026-12-01 | 2 | 10000 | 20000 |
| 2 | 2026-12-01 | 3 | 5000 | 15000 |

### 3.3 Python 기반 데이터 변환 예시

```python
import pandas as pd

# Extract
df = pd.read_csv("orders.csv")

# Transform
df = df.drop_duplicates()

df["date"] = pd.to_datetime(
    df["date"],
    format="mixed"
)

df = df.dropna(subset=["quantity"])

df["sales"] = df["quantity"] * df["price"]

# Load
df.to_csv("processed_orders.csv", index=False)
```

위 코드는 CSV 파일을 추출하고 Pandas를 통해 변환한 후
새로운 CSV 파일에 적재하는 간단한 ETL 예시이다.

실제 환경에서는 업무 기준에 따라 결측치 보정,
오류 데이터 격리 및 중복 판단 기준 등을 설계해야 한다.

### 3.4 주요 데이터 변환 기술

| 기술 | 사용 목적 |
|---|---|
| Pandas | 단일 머신 중심 데이터 변환 |
| PySpark | 대규모 분산 데이터 변환 |
| SQL | 데이터베이스 내부 데이터 변환 |
| dbt | SQL 기반 데이터 변환 및 모델링 |
| Apache Flink | 스트리밍 및 배치 데이터 처리 |
| Azure Stream Analytics | 클라우드 스트리밍 데이터 처리 |

---

## 4. Load (데이터 적재)

추출하거나 변환한 데이터를 목적지 저장소에 기록하는 과정이다.

### 4.1 주요 적재 대상

| 기술 및 저장 구조 | 사용 목적 |
|---|---|
| PostgreSQL / MySQL | 관계형 데이터 저장 |
| Data Warehouse | 분석용 통합 데이터 저장 |
| Data Lake | 원천 및 가공 데이터 저장 |
| Delta Lake | 트랜잭션 기반 데이터 레이크 테이블 관리 |
| Elasticsearch | 데이터 검색 및 로그 분석 |

### 4.2 적재 범위와 기록 방식

데이터 적재는 적재할 데이터의 범위와
목적지에 데이터를 기록하는 방식으로 구분할 수 있다.

| 분류 기준 | 관련 개념 |
|---|---|
| 적재 범위 | Full Load, Incremental Load |
| 기록 방식 | Append, Overwrite, Upsert, Merge |

### 4.3 Append

기존 데이터를 유지하면서 새로운 데이터를 추가하는 방식이다.

사용 사례:

- IoT 센서 데이터
- 서비스 로그
- 주문 이벤트 기록
- 시계열 데이터

동일한 데이터가 반복적으로 적재되는 경우
중복이 발생할 수 있으며 고유 키 제약조건에 의해
적재가 실패할 수도 있다.

### 4.4 Overwrite

기존 데이터를 새로운 데이터로 교체하는 방식이다.

사용 사례:

- 전체 집계 테이블 갱신
- 전체 데이터 재처리
- 특정 파티션의 데이터 교체

Overwrite의 적용 범위는 전체 테이블 또는
특정 파티션 등으로 설정할 수 있다.

### 4.5 Upsert

동일한 키의 데이터가 존재하면 UPDATE하고
존재하지 않으면 INSERT하는 방식이다.

사용 사례:

- 고객 정보 갱신
- 상품 재고 관리
- 변경 데이터 동기화

### 4.6 Merge

지정된 조건에 따라 INSERT, UPDATE, DELETE 등의
작업을 수행하는 방식이다.

CDC 기반 데이터 동기화 및 복잡한 데이터 갱신에 활용된다.

### 4.7 적재 방식 비교

기존 데이터:

| id | amount |
|---|---:|
| 1 | 1000 |
| 2 | 2000 |

신규 데이터:

| id | amount |
|---|---:|
| 2 | 3000 |
| 3 | 4000 |

#### Append 결과

| id | amount |
|---|---:|
| 1 | 1000 |
| 2 | 2000 |
| 2 | 3000 |
| 3 | 4000 |

고유 키 제약조건이 없다고 가정한 결과이다.

#### Overwrite 결과

| id | amount |
|---|---:|
| 2 | 3000 |
| 3 | 4000 |

전체 테이블을 교체한다고 가정한 결과이다.

#### Upsert 결과

| id | amount |
|---|---:|
| 1 | 1000 |
| 2 | 3000 |
| 3 | 4000 |

id를 갱신 기준으로 사용한 결과이다.

### 4.8 주요 특징 비교

| 방식 | 기존 데이터 | 신규 데이터 | 주요 사용 목적 |
|---|---|---|---|
| Append | 유지 | 추가 | 이벤트 및 로그 저장 |
| Overwrite | 교체 | 추가 | 전체 또는 일부 데이터 갱신 |
| Upsert | 조건에 따라 갱신 | 추가 | 데이터 상태 동기화 |
| Merge | 조건에 따라 갱신 및 삭제 | 추가 | 복잡한 변경 데이터 반영 |

Upsert나 Merge를 사용하더라도 갱신 로직에 따라
멱등성이 보장되지 않을 수 있으므로 별도의 설계가 필요하다.

---

## 5. ETL (Extract, Transform, Load)

### 5.1 정의

원천 시스템에서 데이터를 추출하고 목적지 외부의
처리 환경에서 변환한 후 목적지 저장소에 적재하는 방식이다.

### 5.2 아키텍처

```mermaid
flowchart TD
    A[Database] --> D[Extract]
    B[API] --> D
    C[CSV] --> D

    D --> E["Transform Engine"]
    E --> F["Data Warehouse"]

    G["Python / Spark / ETL Tool"] -.-> E

    F --> H["Analytics / BI"]
```

필요에 따라 추출된 원천 데이터를 별도의
Staging Area 또는 Object Storage에 보관할 수 있다.

### 5.3 사용 목적

- 목적지 적재 전 데이터 품질 검증
- 개인정보 및 불필요한 데이터 제거
- 정해진 스키마 및 형식으로 데이터 변환
- 목적지 데이터베이스의 연산 부담 감소
- 외부 처리 엔진을 활용한 복잡한 데이터 변환

### 5.4 사용 사례

- 개인정보를 마스킹한 후 DW에 적재
- 센서 데이터를 집계한 후 관계형 DB에 저장
- 여러 시스템의 데이터를 통합한 후 분석용 DB에 적재

### 5.5 장점 및 단점

| 장점 | 단점 |
|---|---|
| 적재 전 데이터 품질 관리 가능 | 변환 완료까지 적재 지연 가능 |
| 불필요한 데이터 저장 감소 | 별도 처리 환경 필요 가능 |
| 적재 전 민감 정보 제거 가능 | 변환 로직 변경 시 재처리 필요 |
| 목적지 연산 부담 감소 | 원천 데이터 별도 보관 필요 가능 |

---

## 6. ELT (Extract, Load, Transform)

### 6.1 정의

원천 시스템에서 데이터를 추출하여 목적지에 먼저 적재하고
해당 데이터 플랫폼의 컴퓨팅 자원을 활용하여 변환하는 방식이다.

### 6.2 아키텍처

```mermaid
flowchart TD
    A[Database] --> D[Extract]
    B[API] --> D
    C[CSV] --> D

    subgraph Platform["Data Warehouse / Lakehouse"]
        E[Raw Data]
        F["Transform - SQL / dbt / Spark"]
        G[Processed Data]

        E --> F --> G
    end

    D -->|Load| E
    G --> H["Analytics / BI"]
```

### 6.3 등장 배경

전통적인 데이터 웨어하우스는 저장 및 처리 자원이 제한적이어서
데이터를 외부에서 변환한 후 적재하는 방식이 많이 사용되었다.

클라우드 기반 데이터 웨어하우스와 Lakehouse의 발전으로
대규모 데이터 저장과 목적지 내부 연산이 용이해지면서
ELT 방식의 활용 범위가 확대되었다.

### 6.4 사용 목적

- 다양한 원천 데이터의 우선 확보
- 원본 데이터 보존 및 재처리
- 새로운 분석 요구 사항 대응
- 목적지 플랫폼의 컴퓨팅 자원 활용
- 동일한 원천 데이터의 다양한 목적별 가공

### 6.5 관련 데이터 플랫폼

| 플랫폼 | 주요 특징 |
|---|---|
| Google BigQuery | 클라우드 기반 분석 데이터 웨어하우스 |
| Snowflake | 클라우드 데이터 및 분석 플랫폼 |
| Amazon Redshift | AWS 기반 데이터 웨어하우스 |
| Databricks | Lakehouse 기반 데이터 및 AI 플랫폼 |
| Microsoft Fabric | 통합 데이터 분석 플랫폼 |

### 6.6 장점 및 단점

| 장점 | 단점 |
|---|---|
| 원천 데이터 보존 및 재활용 | 저장 용량 증가 가능 |
| 변환 전 빠른 적재 가능 | 목적지 연산 비용 발생 |
| 다양한 분석 요구에 대응 | 원천 데이터의 보안 관리 필요 |
| 목적지의 컴퓨팅 자원 활용 | 데이터 품질 관리 체계 필요 |

---

## 7. ETL vs ELT

| 구분 | ETL | ELT |
|---|---|---|
| 처리 순서 | Extract → Transform → Load | Extract → Load → Transform |
| 변환 위치 | 목적지 외부 처리 환경 | 목적지 데이터 플랫폼 |
| 변환 시점 | 적재 전 | 적재 후 |
| 원천 데이터 | 별도 보관 가능 | 목적지에 보관 가능 |
| 적재 속도 | 변환 완료 후 적재 | 원천 데이터를 먼저 적재 가능 |
| 데이터 품질 | 적재 전 검증 가능 | 적재 후 정제 및 검증 가능 |
| 개인정보 관리 | 적재 전 제거 가능 | 적재 시점부터 접근 통제 필요 |
| 관련 환경 | 외부 데이터 처리 엔진 | Cloud DW, Lakehouse |
| 관련 기술 | Python, Spark, ETL Tool | SQL, dbt, Spark |

### 기술 선택 기준

ETL이 적합한 경우:

- 개인정보를 목적지에 저장하기 전에 제거해야 하는 경우
- 데이터 적재 전 검증이 필요한 경우
- 목적지의 연산 자원이 제한적인 경우

ELT가 적합한 경우:

- 원천 데이터를 보존해야 하는 경우
- 분석 요구 사항이 자주 변경되는 경우
- 목적지에서 대규모 연산이 가능한 경우

ETL과 ELT는 상호 배타적인 방식이 아니며
하나의 데이터 시스템에서 혼합하여 사용할 수 있다.

또한 Spark나 SQL 등 특정 기술 자체가
ETL 또는 ELT로 고정되는 것은 아니다.

변환 위치와 적재 순서에 따라 구분해야 한다.

---

## 8. Medallion Architecture

### 8.1 정의

Medallion Architecture는 데이터를 품질 및 가공 수준에 따라
Bronze, Silver, Gold 계층으로 구분하여 관리하는 데이터 아키텍처이다.

Databricks와 Microsoft Fabric의 Lakehouse 환경에서
활용할 수 있는 대표적인 데이터 설계 패턴이다.

### 8.2 아키텍처

```mermaid
flowchart TD
    A["Source System"]

    B["Bronze - Raw Data"]
    C["Silver - Cleaned Data"]
    D["Gold - Business-ready Data"]

    A -->|Ingestion| B
    B -->|Cleaning / Validation| C
    C -->|Aggregation / Modeling| D

    D --> E[BI Dashboard]
    D --> F[Data Analytics]
    D --> G[Application]

    classDef bronze fill:#CD7F32,stroke:#8B4513,color:#ffffff
    classDef silver fill:#C0C0C0,stroke:#808080,color:#222222
    classDef gold fill:#FFD700,stroke:#B8860B,color:#222222

    class B bronze
    class C silver
    class D gold
```

### 8.3 Bronze Layer

원천 데이터를 가능한 한 원본에 가까운 형태로 저장하는 계층이다.

주요 목적:

- 원천 데이터 보존
- 데이터 재처리
- 데이터 추적 및 감사
- 장애 발생 시 원본 데이터 활용

### 8.4 Silver Layer

Bronze 데이터를 정제하고 검증하여
일관된 형태로 관리하는 계층이다.

주요 작업:

- 결측치 및 중복 데이터 처리
- 데이터 타입 변환
- 스키마 검증
- 데이터 표준화
- 데이터 결합
- 데이터 품질 관리

### 8.5 Gold Layer

업무 및 분석 목적에 맞도록 데이터를 가공하고
제공하는 계층이다.

주요 작업:

- 데이터 집계
- KPI 산출
- 분석용 테이블 생성
- Data Mart 구성
- BI Dashboard 데이터 제공

### 8.6 계층별 데이터 예시

#### Bronze Layer

| order_id | quantity | price |
|---|---:|---:|
| 1 | 2 | 10000 |
| 1 | 2 | 10000 |
| 2 | 3 | 5000 |
| 3 | NULL | 20000 |

#### Silver Layer

| order_id | quantity | price | sales |
|---|---:|---:|---:|
| 1 | 2 | 10000 | 20000 |
| 2 | 3 | 5000 | 15000 |

#### Gold Layer

| total_quantity | total_sales |
|---:|---:|
| 5 | 35000 |

### 8.7 계층별 특징 비교

| 계층 | 데이터 수준 | 주요 목적 |
|---|---|---|
| Bronze | Raw Data | 원천 데이터 보존 및 수집 |
| Silver | Cleaned Data | 데이터 정제 및 통합 |
| Gold | Business-ready Data | 업무 목적별 집계 및 분석 |

Medallion Architecture는 데이터의 관리 및 품질 계층에 관한 개념이다.

ETL과 ELT는 데이터의 변환 및 적재 순서에 관한 개념이다.

따라서 Medallion Architecture는 ELT 방식과 잘 어울리지만
반드시 ELT 방식으로만 구현해야 하는 것은 아니다.

---

## 9. ETL / ELT 관련 기술

| 기술 | 분류 | 주요 역할 |
|---|---|---|
| Python | Programming Language | 추출, 변환 및 적재 코드 작성 |
| Pandas | Data Processing Library | 단일 머신 중심 데이터 처리 |
| Apache Spark | Processing Engine | 대규모 분산 데이터 처리 |
| PySpark | Python API | Python 기반 Spark 개발 |
| Apache Kafka | Event Streaming Platform | 이벤트 전달 및 보관 |
| Apache Airflow | Workflow Orchestrator | 작업 일정 및 의존성 관리 |
| dbt | Data Transformation Tool | SQL 기반 데이터 변환 및 모델링 |
| PostgreSQL | RDBMS | 원천 또는 목적지 데이터 저장 |
| Delta Lake | Table Format / Storage Layer | 데이터 레이크 테이블 관리 |
| Databricks | Data Platform | 데이터 처리 및 분석 환경 제공 |

### 9.1 Airflow + Spark 기반 ETL

```mermaid
flowchart TD
    A["Extract - Python API Request"]
    B["Transform - PySpark"]
    C["Load - PostgreSQL"]
    D["Data Quality Validation"]

    A --> B --> C --> D

    E["Apache Airflow"]

    E -.-> A
    E -.-> B
    E -.-> C
    E -.-> D
```

Apache Airflow의 역할:

- ETL 작업 실행 일정 관리
- Task 실행 순서 및 의존성 관리
- 작업 실패 시 재시도
- 작업 상태 및 로그 확인

Apache Spark의 역할:

- 대규모 데이터 전처리
- 데이터 결합 및 집계
- 분산 데이터 연산
- 처리 결과 저장

Airflow는 데이터 처리 작업을 관리하는 도구이며
Spark는 실제 데이터 연산을 수행하는 엔진이다.

### 9.2 Airflow + dbt 기반 ELT

```mermaid
flowchart TD
    A["Database / API"]
    B["Extract"]
    C["Data Warehouse - Raw Data"]
    D["dbt - SQL Transformation"]
    E["Data Mart"]
    F["BI Dashboard"]

    A --> B --> C --> D --> E --> F

    G["Apache Airflow"]

    G -.-> B
    G -.-> C
    G -.-> D
```

dbt는 이미 데이터 플랫폼에 적재된 데이터를
SQL 중심으로 변환하고 모델링하는 도구이다.

Airflow는 데이터 추출, 적재, dbt 실행 및 검증 작업을
하나의 워크플로로 구성하여 관리할 수 있다.

### 9.3 Spark vs Airflow vs dbt

| 구분 | Spark | Airflow | dbt |
|---|---|---|---|
| 주요 목적 | 분산 데이터 처리 | 작업 실행 관리 | 데이터 변환 및 모델링 |
| 처리 대상 | 데이터 | 작업 및 의존성 | 분석용 데이터 모델 |
| 주요 기능 | 변환, 집계, JOIN | Scheduling, Retry, Backfill | SQL 변환, 테스트, 문서화 |
| 실행 환경 | Spark Compute | Airflow 환경 | 연결된 데이터 플랫폼 |
| 관계 | 실제 데이터 연산 수행 | Spark 및 dbt 작업 관리 가능 | 데이터 플랫폼 내부 변환 실행 |

세 기술은 서로 다른 역할을 수행하며
하나의 데이터 파이프라인에서 함께 사용할 수 있다.

---

## 10. 데이터 처리 방식별 구분 기준

ETL / ELT, Batch / Streaming, Full / Incremental,
Append / Overwrite / Upsert는 서로 다른 기준의 개념이다.

| 구분 | 판단 기준 |
|---|---|
| ETL / ELT | 데이터를 언제, 어디에서 변환하는가 |
| Batch / Streaming | 데이터를 어떤 단위와 방식으로 처리하는가 |
| Full / Incremental | 어느 범위의 데이터를 추출하거나 적재하는가 |
| Append / Overwrite / Upsert | 목적지에 데이터를 어떻게 기록하는가 |

### 처리 방식 조합 예시

| 조합 | 사용 사례 |
|---|---|
| Batch + ETL | 매일 주문 데이터를 정제한 후 DW 적재 |
| Batch + ELT | 매일 원천 데이터를 DW에 적재한 후 SQL 변환 |
| Streaming + ETL | 센서 데이터를 실시간 처리한 후 DB 적재 |
| Streaming + ELT | 이벤트를 먼저 저장한 후 지속적으로 후속 변환 |
| Incremental + Upsert | 변경된 고객 정보를 추출하여 갱신 |
| Full + Overwrite | 전체 집계 데이터를 다시 생성하여 교체 |

ETL과 ELT는 배치 처리 여부에 따라 구분되는 개념이 아니다.

---

## 11. 기존 프로젝트와의 연결

### 11.1 Azure 기반 실시간 EV 배터리 이상 탐지 시스템

기존 프로젝트의 실시간 데이터 처리 구간을
ETL 관점에서 분류하였다.

```mermaid
flowchart TD
    A["BMW Battery Dataset / Simulator"]
    B["Azure IoT Hub - Extract"]
    C["Azure Stream Analytics - Transform"]
    D["Azure SQL Database - Load"]
    E["Azure Functions API - Serving"]

    A --> B --> C --> D --> E

    E --> F[Dashboard]
    E --> G[Alert / Report]
```

| 단계 | 사용 기술 | 수행 작업 |
|---|---|---|
| Extract | Simulator, IoT Hub | 배터리 데이터 전송 및 수집 |
| Transform | Azure Stream Analytics | 데이터 변환 및 시간 단위 집계 |
| Load | Azure SQL Database | 처리 결과 적재 |
| Serving | Azure Functions API | 데이터 조회 및 제공 |

위 처리 구간은 데이터를 수집하고 스트리밍 방식으로
변환한 후 목적지 DB에 적재하는 ETL 구조에 해당한다.

### 11.2 Azure 기반 실시간 디지털 트윈 주식 거래 샌드박스

```mermaid
flowchart TD
    A["Trading Agent / Matching Engine"]
    B["Azure Event Hubs"]
    C["Azure Stream Analytics"]
    D["Azure SQL Database"]
    E["Azure Databricks"]
    F["Analysis Result"]
    G["Report / Dashboard"]

    A --> B --> C --> D
    D --> E --> F --> G
```

| 처리 구간 | 처리 방식 |
|---|---|
| Event Hubs → Stream Analytics → SQL | Streaming ETL |
| SQL → Databricks → Analysis Result | 후속 데이터 처리 및 분석 |

하나의 데이터 파이프라인에서도 여러 단계의 데이터 처리와
적재 작업이 수행될 수 있다.

SQL에 데이터를 적재한 후 Databricks에서 분석한다는 이유만으로
전체 파이프라인을 ELT라고 분류할 수는 없다.

### 11.3 오픈소스 기반 실습 방향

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

    G["Docker Compose"]

    G -.-> F
    G -.-> C
    G -.-> D
```

향후 실습 목표:

- Python 기반 원천 데이터 추출
- PySpark 기반 데이터 정제 및 변환
- PostgreSQL 기반 데이터 적재
- Append 및 Upsert 방식 비교
- Airflow 기반 ETL 워크플로 구축
- 작업 의존성 및 Scheduling 설정
- Retry 및 실패 복구 실습
- Docker Compose 기반 실행 환경 구성

---

## 12. Interview Questions

<details>
<summary>Q1. ETL과 ELT의 차이는 무엇인가?</summary>

ETL은 목적지에 적재하기 전에 외부 처리 환경에서 데이터를 변환한다.

ELT는 데이터를 목적지에 먼저 적재하고 해당 데이터 플랫폼의
컴퓨팅 자원을 활용하여 변환한다.

</details>

<details>
<summary>Q2. ELT가 클라우드 환경에서 많이 활용되는 이유는 무엇인가?</summary>

클라우드 데이터 웨어하우스 및 Lakehouse의 저장 및 연산 자원을
활용할 수 있으며 원천 데이터를 보존하여 다양한 분석 목적에
재활용할 수 있기 때문이다.

</details>

<details>
<summary>Q3. 어떤 상황에서 ETL을 선택하는 것이 좋은가?</summary>

데이터 적재 전 품질 검증이나 개인정보 제거가 필요하거나
목적지 데이터베이스의 연산 자원이 제한적인 경우에 적합하다.

</details>

<details>
<summary>Q4. Full Load와 Incremental Load의 차이는 무엇인가?</summary>

Full Load는 전체 데이터를 적재하는 방식이며 Incremental Load는
이전 적재 이후 신규 및 변경 데이터를 적재하는 방식이다.

</details>

<details>
<summary>Q5. Append, Overwrite, Upsert의 차이는 무엇인가?</summary>

Append는 기존 데이터에 새로운 데이터를 추가한다.

Overwrite는 기존 데이터를 새로운 데이터로 교체한다.

Upsert는 동일한 키의 데이터가 존재하면 갱신하고
존재하지 않으면 새로운 데이터를 추가한다.

</details>

<details>
<summary>Q6. Airflow는 ETL 데이터 처리 엔진인가?</summary>

Apache Airflow는 워크플로 오케스트레이션 도구이다.

Python, Spark, SQL 등의 데이터 처리 작업을 실행하고
작업 순서, 일정, 의존성 및 실패 상태를 관리한다.

</details>

<details>
<summary>Q7. Spark와 dbt의 차이는 무엇인가?</summary>

Spark는 다양한 대규모 분산 데이터 연산을 수행하는 처리 엔진이다.

dbt는 연결된 데이터 플랫폼에서 SQL 중심의 데이터 변환,
모델링, 테스트 및 문서화를 관리하는 도구이다.

</details>

<details>
<summary>Q8. Medallion Architecture의 세 가지 계층은 무엇인가?</summary>

Bronze는 원천 데이터 보존을 담당한다.

Silver는 데이터 정제, 표준화 및 통합을 담당한다.

Gold는 업무 목적에 맞는 데이터 집계 및 분석용 데이터 구성을 담당한다.

</details>

<details>
<summary>Q9. ETL과 Batch Processing은 같은 개념인가?</summary>

ETL은 데이터의 변환 및 적재 순서에 관한 개념이다.

Batch Processing은 데이터를 일정 단위로 모아서 처리하는
실행 방식에 관한 개념이다.

따라서 스트리밍 환경에서도 ETL을 구현할 수 있다.

</details>

<details>
<summary>Q10. ETL과 ELT를 하나의 시스템에서 함께 사용할 수 있는가?</summary>

가능하다.

일부 데이터는 개인정보 제거 및 품질 검증 후 적재하고
다른 데이터는 원천 형태로 적재한 후 데이터 플랫폼 내부에서
변환하는 방식으로 혼합하여 구현할 수 있다.

</details>

<details>
<summary>Q11. Upsert를 사용하면 멱등성이 항상 보장되는가?</summary>

항상 보장되는 것은 아니다.

동일한 입력으로 기존 값을 교체하는 경우에는 멱등성을
확보할 수 있지만 기존 값에 새로운 값을 누적하는 방식이라면
반복 실행 시 결과가 달라질 수 있다.

따라서 고유 키, 갱신 조건 및 재처리 로직을 함께 설계해야 한다.

</details>

---

## 13. 핵심 키워드

`ETL` `ELT` `Extract` `Transform` `Load`
`Full Extraction` `Incremental Extraction`
`Full Load` `Incremental Load`
`Append` `Overwrite` `Upsert` `Merge`
`Data Transformation` `Data Quality`
`dbt` `Apache Spark` `Apache Airflow`
`Medallion Architecture` `Bronze` `Silver` `Gold`
`Data Warehouse` `Lakehouse` `Idempotency`

---

## 14. References

- [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [IBM - What is ETL?](https://www.ibm.com/think/topics/etl)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Databricks - Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
- [Delta Lake Documentation](https://docs.delta.io/)
