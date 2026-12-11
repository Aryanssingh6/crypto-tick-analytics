# Real-Time Crypto Tick Analytics Platform

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Kafka](https://img.shields.io/badge/Confluent%20Kafka-7.6.1-black)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-orange)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.4-blue)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-green)
![dbt](https://img.shields.io/badge/dbt-1.9.1-orange)
![Tests](https://img.shields.io/badge/Unit%20Tests-30%20Passed-brightgreen)
![Coverage](https://img.shields.io/badge/Schema%20Coverage-100%25-brightgreen)

## Project Overview

An end-to-end cryptocurrency analytics platform that processes
streaming market events using Apache Kafka, Spark Structured
Streaming, PostgreSQL, dbt, Apache Airflow and Streamlit.

The platform implements a Medallion Architecture to transform
raw market events into validated, aggregated and analytics-ready
datasets.

It supports five cryptocurrency trading pairs:

- BTCUSDT
- ETHUSDT
- SOLUSDT
- BNBUSDT
- XRPUSDT

The producer supports Binance WebSocket ingestion and a
synthetic market data simulator.

The current verified demonstration uses simulated market data.

## System Architecture

```mermaid
flowchart TD
    A[Binance WebSocket] --> C[Python Producer]
    B[Market Data Simulator] --> C
    C --> D[Pydantic Validation]
    D --> E[Apache Kafka - raw_ticks]
    E --> F[Spark Structured Streaming]
    F --> G[Bronze - Raw Parquet]
    G --> H[Silver - Cleaned Parquet]
    H --> I[Gold - 1 Minute Aggregations]
    H --> J[Great Expectations]
    J --> K[Data Quality Report]
    I --> L[PostgreSQL Raw Schema]
    L --> M[dbt Staging Models]
    M --> N[dbt Intermediate Models]
    N --> O[Star Schema Data Marts]
    O --> P[Streamlit Dashboard]
    K --> P
    Q[Apache Airflow - Every 5 Minutes] -.-> J
    Q -.-> L
    Q -.-> M
    Q -.-> O
```

## Technology Stack

| Component | Technology |
|---|---|
| Programming | Python 3.11 |
| Event Ingestion | Binance WebSocket / Simulator |
| Message Broker | Apache Kafka |
| Stream Processing | Apache Spark 3.5.3 |
| Data Storage | Apache Parquet |
| Data Warehouse | PostgreSQL 16.4 |
| Transformation | dbt Core 1.9.1 |
| Data Quality | Pydantic, Great Expectations, dbt |
| Orchestration | Apache Airflow 2.10.5 |
| Visualization | Streamlit, Plotly |
| Infrastructure | Docker Compose |
| Automated Testing | Pytest |
| Continuous Integration | GitHub Actions |

## Key Engineering Features

- Streaming event ingestion using Kafka.
- Producer-side schema validation.
- Kafka producer retries and idempotent publishing.
- Bronze, Silver and Gold Medallion Architecture.
- Event-time processing with two-minute watermarks.
- Streaming deduplication.
- One-minute tumbling window aggregations.
- Persistent Spark checkpoints for restart recovery.
- Idempotent PostgreSQL upserts.
- Incremental dbt transformations.
- Dimensional modeling using a star schema.
- Automated data quality checks.
- Five-minute Airflow orchestration.
- Interactive analytics dashboard.
- Automated unit testing and CI configuration.

## Medallion Architecture

### Bronze Layer

Stores raw Kafka events as partitioned Parquet files,
including message offsets, partitions and ingestion metadata.

### Silver Layer

Processes and validates market events by applying:

- JSON schema parsing
- Null value filtering
- Positive price and quantity validation
- Symbol validation
- Event-time watermarking
- Duplicate removal

### Gold Layer

Aggregates cleaned events into one-minute cryptocurrency
candles using Spark Structured Streaming.

## Analytics Metrics

| Metric | Description |
|---|---|
| Open | First trade price within a window |
| High | Maximum trade price |
| Low | Minimum trade price |
| Close | Last trade price within a window |
| Volume | Total traded quantity |
| Trade Count | Number of trades |
| VWAP | Volume-weighted average price |
| Volatility | Population standard deviation of prices |
| Moving Average | Five-minute rolling average closing price |
| Return Percentage | Percentage change from previous close |

VWAP is calculated as:

    VWAP = SUM(price * quantity) / SUM(quantity)

## Data Warehouse Design

The warehouse uses staging, intermediate and marts schemas.

```mermaid
erDiagram
    DIM_SYMBOL ||--o{ FACT_CANDLES_1M : symbol
    DIM_TIME ||--o{ FACT_CANDLES_1M : window_start

    DIM_SYMBOL {
        string symbol PK
        string base_asset
        string quote_asset
        string asset_name
    }

    DIM_TIME {
        timestamp window_start PK
        date event_date
        int year
        int month
        int hour
        int minute
    }

    FACT_CANDLES_1M {
        string symbol PK,FK
        string source PK
        timestamp window_start PK,FK
        float open_price
        float high_price
        float low_price
        float close_price
        float volume
        float vwap
        float volatility
        float moving_avg_5m
        bigint trade_count
    }
```

The fact table uses a composite key consisting of
symbol, source and window_start.

## Airflow Orchestration

The analytics DAG executes every five minutes.

```mermaid
flowchart LR
    A[Validate Silver] --> B[Load Warehouse]
    B --> C[dbt Run]
    C --> D[dbt Test]
    D --> E[Pipeline Success]
```

DAG ID: `crypto_tick_analytics`

## Data Quality Strategy

| Layer | Validation |
|---|---|
| Producer | Pydantic schema validation |
| Silver | Spark filtering and deduplication |
| Quality | Great Expectations validation |
| PostgreSQL | Primary keys and check constraints |
| dbt | Uniqueness, relationships and custom SQL tests |
| CI | Pytest, Python syntax and Compose validation |

## Project Structure

```text
crypto-tick-analytics/
├── .github/workflows/
│   └── ci.yml
├── producer/
├── spark/
├── postgres/init/
├── warehouse/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── macros/
│   └── tests/
├── quality/
├── airflow/
│   ├── Dockerfile
│   └── dags/
├── dashboard/
├── tests/
├── docker-compose.yml
├── docker-compose.override.yml
├── Makefile
├── .env.example
└── README.md
```

## Local Setup

### Prerequisites

- Docker Desktop with Docker Compose
- Python 3.11
- uv package manager
- Git
- WSL2 or Linux recommended

### 1. Configure Environment

```bash
cp .env.example .env

mkdir -p data/{bronze,silver,gold,checkpoints}
mkdir -p airflow/logs

sed -i 's/^AIRFLOW_UID=.*/AIRFLOW_UID=50000/' .env

sudo chown -R 50000:0 airflow/logs
sudo chmod 775 airflow/logs
```

### 2. Start Infrastructure

```bash
docker compose up -d --build
docker compose ps -a
```

Wait for Kafka, PostgreSQL and Airflow initialization
to complete.

### 3. Start Kafka Producer

Open a separate terminal in the project directory.

```bash
uv venv --python 3.11 .venv
source .venv/bin/activate

uv pip install -r producer/requirements.txt

python producer/kafka_producer.py
```

The default demonstration uses the market data simulator.

### 4. Start Spark Streaming

Open another terminal in the project directory.

```bash
docker compose exec spark \
/opt/spark/bin/spark-submit \
--master "local[2]" \
--driver-memory 768m \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
/opt/project/spark/unified_stream.py
```

Allow sufficient time for event-time windows to close
and Gold Parquet files to become available.

### 5. Enable Airflow DAG

```bash
docker compose exec airflow \
airflow dags unpause crypto_tick_analytics
```

### 6. Access Services

| Service | URL |
|---|---|
| Streamlit Dashboard | http://localhost:8501 |
| Airflow UI | http://localhost:8080 |
| Spark UI | http://localhost:4040 |

Airflow development credentials are configured in `.env`.

### 7. Verify Warehouse

```bash
docker compose exec -T postgres psql \
-U crypto_user -d crypto_warehouse \
-c "SELECT COUNT(*), MAX(window_start)
FROM marts.fact_candles_1m;"
```

### 8. Stop Services

Stop the producer and Spark processes using Ctrl+C.

```bash
docker compose exec airflow \
airflow dags pause crypto_tick_analytics

docker compose stop
```

Persistent volumes and streaming checkpoints are retained.

## Automated Testing

```bash
source .venv/bin/activate

uv pip install -r tests/requirements.txt

python -m pytest tests/ -v \
--cov=producer.schema \
--cov-report=term-missing
```

Verified local results:

- 30 unit tests passed.
- 100% statement coverage for the producer schema module.
- Python syntax validation completed without reported errors.
- Docker Compose configuration validation completed without
  reported errors.

## Continuous Integration

GitHub Actions is configured to execute:

- Dependency installation
- Automated unit tests
- Minimum 90% producer schema coverage
- Python syntax validation
- Docker Compose configuration validation
- Coverage artifact generation

The workflow runs on pushes and pull requests to main.

## Verified Integration Results

During local end-to-end testing:

| Metric | Result |
|---|---|
| Initial warehouse records | 55 |
| Intermediate warehouse records | 115 |
| Latest verified warehouse records | 140 |
| Raw and marts record counts | Matched |
| Successful Airflow runs observed | 5 |
| Producer schema unit tests | 30 passed |
| Producer schema coverage | 100% |
| Spark restart recovery | Verified |
| Dashboard integration | Verified |
| Approximate container memory usage | 2.45 GiB |

The pipeline was tested on an 8 GB RAM laptop using
a WSL2 environment with approximately 4.8 GiB available memory.

These results represent local functional testing,
not production-scale performance benchmarks.

## Limitations and Future Improvements

- The verified demonstration uses synthetic market data.
- Live Binance connectivity requires a trusted network
  and valid TLS certificate verification.
- Warehouse refresh is scheduled every five minutes,
  rather than continuously.
- Long-duration and production-scale load testing
  remain future improvements.
- Cloud deployment and infrastructure monitoring
  can be added in future versions.

## Author

**Aryan Singh**

B.Tech - Artificial Intelligence and Machine Learning

Aspiring Data Engineer

