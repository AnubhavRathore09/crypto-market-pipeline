# ⚡ Real-Time Cryptocurrency Market Data Engineering Platform

### An End-to-End Streaming Data Engineering Platform for Real-Time Cryptocurrency Market Intelligence

A streaming-first data engineering platform that continuously ingests live cryptocurrency trade events, processes them using distributed streaming infrastructure, stores analytical datasets in a cloud data warehouse, and delivers market intelligence through an interactive dashboard.

<p align="center">
  <a href="https://anubhav-crypto-pipeline-dashboard.streamlit.app/">
    🌐 <strong>LIVE DASHBOARD</strong>
  </a>
  &nbsp; • &nbsp;
  <a href="https://github.com/AnubhavRathore09/crypto-market-pipeline">
    💻 <strong>SOURCE CODE</strong>
  </a>
</p>

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.9.0-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache_Spark-3.5.1-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)

![BigQuery](https://img.shields.io/badge/Google_BigQuery-Warehouse-4285F4?style=for-the-badge&logo=googlebigquery&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-SQL_Transformations-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Analytics-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)

---

## 📑 Table of Contents

- [01. Project Overview](#-01--project-overview)
- [02. Project Demo and Execution Evidence](#-02--project-demo--execution-evidence)
- [03. System Architecture](#-03--system-architecture)
- [04. Technology Stack](#-04--technology-stack)
- [05. End-to-End Data Pipeline](#-05--end-to-end-data-pipeline)
- [06. Data Engineering Concepts](#-06--data-engineering-concepts)
- [07. Reliability and Fault Handling](#-07--reliability-and-fault-handling)
- [08. Execution and Validation Results](#-08--execution-and-validation-results)
- [09. Repository Structure](#-09--repository-structure)
- [10. Installation and Setup](#-10--installation-and-setup)
- [11. Testing and Data Quality](#-11--testing-and-data-quality)
- [12. Security Considerations](#-12--security-considerations)
- [13. Future Improvements](#-13--future-improvements)
- [14. Skills Demonstrated](#-14--skills-demonstrated)
- [15. Author](#-15--author)

---

# 🚀 01 — Project Overview

## The Problem

Cryptocurrency markets generate continuous streams of trade events, requiring data systems capable of ingesting, processing and storing information with minimal latency.

Traditional batch-oriented approaches may not be suitable when applications require continuously updated market information and near-real-time analytical insights.

## The Solution

This project implements an end-to-end streaming data engineering architecture using Apache Kafka, Apache Spark Structured Streaming, Apache Airflow and Google BigQuery.

The platform connects to the Coinbase WebSocket API to receive live cryptocurrency trade events.

Python publishes incoming events to Kafka, where Spark Structured Streaming consumes and processes them through validation, deduplication, event-time processing and OHLCV aggregation.

Processed datasets are persisted in Apache Parquet format and subsequently loaded into Google BigQuery through an Airflow-orchestrated workflow.

dbt manages downstream SQL transformations and data quality testing, while Streamlit provides an interactive interface for market analytics.

## 🎯 Project Objectives

- Build a continuous cryptocurrency market data ingestion system.
- Implement event-driven data streaming using Apache Kafka.
- Perform distributed stream processing using Apache Spark.
- Implement event-time windowing and watermark-based processing.
- Generate one-minute OHLCV market aggregates.
- Persist processed datasets using Apache Parquet.
- Automate downstream workflows using Apache Airflow.
- Implement cloud data warehousing using Google BigQuery.
- Build analytical transformations using dbt.
- Validate data processing through automated testing.
- Develop an interactive cryptocurrency analytics dashboard.

## ✨ Key Features

| Feature | Implementation |
|---|---|
| Live Market Ingestion | Coinbase WebSocket |
| Event Streaming | Apache Kafka |
| Distributed Processing | Spark Structured Streaming |
| Data Validation | Python and Spark |
| Duplicate Handling | Event deduplication |
| Time-Based Aggregation | One-minute OHLCV |
| Data Lake Storage | Apache Parquet |
| Workflow Automation | Apache Airflow |
| Cloud Data Warehouse | Google BigQuery |
| SQL Transformation | dbt |
| Data Quality | Pytest and dbt tests |
| Containerization | Docker Compose |
| Visualization | Streamlit and Plotly |

---

# 📸 02 — Project Demo & Execution Evidence

Explore the deployed cryptocurrency analytics application and inspect the execution evidence from the underlying data engineering infrastructure.

## 📊 Live Streamlit Dashboard

An interactive cryptocurrency analytics application providing market information, historical price analysis and visual insights.

**Explore the deployed application:**

[🌐 OPEN LIVE CRYPTOCURRENCY DASHBOARD ↗](https://anubhav-crypto-pipeline-dashboard.streamlit.app/)

![Streamlit Dashboard](dashboard/img/dashboard-demo.png)

---

## ⚙️ Automated Airflow Workflow

Execution evidence of the automated Apache Airflow DAG, demonstrating successful downstream orchestration of the BigQuery loading, dbt transformation and data quality workflow.

![Airflow DAG Workflow](dashboard/img/airflow-dag-success.png)

---

## 🗄️ BigQuery Data Warehouse Verification

Warehouse-level verification of processed cryptocurrency market datasets stored in Google BigQuery.

![BigQuery Warehouse Verification](dashboard/img/bigquery-verification.png)

---
# 🏗️ 03 — System Architecture

The platform follows a streaming-first architecture designed to continuously ingest, process, store and transform cryptocurrency market data.

The architecture is divided into five major layers:

- **Ingestion Layer:** Collects live cryptocurrency trade events.
- **Streaming Layer:** Buffers and distributes events through Kafka.
- **Processing & Storage Layer:** Processes events using Spark and persists results in Parquet.
- **Orchestration & Warehouse Layer:** Automates data loading and transformations using Airflow, BigQuery and dbt.
- **Analytics Layer:** Delivers processed market insights through Streamlit.

## High-Level Architecture

The following diagram illustrates the complete data flow, from live Coinbase events to the final analytics application.

```mermaid
flowchart TD

    subgraph SOURCE["01 — DATA SOURCE & INGESTION"]
        A["Coinbase WebSocket API"]
        B["Python Producer"]
        A --> B
    end

    subgraph STREAM["02 — EVENT STREAMING"]
        C["Apache Kafka"]
        D["trades_raw Topic"]
        C --> D
    end

    subgraph PROCESS["03 — STREAM PROCESSING"]
        E["Spark Structured Streaming"]
        F["Data Validation"]
        G["Deduplication"]
        H["Event-Time Watermarking"]
        I["1-Minute OHLCV Aggregation"]

        E --> F --> G --> H --> I
    end

    subgraph STORAGE["04 — DATA LAKE"]
        J["Apache Parquet"]
        K["Processed Trades"]
        L["OHLCV Market Data"]

        J --> K
        J --> L
    end

    subgraph WAREHOUSE["05 — ORCHESTRATION & DATA WAREHOUSE"]
        M["Apache Airflow"]
        N["BigQuery Loader"]
        O[("Google BigQuery")]
        P["dbt Transformations"]
        Q["Analytical Models"]

        M --> N
        N --> O
        O --> P
        P --> Q
    end

    subgraph ANALYTICS["06 — ANALYTICS & PRESENTATION"]
        R["Streamlit Dashboard"]
        S["Interactive Market Analytics"]

        R --> S
    end

    B --> C
    D --> E
    I --> J
    J --> N
    Q --> R

    classDef source fill:#1d4ed8,color:#fff,stroke:#60a5fa
    classDef streaming fill:#b45309,color:#fff,stroke:#fbbf24
    classDef processing fill:#c2410c,color:#fff,stroke:#fb923c
    classDef storage fill:#047857,color:#fff,stroke:#34d399
    classDef warehouse fill:#1e40af,color:#fff,stroke:#60a5fa
    classDef analytics fill:#7e22ce,color:#fff,stroke:#c084fc

    class A,B source
    class C,D streaming
    class E,F,G,H,I processing
    class J,K,L storage
    class M,N,O,P,Q warehouse
    class R,S analytics
```

## Downstream Workflow Orchestration

Apache Airflow manages the downstream data warehouse workflow through the `crypto_bigquery_dbt_pipeline` DAG.

The workflow coordinates three sequential tasks:

1. Load processed Parquet datasets into Google BigQuery.
2. Execute dbt models to transform warehouse data.
3. Run dbt quality tests to validate transformed datasets.

```mermaid
flowchart TD

    A(["Airflow Scheduler"])
    B["Trigger DAG: crypto_bigquery_dbt_pipeline"]

    C["load_parquet_to_bigquery"]
    D["dbt_run_models"]
    E["dbt_test_quality"]

    F(["Workflow Completed"])

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F

    classDef trigger fill:#1d4ed8,color:#fff,stroke:#60a5fa
    classDef task fill:#047857,color:#fff,stroke:#34d399
    classDef finish fill:#7e22ce,color:#fff,stroke:#c084fc

    class A,B trigger
    class C,D,E task
    class F finish
```

## Architecture Responsibilities

| Component | Technology | Responsibility |
|---|---|---|
| Data Source | Coinbase WebSocket | Live cryptocurrency trade events |
| Ingestion | Python | Event collection and publishing |
| Messaging | Apache Kafka | Event buffering and distribution |
| Stream Processing | Apache Spark | Validation and aggregation |
| Data Lake | Apache Parquet | Persistent processed datasets |
| Orchestration | Apache Airflow | Automated workflow execution |
| Data Warehouse | Google BigQuery | Analytical data storage |
| Transformation | dbt | SQL-based data modelling |
| Presentation | Streamlit | Interactive market analytics |

**Architecture Design:** The streaming ingestion and processing path operates independently of the scheduled downstream Airflow workflow. This separation allows continuous event processing while warehouse loading and analytical transformations are managed through orchestration.



---

# 🛠️ 04 — Technology Stack

The platform combines distributed data processing, event streaming, cloud warehousing and modern analytics technologies.

| Category | Technology | Purpose |
|---|---|---|
| Programming | Python 3.11+ | Ingestion and application logic |
| Data Source | Coinbase WebSocket | Live trade events |
| Message Broker | Apache Kafka 3.9.0 | Event streaming |
| Stream Processing | Apache Spark 3.5.1 | Distributed processing |
| Storage Format | Apache Parquet | Columnar data storage |
| Compression | Snappy | Storage optimization |
| Orchestration | Apache Airflow | Workflow scheduling |
| Data Warehouse | Google BigQuery | Cloud analytical storage |
| Transformation | dbt | SQL transformations |
| Infrastructure | Docker Compose | Containerized services |
| Testing | Pytest | Automated Python testing |
| CI/CD | GitHub Actions | Automated validation |
| Dashboard | Streamlit | Analytics application |
| Visualization | Plotly | Interactive visualizations |

---

# ⚡ 05 — End-to-End Data Pipeline

The complete platform is divided into eight logical stages.

## 01. Real-Time Data Ingestion

The ingestion layer establishes a WebSocket connection with Coinbase and continuously receives cryptocurrency trade events.

### Configured Trading Pairs

| Trading Pair | Asset |
|---|---|
| BTC-USD | Bitcoin |
| ETH-USD | Ethereum |
| SOL-USD | Solana |
| XRP-USD | XRP |
| DOGE-USD | Dogecoin |
| ADA-USD | Cardano |
| AVAX-USD | Avalanche |

### Python Producer Responsibilities

- Establish WebSocket connectivity.
- Receive incoming trade messages.
- Parse JSON event payloads.
- Filter irrelevant or invalid messages.
- Extract required trade attributes.
- Publish validated events to Kafka.

**Engineering concepts:** WebSocket communication, event ingestion, JSON parsing and continuous data collection.

## 02. Apache Kafka — Event Streaming

Apache Kafka acts as the distributed messaging layer between the Python producer and Spark processing engine.

**Kafka Topic:** `trades_raw`

The Python producer publishes trade events to Kafka, and Spark consumes these events as a continuous stream.

### Why Kafka?

- Decouples ingestion from processing.
- Buffers incoming events.
- Supports distributed message consumption.
- Provides partition-based scalability.
- Helps isolate producer and consumer failures.

**Engineering concepts:** Producers, consumers, topics, partitions and event-driven architecture.

## 03. Spark Structured Streaming — Data Processing

Apache Spark Structured Streaming performs distributed processing of incoming cryptocurrency events.

### Processing Workflow

1. Consume messages from Kafka.
2. Parse incoming JSON payloads.
3. Extract structured trade information.
4. Validate required fields.
5. Filter invalid records.
6. Remove duplicate events.
7. Apply event-time watermarking.
8. Generate one-minute OHLCV aggregates.

### OHLCV Aggregation

OHLCV represents Open, High, Low, Close and Volume.

| Metric | Description |
|---|---|
| Open | First trade price in the interval |
| High | Highest trade price in the interval |
| Low | Lowest trade price in the interval |
| Close | Last trade price in the interval |
| Volume | Total traded quantity |

The aggregation uses event-time ordering to determine the opening and closing trade prices.

**Engineering concepts:** Structured Streaming, event-time processing, watermarking, stateful operations and window-based aggregation.

## 04. Apache Parquet — Data Lake Storage

Processed trade events and market aggregates are persisted in Apache Parquet format.

Parquet is a columnar storage format designed for analytical workloads.

### Storage Structure

```text
pipeline_data/
│
├── trades/
│   └── Processed trade records
│
├── candles/
│   └── One-minute OHLCV aggregates
│
└── checkpoints/
    └── Spark streaming checkpoints
```

### Storage Components

| Directory | Purpose |
|---|---|
| `trades/` | Processed cryptocurrency trades |
| `candles/` | One-minute market aggregates |
| `checkpoints/` | Spark streaming recovery state |

Snappy compression is used to optimize storage efficiency.

## 05. Apache Airflow — Workflow Orchestration

Apache Airflow manages the downstream warehouse ingestion and transformation workflow.

**DAG ID:**

`crypto_bigquery_dbt_pipeline`

### Workflow Tasks

| Task ID | Responsibility |
|---|---|
| `load_parquet_to_bigquery` | Loads processed Parquet datasets |
| `dbt_run_models` | Executes SQL transformations |
| `dbt_test_quality` | Executes data quality tests |

### Execution Sequence

```text
Airflow Scheduler
       |
       v
Load Parquet to BigQuery
       |
       v
Execute dbt Models
       |
       v
Run dbt Quality Tests
       |
       v
Workflow Completed
```

Task dependencies ensure that warehouse transformations execute after data loading and quality tests execute after model execution.

## 06. Google BigQuery — Cloud Data Warehouse

Google BigQuery stores processed cryptocurrency datasets for analytical workloads.

### Main Warehouse Tables

| Table | Description |
|---|---|
| `stg_trades` | Trade-level staging dataset |
| `mart_candles_1m` | One-minute OHLCV market dataset |
| `_tmp_candles_sync` | Temporary synchronization dataset |

### Loading Capabilities

- Parquet-based warehouse ingestion.
- File-level processing tracking.
- Retry handling.
- Recovery handling for selected loading conflicts.
- Handling of selected ambiguous timeout scenarios.

The loader uses file-level tracking to reduce unnecessary reprocessing of previously handled files.

## 07. dbt — SQL Transformations

dbt manages downstream transformations inside Google BigQuery.

### Responsibilities

- Execute SQL-based transformations.
- Organize staging and analytical models.
- Manage model dependencies.
- Validate configured warehouse models.
- Execute data quality tests.

Airflow coordinates dbt execution as part of the scheduled warehouse workflow.

## 08. Streamlit — Market Analytics

The Streamlit application provides an interactive interface for exploring cryptocurrency market data.

### Dashboard Capabilities

- Cryptocurrency market monitoring.
- Historical market analysis.
- OHLC market visualization.
- Technical indicators.
- Anomaly detection.
- Regression-based model comparisons.
- AI-generated market brief.

[🌐 VIEW LIVE DASHBOARD](https://anubhav-crypto-pipeline-dashboard.streamlit.app/)

---

# 🧠 06 — Data Engineering Concepts

The project implements several important data engineering concepts.

| Concept | Implementation |
|---|---|
| Event-Driven Architecture | Kafka-based messaging |
| Streaming Ingestion | Coinbase WebSocket |
| Distributed Processing | Spark Structured Streaming |
| Event-Time Processing | Event timestamps |
| Watermarking | Late-event handling |
| Deduplication | Duplicate event filtering |
| Window Aggregation | One-minute OHLCV |
| Columnar Storage | Apache Parquet |
| Workflow Orchestration | Airflow DAG |
| Cloud Data Warehousing | Google BigQuery |
| ELT Transformations | dbt |
| Automated Testing | Pytest and dbt tests |
| Containerization | Docker Compose |
| Data Persistence | Parquet and BigQuery |

---

# 🛡️ 07 — Reliability & Fault Handling

Reliability was considered during the integration of the pipeline services and downstream warehouse operations.

## Cross-Container Permissions

Spark and Airflow run under different Linux user identities inside their containers.

This initially caused permission errors while accessing the shared data volume.

The development environment was configured with shared-volume permissions, and cross-container write, read and delete operations were successfully verified.

For production environments, dedicated shared-group permissions and least-privilege access should replace broad development permissions.

## Kafka Service Readiness

Dependent services use Kafka health-check status to control startup ordering.

The health check uses the Kafka broker's topic-listing command to verify broker availability.

## Spark Checkpointing

Spark streaming checkpoints preserve query progress and state for supported recovery scenarios.

Checkpoint storage is maintained in the shared data directory.

## BigQuery Loading Reliability

The warehouse loader includes file-level processing tracking and handling for selected retry and recovery scenarios.

This improves repeatability and reduces unnecessary processing of previously handled files.

## Container Integration

The Docker Compose setup integrates the required services and their dependencies.

The configuration was validated, and the relevant cross-container connectivity and permissions were tested.

---

# 📊 08 — Execution & Validation Results

The following results represent recorded execution evidence from the project.

## Airflow Workflow Execution

**DAG:** `crypto_bigquery_dbt_pipeline`

**Recorded Run ID:**

```text
scheduled__2027-01-01T14:45:00+00:00
```

### Task Execution Results

| Task | Result |
|---|---|
| `load_parquet_to_bigquery` | ✅ Success |
| `dbt_run_models` | ✅ Success |
| `dbt_test_quality` | ✅ Success |

All three documented downstream tasks completed successfully in the recorded scheduled execution.

## BigQuery Warehouse Verification

Recorded warehouse counts from an earlier verification:

| Table | Recorded Rows |
|---|---:|
| `stg_trades` | 475,815 |
| `mart_candles_1m` | 2,646 |
| `_tmp_candles_sync` | 70 |

*These are historical verification snapshots and may differ from current warehouse counts.*

## Python Test Results

Recorded Pytest execution:

```text
10 passed
```

## Infrastructure Validation

| Validation | Result |
|---|---|
| Docker Compose configuration | Validated |
| Shared-volume permissions | Verified |
| Kafka health-check configuration | Validated |
| BigQuery loading workflow | Successful recorded run |
| dbt model execution | Successful recorded run |
| dbt quality testing | Successful recorded run |
| Python tests | 10 passed |

---

# 📂 09 — Repository Structure

```text
crypto-market-pipeline/
│
├── .github/
│   └── workflows/
│
├── .streamlit/
│
├── dashboard/
│   ├── img/
│   │   ├── dashboard-demo.png
│   │   ├── airflow-dag-success.png
│   │   └── bigquery-verification.png
│   │
│   └── ...
│
├── docs/
│
├── pipeline/
│   ├── airflow/
│   │   └── dags/
│   │
│   ├── dbt/
│   │
│   ├── docker/
│   │   └── docker-compose.yml
│   │
│   ├── producer/
│   │
│   └── spark/
│
├── tests/
│
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

# 🚀 10 — Installation & Setup

Follow the steps below to configure the project locally.

## Prerequisites

- Git
- Docker Desktop
- Docker Compose
- Python 3.11+
- Google Cloud Project
- BigQuery access permissions
- Coinbase WebSocket connectivity

## Step 1 — Clone the Repository

```bash
git clone https://github.com/AnubhavRathore09/crypto-market-pipeline.git

cd crypto-market-pipeline
```

## Step 2 — Configure Environment Variables

Create a local environment file:

```bash
cp .env.example .env
```

Configure the environment variables required by the application.

These may include:

- Google Cloud project configuration.
- BigQuery project and dataset.
- Airflow configuration.
- Application settings.
- Required service credentials.

## Step 3 — Configure Google Cloud Authentication

Configure an appropriately permissioned Google Cloud service account.

Ensure the credentials are accessible to the Airflow container through the configured environment and volume settings.

## Step 4 — Configure dbt

Configure the dbt profile with the appropriate Google Cloud project and BigQuery dataset settings.

Ensure that the profile is accessible from the Airflow container.

## Step 5 — Build and Start the Infrastructure

```bash
docker compose -f pipeline/docker/docker-compose.yml up -d --build
```

## Step 6 — Verify Running Containers

```bash
docker ps
```

Check the status of the required containers and their health checks.

## Step 7 — Access Airflow

Open the Airflow web interface using the configured local port and credentials.

Locate the DAG:

```text
crypto_bigquery_dbt_pipeline
```

## Step 8 — Monitor Execution

Monitor the DAG and inspect individual task logs to verify successful execution.

## Step 9 — Stop the Infrastructure

```bash
docker compose -f pipeline/docker/docker-compose.yml down
```

**Note:** Actual ports, credentials, environment variables and service configuration depend on the project's Docker Compose and environment settings.

---

# 🧪 11 — Testing & Data Quality

Testing is an important part of maintaining the reliability of the data pipeline.

## Python Testing

Run the Python test suite:

```bash
pytest -v
```

## dbt Testing

The Airflow workflow executes dbt quality tests through:

```text
dbt_test_quality
```

## Infrastructure Validation

Validate the Docker Compose configuration:

```bash
docker compose -f pipeline/docker/docker-compose.yml config --quiet
```

Inspect running services:

```bash
docker ps
```

### Validation Areas

| Area | Testing Approach |
|---|---|
| Python Components | Pytest |
| Data Transformations | dbt models |
| Warehouse Data Quality | dbt tests |
| Infrastructure | Docker Compose validation |
| Service Availability | Docker health checks |
| Workflow Execution | Airflow task monitoring |

---

# 🔐 12 — Security Considerations

The platform integrates containerized infrastructure, cloud credentials and warehouse access.

The following practices are important:

- Keep service account credentials outside version control.
- Store sensitive environment variables securely.
- Apply least-privilege IAM permissions.
- Avoid exposing Airflow publicly without authentication.
- Use dedicated shared-group permissions for production volumes.
- Restrict access to BigQuery datasets.
- Monitor service health and execution logs.
- Protect checkpoint and file-tracking data from accidental deletion.

---

# 🧭 13 — Future Improvements

Potential engineering enhancements include:

| Area | Improvement |
|---|---|
| Streaming | Improved event replay and recovery |
| Observability | Centralized logging and monitoring |
| Data Quality | Expanded data contracts |
| Warehouse | Additional analytical data marts |
| Infrastructure | Least-privilege container permissions |
| CI/CD | More comprehensive integration testing |
| Cloud | Improved deployment automation |
| Reliability | Expanded failure simulation and recovery testing |

---

# 💡 14 — Engineering Skills Demonstrated

### Data Ingestion
- WebSocket-based ingestion
- JSON event parsing
- Python producer development
- Continuous data collection

### Distributed Data Processing
- Apache Kafka
- Spark Structured Streaming
- Event-time processing
- Watermarking
- Deduplication
- Window-based aggregation

### Data Storage & Warehousing
- Apache Parquet
- Snappy compression
- Google BigQuery
- Warehouse ingestion
- SQL transformations

### Workflow Orchestration
- Apache Airflow
- DAG development
- Task dependencies
- Scheduled execution
- Workflow monitoring

### Data Quality & Infrastructure
- Pytest
- dbt testing
- Docker Compose
- Container integration
- GitHub Actions
- Environment configuration

### Analytics
- Streamlit
- Plotly
- Cryptocurrency market analytics

---

# 👨‍💻 15 — Author

## Anubhav Rathore

**B.Tech — Computer Science & Engineering (Artificial Intelligence)**

Interested in building scalable data pipelines, distributed processing systems and cloud-based data platforms.

[![GitHub](https://img.shields.io/badge/GitHub-AnubhavRathore09-181717?style=for-the-badge&logo=github)](https://github.com/AnubhavRathore09)

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Anubhav_Rathore-0A66C2?style=for-the-badge&logo=linkedin)](https://linkedin.com/in/anubhav-rathore)

[![Live Dashboard](https://img.shields.io/badge/Live_Dashboard-Explore-FF4B4B?style=for-the-badge&logo=streamlit)](https://anubhav-crypto-pipeline-dashboard.streamlit.app/)

---

<p align="center">
  <strong>⚡ From Live Market Events to Actionable Data Intelligence.</strong>
</p>

<p align="center">
  Built with Python • Kafka • Spark • Airflow • BigQuery • dbt
</p>
