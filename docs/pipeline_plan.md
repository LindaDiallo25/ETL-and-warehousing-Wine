# Wine Retail ETL — Pipeline Plan

> **Deliverable 1** — Use this document as slide content for PowerPoint / Lucidchart / Draw.io.
> Each `##` section maps to one slide. Diagrams are in Mermaid (importable in Lucidchart / Draw.io).

---

## Slide 1 — Project Overview

**Wine Retail ETL & Warehousing** — Albert School

| Goal | Description |
|------|-------------|
| Ingest | Batch (SQLite/CSV) + streaming (Kafka) order data |
| Transform | SQL MERGE, dbt models, Python validation |
| Load | Snowflake layered warehouse (RAW → STAGING → DWH) |
| Monitor | Airflow DAGs, data quality checks, Streamlit dashboard |

---

## Slide 2 — High-Level Architecture

```mermaid
flowchart TB
    subgraph Sources
        CSV[CSV Files]
        SQLITE[(SQLite)]
        KAFKA_IN[Kafka Topic]
    end

    subgraph Ingestion
        PROD[Kafka Producer]
        CONS[Kafka Consumer]
        BATCH[Batch Extract Python]
    end

    subgraph Orchestration
        AF1[Airflow: batch_etl DAG]
        AF2[Airflow: streaming_monitor DAG]
    end

    subgraph Snowflake
        RAW[RAW.ORDER_STATUS_EVENTS]
        STG[STAGING.ORDERS]
        DWH[DWH.ORDER_STATUS]
        MART[DWH.FCT_SALES dbt]
    end

    subgraph Monitoring
        DQ[Data Quality Python/SQL]
        DASH[Streamlit Dashboard]
        CONSOLE[Redpanda Console]
    end

    CSV --> PROD --> KAFKA_IN --> CONS --> RAW --> DWH
    SQLITE --> BATCH --> STG
    AF1 --> BATCH
    AF2 --> DQ
    STG --> MART
    DQ --> RAW
    DQ --> DWH
    CSV --> DASH
    KAFKA_IN --> CONSOLE
```

---

## Slide 3 — Data Flow (Ingestion → Transformation → Loading)

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Redpanda/Kafka
    participant C as Consumer
    participant R as RAW Layer
    participant D as DWH Layer
    participant A as Airflow

    P->>K: Order status events (JSON)
    C->>K: Poll messages (batch 200 / 10s)
    C->>R: write_pandas append
    C->>D: SQL MERGE (latest status per order)
    A->>D: Freshness & DQ checks every 15 min

    Note over P,D: Batch path (parallel)
    A->>R: Extract SQLite orders
    A->>STG: Load Orders table
    A->>D: Run quality checks
```

| Stage | Batch Pipeline | Streaming Pipeline |
|-------|----------------|-------------------|
| **Ingestion** | `extract_sqlite.py` reads `orders` | `producer_order_status.py` reads sales CSV |
| **Transformation** | dbt `stg_orders` + `fct_sales` | SQL `merge_order_status.sql` |
| **Loading** | `load_snowflake.py` → `Orders` | Consumer → `RAW` → `DWH` |

---

## Slide 4 — Technology Stack

| Layer | Technology | Role |
|-------|------------|------|
| Message broker | Redpanda (Kafka API) | Real-time event streaming |
| Stream processing | Python + kafka-python | Producer / consumer |
| Warehouse | Snowflake | Cloud DWH |
| SQL transforms | Native SQL + dbt | MERGE, views, marts |
| Orchestration | Apache Airflow | Scheduling, retries, monitoring |
| Data quality | Python + SQL checks | Pre/post load validation |
| Visualization | Streamlit + Plotly | Business KPI monitoring |
| Containerization | Docker Compose | Redpanda, producer, consumer |

---

## Slide 5 — Snowflake Data Model

```mermaid
erDiagram
    RAW_ORDER_STATUS_EVENTS {
        string EVENT_ID PK
        int ORDER_ID
        int CUSTOMER_ID
        string NEW_STATUS
        timestamp STATUS_TS
    }
    DWH_ORDER_STATUS {
        int ORDER_ID PK
        int CUSTOMER_ID
        string PREVIOUS_STATUS
        string CURRENT_STATUS
        timestamp LAST_UPDATE_TS
    }
    STAGING_ORDERS {
        int ID
        int PRODUCT_ID
        int CUSTOMER_ID
        int QUANTITY
        float UNIT_PRICE
    }
    FCT_SALES {
        int ORDER_ID
        float TOTAL_SALES
        date SALE_DATE
    }

    RAW_ORDER_STATUS_EVENTS ||--o{ DWH_ORDER_STATUS : merges_into
    STAGING_ORDERS ||--o{ FCT_SALES : transforms_to
```

**Schemas:** `RAW` (append-only) · `STAGING` (cleansed batch) · `DWH` (analytics-ready)

---

## Slide 6 — Automation (Airflow)

| DAG | Schedule | Tasks |
|-----|----------|-------|
| `wine_retail_batch_etl` | Daily | init schemas → extract/load → DQ |
| `wine_retail_streaming_monitor` | Every 15 min | DQ checks → freshness alert |

**Automation features:**
- Retries with exponential backoff (batch: 2 retries / 5 min)
- Task dependencies enforce order of execution
- Failed DQ tasks raise exceptions → Airflow marks run as failed
- Docker Compose runs Redpanda + producer + consumer continuously

---

## Slide 7 — Monitoring

| Tool | What it monitors |
|------|------------------|
| **Airflow UI** | DAG run status, task logs, retry history |
| **Redpanda Console** (port 8080) | Topic throughput, consumer lag |
| **Snowflake** | Row counts, query history |
| **Data quality module** | Null IDs, duplicate orders, stale events |
| **Streamlit dashboard** | Sales KPIs, channel performance |

```mermaid
flowchart LR
    ETL[Pipeline Tasks] --> LOGS[Task Logs]
    ETL --> DQ[Quality Checks]
    DQ -->|FAIL| ALERT[Airflow Task Failure]
    DQ -->|PASS| SF[Snowflake Tables]
    SF --> DASH[Streamlit Dashboard]
```

---

## Slide 8 — Error Handling

| Failure | Detection | Response |
|---------|-----------|----------|
| SQLite file missing | `extract_orders()` raises `FileNotFoundError` | Airflow task fails, retry |
| Snowflake connection error | Connector exception | Retry (2x), log in Airflow |
| Invalid order data | `validate_orders_dataframe()` | DQ task fails before load |
| Kafka consumer crash | Docker restart policy | Buffer flushed in `finally` block |
| Stale streaming data | Freshness check > 60 min | Monitor DAG fails |
| Negative inventory (source) | `inject_data_errors` + DQ | Flagged in quality report |

**Design principles:**
- Idempotent MERGE (safe replays)
- Batch buffer flush on `KeyboardInterrupt` / shutdown
- Secrets in `.env` (never committed)
- SQL transformations externalized in `/sql` (version-controlled)

---

## Slide 9 — Repository Structure (GitHub)

```
/dags          → Airflow DAG definitions
/sql           → DDL, MERGE, dbt models, DQ queries
/python        → ETL scripts, producer, consumer, DQ, dashboard
/tests         → pytest unit tests
/data          → Sample CSV datasets
/docs          → Pipeline plan + demo script
```

---

## Slide 10 — Demo Video Checklist (3–5 min)

See `docs/demo_video_script.md` for the full screencast script covering:
1. Architecture overview (30 s)
2. Start Docker + producer + consumer (45 s)
3. Show Redpanda Console ingestion (30 s)
4. Trigger Airflow batch DAG (45 s)
5. Query Snowflake RAW/DWH (45 s)
6. Run `pytest` + show DQ report (30 s)
7. Open Streamlit dashboard (30 s)

---

## Draw.io / Lucidchart Import Tips

1. Copy Mermaid diagrams into [mermaid.live](https://mermaid.live) → export as PNG/SVG for slides
2. Or recreate using standard shapes: sources (cylinders), processes (rectangles), Snowflake (cloud)
3. Color code: blue = ingestion, green = transform, orange = load, purple = monitoring
