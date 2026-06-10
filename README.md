# Wine Retail ETL & Warehousing

End-to-end data engineering project for a fictional wine retailer — batch ETL, real-time Kafka streaming, Snowflake warehousing, Airflow orchestration, dbt transformations, and monitoring.

**Albert School — ETL and Warehousing**

---

## Deliverables Checklist

| # | Deliverable | Location |
|---|-------------|----------|
| 1 | Pipeline plan (slides + diagrams) | [`docs/pipeline_plan.md`](docs/pipeline_plan.md) |
| 2 | Pipeline code (GitHub repo) | This repository (`/dags`, `/sql`, `/python`, `/tests`) |
| 3 | Demo video (3–5 min screencast) | Script: [`docs/demo_video_script.md`](docs/demo_video_script.md) |

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        CSV[data/*.csv]
        SQLITE[(SQLite)]
        PROD[producer_order_status.py]
        KAFKA[Redpanda]
        CONS[consumer_to_snowflake.py]
    end

    subgraph Orchestration
        AF[Airflow DAGs]
    end

    subgraph Snowflake
        RAW[RAW]
        STG[STAGING]
        DWH[DWH]
    end

    subgraph Monitor
        DQ[data_quality.py]
        DASH[wine_dashboard.py]
    end

    CSV --> PROD --> KAFKA --> CONS --> RAW --> DWH
    SQLITE --> AF --> STG
    AF --> DQ
    STG --> DWH
    CSV --> DASH
```

---

## Repository Structure

```
.
├── config/
│   └── pipeline.yaml             # Pipeline schedules, topics, DQ check names
├── dags/                         # Airflow DAG definitions
│   ├── wine_retail_batch_etl_dag.py
│   └── wine_retail_streaming_monitor_dag.py
├── sql/
│   ├── ddl/                      # Snowflake table creation
│   ├── transformations/          # MERGE, views
│   ├── data_quality/             # SQL quality checks
│   └── dbt/                      # dbt project (staging + marts)
├── python/
│   ├── config.py                 # Central configuration
│   ├── data_generator.py         # Synthetic data generation
│   ├── extract_sqlite.py         # Batch extraction
│   ├── load_snowflake.py         # Batch + streaming load
│   ├── producer_order_status.py  # Kafka producer
│   ├── consumer_to_snowflake.py  # Kafka consumer
│   ├── data_quality.py           # Python DQ checks
│   └── wine_dashboard.py         # Streamlit monitoring
├── tests/                        # pytest unit tests
├── data/                         # CSV datasets (SQLite DB created locally)
├── docs/                         # Pipeline plan + demo script
├── docker-compose.yml            # Redpanda, producer, consumer, Airflow
├── Dockerfile
├── requirements.txt
├── .env.example
└── README.md
```

---

## Prerequisites

- Python 3.11+
- Docker Desktop (for Redpanda, streaming services, and Airflow)
- Snowflake account with a warehouse and role that can create schemas/tables

---

## Quick Start

### 1. Clone and configure

```bash
git clone <your-github-repo-url>
cd <repo-folder>
cp .env.example .env   # Windows: copy .env.example .env
# Edit .env with your Snowflake credentials
```

### 2. Install dependencies

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS / Linux
pip install -r requirements.txt
```

### 3. Bootstrap the SQLite batch source

The batch pipeline reads from `data/wine_retail.db` (gitignored). Create it once from the bundled sales CSV:

```bash
python -c "import sqlite3; import pandas as pd; df=pd.read_csv('data/ventes_totales.csv'); conn=sqlite3.connect('data/wine_retail.db'); df.to_sql('orders', conn, if_exists='replace', index=False); conn.close(); print(f'Loaded {len(df)} orders')"
```

To regenerate synthetic datasets instead, use the helpers in `python/data_generator.py`.

### 4. Run tests

```bash
pytest tests/ -v
```

### 5. Start streaming pipeline (Docker)

Ensure `.env` is filled in — the consumer loads Snowflake credentials from it.

```bash
docker compose build
docker compose up -d redpanda console producer consumer
docker logs -f consumer
```

| Service | URL |
|---------|-----|
| Redpanda Console | http://localhost:8080 |
| Airflow UI | http://localhost:8081 (admin / admin) |

Start Airflow separately when you need orchestration:

```bash
docker compose up -d airflow
```

### 6. Run batch ETL (Airflow or Python)

```bash
# Direct Python
python -c "from python.load_snowflake import initialize_schemas; initialize_schemas()"
python -c "from python.extract_sqlite import extract_orders; from python.load_snowflake import load_orders_dataframe; load_orders_dataframe(extract_orders())"
```

Or trigger `wine_retail_batch_etl` in the Airflow UI. The streaming health DAG is `wine_retail_streaming_monitor` (every 15 minutes).

### 7. Launch monitoring dashboard

```bash
streamlit run python/wine_dashboard.py
```

### 8. Run dbt (optional)

Create `~/.dbt/profiles.yml` (or `sql/dbt/profiles.yml`) with a `wine_retail` profile pointing at your Snowflake account, then:

```bash
cd sql/dbt
dbt run
```

---

## Pipelines

### Batch ETL (`wine_retail_batch_etl`)

| Step | Component | Output |
|------|-----------|--------|
| Extract | `python/extract_sqlite.py` | Orders DataFrame |
| Load | `python/load_snowflake.py` | `SALES_SCHEMA.Orders` |
| Transform | `sql/dbt/models/` | `DWH.FCT_SALES` |
| Quality | `python/data_quality.py` | Pass/fail report |

### Streaming ETL

| Step | Component | Output |
|------|-----------|--------|
| Ingest | `python/producer_order_status.py` | Kafka topic events |
| Load RAW | `python/consumer_to_snowflake.py` | `RAW.ORDER_STATUS_EVENTS` |
| Transform | `sql/transformations/merge_order_status.sql` | `DWH.ORDER_STATUS` |
| Monitor | `wine_retail_streaming_monitor` DAG | Freshness + DQ |

---

## Configuration

All secrets are loaded from `.env`. See [`.env.example`](.env.example) for required variables.

Pipeline schedules, Kafka tuning, and data-quality check names are documented in [`config/pipeline.yaml`](config/pipeline.yaml).

| Variable | Description |
|----------|-------------|
| `SNOWFLAKE_*` | Snowflake connection (user, password, account, warehouse, database, schemas, role) |
| `DB_PATH` | SQLite source for batch ETL (default: `data/wine_retail.db`) |
| `SALES_CSV` | CSV read by the Kafka producer (default: `data/ventes_totales.csv`) |
| `KAFKA_TOPIC_NAME` | Kafka topic for order events |
| `KAFKA_BOOTSTRAP` / `KAFKA_BOOTSTRAP_HOST` / `KAFKA_BOOTSTRAP_PORT` | Broker address (host vs Docker) |
| `BATCH_SIZE` / `BATCH_SECONDS` | Consumer flush tuning |

---

## Data Quality

**Python checks** (`python/data_quality.py`):
- Non-null order IDs, positive quantities, unique IDs
- Non-negative inventory stock
- Snowflake table row counts and duplicate detection

**SQL checks** (`sql/data_quality/quality_checks.sql`):
- Duplicate orders in DWH
- Invalid statuses in RAW
- Streaming freshness

---

## Publishing to GitHub

```bash
git init
git add config/ dags/ sql/ python/ tests/ data/ docs/ docker-compose.yml Dockerfile requirements.txt .env.example .gitignore README.md
git commit -m "Restructure wine retail ETL pipeline for course deliverables"
git remote add origin https://github.com/<your-username>/wine-retail-etl.git
git push -u origin main
```

> **Never commit `.env`** — it contains Snowflake credentials.

---

## Demo Video

Follow the step-by-step screencast script in [`docs/demo_video_script.md`](docs/demo_video_script.md). Cover:

1. Ingestion (Kafka producer + Redpanda Console)
2. Transformation (SQL MERGE + dbt)
3. Loading (Snowflake RAW/DWH)
4. Monitoring (Airflow + DQ + Streamlit)

---

## License

Educational project — Albert School.
