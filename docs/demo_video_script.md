# Demo Video Script (3–5 minutes)

Record a screencast following this script. Target length: **3 min 30 s – 4 min 30 s**.

---

## 0:00 – 0:30 | Introduction & Architecture

**Show:** `docs/pipeline_plan.md` Slide 2 diagram (or a PowerPoint slide)

**Say:**
> "This is the Wine Retail ETL pipeline. We ingest data through two paths: a batch pipeline from SQLite into Snowflake, and a real-time streaming pipeline using Kafka and Redpanda. Airflow orchestrates the batch jobs and monitoring, dbt and SQL handle transformations, and Streamlit provides business monitoring."

---

## 0:30 – 1:15 | Start Infrastructure & Streaming Ingestion

**Show:** Terminal

```bash
docker compose up -d redpanda console producer consumer
docker logs -f consumer
```

**Say:**
> "I start Redpanda as our Kafka-compatible broker, then the producer and consumer. The producer reads order data from CSV and publishes lifecycle events — CREATED, PAID, SHIPPED, and so on. The consumer batches events and loads them into Snowflake RAW, then runs a SQL MERGE into the DWH."

**Show:** Redpanda Console at http://localhost:8080 — topic `orders_status_events` with messages flowing.

---

## 1:15 – 2:00 | Transformation & Loading in Snowflake

**Show:** Snowflake worksheet or Airflow logs

```sql
SELECT COUNT(*) FROM RAW.ORDER_STATUS_EVENTS;
SELECT ORDER_ID, CURRENT_STATUS, LAST_UPDATE_TS
FROM DWH.ORDER_STATUS
ORDER BY LAST_UPDATE_TS DESC
LIMIT 10;
```

**Say:**
> "In the RAW layer we keep every event. The MERGE in sql/transformations picks the latest status per order and upserts into DWH.ORDER_STATUS. For batch data, the Airflow DAG extracts SQLite orders and loads them into the Orders table, then dbt builds the fct_sales mart."

**Optional:** Show `sql/transformations/merge_order_status.sql` briefly.

---

## 2:00 – 2:45 | Orchestration & Data Quality

**Show:** Airflow UI (http://localhost:8080 if using Airflow compose) — trigger `wine_retail_batch_etl`

**Say:**
> "Airflow schedules the batch ETL daily and runs streaming health checks every 15 minutes. Each DAG ends with data quality tasks that validate row counts, uniqueness, and freshness."

**Show:** Terminal

```bash
pytest tests/ -v
python -c "from python.data_quality import format_report, run_snowflake_quality_checks; print(format_report(run_snowflake_quality_checks()))"
```

**Say:**
> "We also have automated unit tests for the producer, consumer, data generator, and quality checks."

---

## 2:45 – 3:30 | Monitoring Dashboard

**Show:** Terminal

```bash
streamlit run python/wine_dashboard.py
```

**Say:**
> "The Streamlit dashboard is our monitoring and analytics layer. It shows total sales, inventory turnover, top wines, and channel performance — all filterable by date range."

**Show:** Change date filter, highlight a chart.

---

## 3:30 – 4:00 | Wrap-up

**Say:**
> "To summarize: ingestion via Kafka and SQLite, transformation through SQL and dbt, loading into Snowflake's layered schemas, and monitoring through Airflow, data quality checks, and Streamlit. The full code is on GitHub with dags, sql, python, and tests folders. Thanks for watching."

---

## Recording Tips

- Use 1920×1080 resolution
- Zoom terminal font to 14–16 pt
- Pre-start Docker services before recording to avoid wait time
- Blur or redact Snowflake credentials in `.env`
- Export as MP4, upload to YouTube (unlisted) or Google Drive
