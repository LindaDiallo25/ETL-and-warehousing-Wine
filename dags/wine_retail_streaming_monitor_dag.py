"""
Airflow DAG — Streaming pipeline monitoring & data quality
Validates RAW/DWH tables and logs freshness metrics.
"""

from datetime import datetime, timedelta
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def run_streaming_quality_checks():
    from python.data_quality import format_report, run_snowflake_quality_checks
    results = run_snowflake_quality_checks()
    report = format_report(results)
    print(report)


def check_streaming_freshness():
    import snowflake.connector
    from python.config import SNOWFLAKE_DATABASE, SNOWFLAKE_RAW_SCHEMA, snowflake_connect_kwargs

    conn = snowflake.connector.connect(**snowflake_connect_kwargs())
    cur = conn.cursor()
    try:
        cur.execute(f"""
            SELECT DATEDIFF('minute', MAX(STATUS_TS), CURRENT_TIMESTAMP())
            FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_RAW_SCHEMA}.ORDER_STATUS_EVENTS
        """)
        minutes = cur.fetchone()[0]
        print(f"Minutes since last streaming event: {minutes}")
        if minutes is not None and minutes > 60:
            raise ValueError(f"Streaming data stale: last event {minutes} minutes ago")
    finally:
        cur.close()
        conn.close()


default_args = {
    "owner": "wine_retail",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="wine_retail_streaming_monitor",
    default_args=default_args,
    description="Monitor streaming pipeline health in Snowflake",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=["wine", "streaming", "monitoring"],
) as dag:

    quality = PythonOperator(
        task_id="run_streaming_quality_checks",
        python_callable=run_streaming_quality_checks,
    )

    freshness = PythonOperator(
        task_id="check_streaming_freshness",
        python_callable=check_streaming_freshness,
    )

    quality >> freshness
