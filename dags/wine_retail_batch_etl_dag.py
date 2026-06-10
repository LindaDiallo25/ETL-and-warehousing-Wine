"""
Airflow DAG — Batch ETL pipeline
SQLite extraction → Snowflake load → data quality checks
"""

from datetime import datetime, timedelta
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

# Make /python importable inside Airflow containers
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def init_snowflake_schemas():
    from python.load_snowflake import initialize_schemas
    initialize_schemas()


def extract_and_load_orders():
    from python.extract_sqlite import extract_orders
    from python.load_snowflake import load_orders_dataframe
    df = extract_orders()
    load_orders_dataframe(df)


def run_batch_quality_checks():
    from python.data_quality import format_report, run_snowflake_quality_checks
    results = run_snowflake_quality_checks()
    report = format_report(results)
    print(report)
    if not all(r.passed for r in results):
        raise ValueError("Batch data quality checks failed.\n" + report)


default_args = {
    "owner": "wine_retail",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="wine_retail_batch_etl",
    default_args=default_args,
    description="Batch ETL: SQLite orders → Snowflake",
    schedule_interval="@daily",
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=["wine", "batch", "snowflake"],
) as dag:

    init_schemas = PythonOperator(
        task_id="init_snowflake_schemas",
        python_callable=init_snowflake_schemas,
    )

    load_orders = PythonOperator(
        task_id="extract_and_load_orders",
        python_callable=extract_and_load_orders,
    )

    quality = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_batch_quality_checks,
    )

    init_schemas >> load_orders >> quality
