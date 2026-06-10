"""Central configuration loaded from environment variables."""

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
SQL_DIR = ROOT_DIR / "sql"

load_dotenv(ROOT_DIR / ".env")

# Snowflake
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "ETL_PROJECT_DB")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "SALES_SCHEMA")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SNOWFLAKE_RAW_SCHEMA = os.getenv("SNOWFLAKE_RAW_SCHEMA", "RAW")
SNOWFLAKE_DWH_SCHEMA = os.getenv("SNOWFLAKE_DWH_SCHEMA", "DWH")

# Sources
DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "wine_retail.db"))
SALES_CSV = os.getenv("SALES_CSV", str(DATA_DIR / "ventes_totales.csv"))

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_BOOTSTRAP_HOST = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost")
KAFKA_BOOTSTRAP_PORT = int(os.getenv("KAFKA_BOOTSTRAP_PORT", "9092"))
KAFKA_TOPIC_NAME = os.getenv("KAFKA_TOPIC_NAME", "orders_status_events")

# Pipeline tuning
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "200"))
BATCH_SECONDS = int(os.getenv("BATCH_SECONDS", "10"))
ORDERS_TABLE = os.getenv("SNOWFLAKE_ORDERS_TABLE", "Orders")


def snowflake_connect_kwargs() -> dict:
    return {
        "user": SNOWFLAKE_USER,
        "password": SNOWFLAKE_PASSWORD,
        "account": SNOWFLAKE_ACCOUNT,
        "warehouse": SNOWFLAKE_WAREHOUSE,
        "database": SNOWFLAKE_DATABASE,
        "schema": SNOWFLAKE_SCHEMA,
        "role": SNOWFLAKE_ROLE,
    }


def read_sql(relative_path: str) -> str:
    path = SQL_DIR / relative_path
    return path.read_text(encoding="utf-8")
