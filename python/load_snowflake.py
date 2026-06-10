"""Load and transform data in Snowflake."""

from pathlib import Path

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from sqlalchemy import create_engine, text
from snowflake.sqlalchemy import URL

from python.config import (
    ORDERS_TABLE,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_DWH_SCHEMA,
    SNOWFLAKE_RAW_SCHEMA,
    SNOWFLAKE_SCHEMA,
    read_sql,
    snowflake_connect_kwargs,
)


def get_sqlalchemy_engine():
    kwargs = snowflake_connect_kwargs()
    url = URL(
        user=kwargs["user"],
        password=kwargs["password"],
        account=kwargs["account"],
        warehouse=kwargs["warehouse"],
        database=kwargs["database"],
        schema=kwargs["schema"],
        role=kwargs.get("role"),
    )
    return create_engine(url)


def ensure_snowflake_context(conn) -> None:
    """Create database/schemas and activate warehouse."""
    conn.execute(text(f"CREATE DATABASE IF NOT EXISTS {SNOWFLAKE_DATABASE}"))
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_SCHEMA}"))
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_RAW_SCHEMA}"))
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_DWH_SCHEMA}"))
    conn.execute(text(f"USE WAREHOUSE {snowflake_connect_kwargs()['warehouse']}"))
    conn.execute(text("COMMIT"))


def run_sql_file(conn, relative_path: str) -> None:
    statements = [
        s.strip()
        for s in read_sql(relative_path).split(";")
        if s.strip() and not s.strip().startswith("--")
    ]
    for statement in statements:
        conn.execute(text(statement))
    conn.execute(text("COMMIT"))


def load_orders_dataframe(df: pd.DataFrame, if_exists: str = "replace") -> int:
    if df.empty:
        raise ValueError("Orders dataframe is empty — load aborted.")

    engine = get_sqlalchemy_engine()
    with engine.connect() as conn:
        ensure_snowflake_context(conn)
        df.to_sql(
            ORDERS_TABLE,
            con=conn,
            if_exists=if_exists,
            index=False,
            chunksize=10_000,
            method="multi",
        )
        conn.execute(text("COMMIT"))
    return len(df)


def load_raw_events(conn, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    write_pandas(
        conn,
        df,
        "ORDER_STATUS_EVENTS",
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_RAW_SCHEMA,
        auto_create_table=False,
        overwrite=False,
    )
    return len(df)


def merge_order_status(conn) -> None:
    sql = read_sql("transformations/merge_order_status.sql")
    sql = sql.format(
        database=SNOWFLAKE_DATABASE,
        raw_schema=SNOWFLAKE_RAW_SCHEMA,
        dwh_schema=SNOWFLAKE_DWH_SCHEMA,
    )
    cur = conn.cursor()
    try:
        cur.execute(sql)
        cur.execute("COMMIT;")     # Sécurité pour valider le MERGE en streaming
    finally:
        cur.close()


def get_snowflake_connection():
    return snowflake.connector.connect(**snowflake_connect_kwargs())


def initialize_schemas() -> None:
    engine = get_sqlalchemy_engine()
    ddl_files = sorted(Path(__file__).resolve().parent.parent.glob("sql/ddl/*.sql"))
    with engine.connect() as conn:
        ensure_snowflake_context(conn)
        for ddl in ddl_files:
            run_sql_file(conn, f"ddl/{ddl.name}")
    print("Snowflake DDL applied.")

def load_dlq_error(conn, message: str, error: str) -> None:
    """Load error messages into DLQ table using a lightweight SQL insert."""
    query = f"""
        INSERT INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_RAW_SCHEMA}.ERRORS_DLQ 
        (RAW_MESSAGE, ERROR_REASON)
        VALUES (%s, %s)
    """
    cur = conn.cursor()
    try:
        cur.execute(query, (message, error))
        cur.execute("COMMIT;")
    except Exception as e:
        print(f"❌ Impossible d'écrire dans la table DLQ : {str(e)}")
    finally:
        cur.close()