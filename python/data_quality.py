"""Data quality checks for batch and streaming pipelines."""

from dataclasses import dataclass

import pandas as pd
import snowflake.connector

from python.config import (
    ORDERS_TABLE,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_DWH_SCHEMA,
    SNOWFLAKE_RAW_SCHEMA,
    SNOWFLAKE_SCHEMA,
    snowflake_connect_kwargs,
)


@dataclass
class QualityResult:
    check_name: str
    passed: bool
    detail: str


def validate_orders_dataframe(df: pd.DataFrame) -> list[QualityResult]:
    results = []

    null_ids = df["id"].isna().sum() if "id" in df.columns else len(df)
    results.append(QualityResult(
        "orders_not_null_id",
        null_ids == 0,
        f"{null_ids} rows with null id",
    ))

    if "quantity" in df.columns:
        bad_qty = (df["quantity"] <= 0).sum()
        results.append(QualityResult(
            "orders_positive_quantity",
            bad_qty == 0,
            f"{bad_qty} rows with quantity <= 0",
        ))

    if "unit_price" in df.columns:
        bad_price = (df["unit_price"] < 0).sum()
        results.append(QualityResult(
            "orders_non_negative_price",
            bad_price == 0,
            f"{bad_price} rows with negative unit_price",
        ))

    dup_ids = df["id"].duplicated().sum() if "id" in df.columns else 0
    results.append(QualityResult(
        "orders_unique_id",
        dup_ids == 0,
        f"{dup_ids} duplicate order ids",
    ))

    return results


def validate_inventory_dataframe(df: pd.DataFrame) -> list[QualityResult]:
    results = []
    bad_stock = (df["stock_quantity"] < 0).sum()
    results.append(QualityResult(
        "inventory_non_negative_stock",
        bad_stock == 0,
        f"{bad_stock} products with negative stock",
    ))
    bad_price = (df["unit_price"] <= 0).sum()
    results.append(QualityResult(
        "inventory_positive_price",
        bad_price == 0,
        f"{bad_price} products with invalid price",
    ))
    return results


def run_snowflake_quality_checks(conn: snowflake.connector.SnowflakeConnection | None = None) -> list[QualityResult]:
    conn = conn or snowflake.connector.connect(**snowflake_connect_kwargs())
    cur = conn.cursor()
    results = []

    checks = [
        (
            "raw_events_not_empty",
            f"SELECT COUNT(*) FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_RAW_SCHEMA}.ORDER_STATUS_EVENTS",
            lambda n: n > 0,
        ),
        (
            "dwh_order_status_not_empty",
            f"SELECT COUNT(*) FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_DWH_SCHEMA}.ORDER_STATUS",
            lambda n: n > 0,
        ),
        (
            "orders_table_not_empty",
            f"SELECT COUNT(*) FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{ORDERS_TABLE}",
            lambda n: n > 0,
        ),
        (
            "dwh_no_duplicate_orders",
            f"""
            SELECT COUNT(*) FROM (
                SELECT ORDER_ID FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_DWH_SCHEMA}.ORDER_STATUS
                GROUP BY ORDER_ID HAVING COUNT(*) > 1
            )
            """,
            lambda n: n == 0,
        ),
    ]

    try:
        for name, sql, predicate in checks:
            try:
                cur.execute(sql)
                count = cur.fetchone()[0]
                results.append(QualityResult(name, predicate(count), f"count={count}"))
            except Exception as exc:
                results.append(QualityResult(name, False, str(exc)))
    finally:
        cur.close()
        if conn:
            conn.close()

    return results


def all_passed(results: list[QualityResult]) -> bool:
    return all(r.passed for r in results)


def format_report(results: list[QualityResult]) -> str:
    lines = ["Data Quality Report", "=" * 40]
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        lines.append(f"[{status}] {r.check_name}: {r.detail}")
    lines.append("=" * 40)
    lines.append(f"Overall: {'PASS' if all_passed(results) else 'FAIL'}")
    return "\n".join(lines)
