"""Extract orders from SQLite source database."""

import sqlite3
from pathlib import Path

import pandas as pd

from python.config import DB_PATH


def extract_orders(db_path: str | None = None) -> pd.DataFrame:
    """Read all rows from the orders table."""
    path = Path(db_path or DB_PATH)
    if not path.exists():
        raise FileNotFoundError(f"SQLite database not found: {path}")

    conn = sqlite3.connect(path)
    try:
        return pd.read_sql_query("SELECT * FROM orders", conn)
    finally:
        conn.close()


if __name__ == "__main__":
    df = extract_orders()
    print(f"Extracted {len(df)} orders from {DB_PATH}")
