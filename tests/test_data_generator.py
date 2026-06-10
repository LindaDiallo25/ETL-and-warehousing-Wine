import pandas as pd

from python.data_generator import (
    generate_customers,
    generate_inventory_data,
    generate_sales_for_day,
    inject_data_errors,
)


def test_generate_inventory_has_expected_columns():
    df = generate_inventory_data(10, seed=42)
    assert len(df) == 10
    assert "product_id" in df.columns
    assert "product_name" in df.columns
    assert (df["unit_price"] > 0).all()


def test_generate_customers_count():
    df = generate_customers(25, seed=1)
    assert len(df) == 25
    assert df["customer_id"].nunique() == len(df)


def test_inject_data_errors_modifies_rows():
    df = generate_inventory_data(20, seed=1)
    dirty = inject_data_errors(df, error_rate=0.5, seed=1)
    assert not dirty.equals(df)


def test_generate_sales_for_day():
    inventory = generate_inventory_data(5, seed=1)
    customers = generate_customers(5, seed=1)
    sales = generate_sales_for_day("2025-09-01", 10, inventory, customers, seed=1)
    assert len(sales) == 10
    assert (sales["quantity"] > 0).all()
