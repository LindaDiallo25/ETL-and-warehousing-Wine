import pandas as pd

from python.data_quality import all_passed, validate_inventory_dataframe, validate_orders_dataframe


def test_validate_orders_passes_clean_data(sample_orders_df):
    results = validate_orders_dataframe(sample_orders_df)
    assert all_passed(results)


def test_validate_orders_fails_bad_quantity(sample_orders_df):
    bad = sample_orders_df.copy()
    bad.loc[0, "quantity"] = -1
    results = validate_orders_dataframe(bad)
    assert not all_passed(results)


def test_validate_inventory_fails_negative_stock(sample_inventory_df):
    bad = sample_inventory_df.copy()
    bad.loc[0, "stock_quantity"] = -5
    results = validate_inventory_dataframe(bad)
    assert not all_passed(results)
