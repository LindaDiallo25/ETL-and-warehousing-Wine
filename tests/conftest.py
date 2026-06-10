import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@pytest.fixture
def sample_orders_df():
    return pd.DataFrame({
        "id": [1, 2, 3],
        "product_id": [1000, 1001, 1002],
        "customer_id": [1, 2, 3],
        "quantity": [2, 1, 3],
        "unit_price": [15.0, 24.0, 12.0],
        "discount": [0.0, 5.0, 0.0],
        "sold_at": ["2025-09-01 10:00:00", "2025-09-01 11:00:00", "2025-09-01 12:00:00"],
    })


@pytest.fixture
def sample_inventory_df():
    return pd.DataFrame({
        "product_id": [1000, 1001],
        "product_name": ["Merlot 2020", "Chardonnay 2021"],
        "category": ["Rouge", "Blanc"],
        "year": [2020, 2021],
        "unit_price": [18.0, 15.0],
        "stock_quantity": [50, 30],
        "bottle_size_l": [0.75, 0.75],
        "sales_channel": ["E-com", "Boutique Paris"],
    })
