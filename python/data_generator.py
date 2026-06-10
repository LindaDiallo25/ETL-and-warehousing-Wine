"""Synthetic wine retail data generation."""

import datetime
import random

import pandas as pd
from faker import Faker

WINE_CATEGORIES = [
    ("Rouge", ["Merlot", "Cabernet Sauvignon", "Pinot Noir", "Syrah", "Malbec"]),
    ("Blanc", ["Chardonnay", "Sauvignon Blanc", "Riesling", "Viognier"]),
    ("Rosé", ["Grenache Rosé", "Syrah Rosé", "Cinsault Rosé"]),
    ("Effervescent", ["Champagne", "Crémant", "Prosecco"]),
    ("Spiritueux", ["Whisky", "Rhum", "Cognac", "Armagnac"]),
]
ADJECTIVES = [
    "Réserve", "Tradition", "Sélection", "Grande Cuvée",
    "Prestige", "Vieilles Vignes", "Édition Limitée",
]
BOTTLE_SIZES = [0.375, 0.5, 0.75, 1.0, 1.5]
SALES_CHANNELS = ["E-com", "Boutique Paris", "Boutique Lyon", "Boutique Bordeaux"]


def gaussian_clamped(rng: random.Random, mu: float, sigma: float, a: float, b: float) -> float:
    val = rng.gauss(mu, sigma)
    return max(a, min(b, val))


def generate_inventory_data(products: int, seed: int | None = None) -> pd.DataFrame:
    rng = random.Random(seed)
    rows = []
    current_year = datetime.datetime.now().year
    for pid in range(1000, 1000 + products):
        category, grape_list = rng.choice(WINE_CATEGORIES)
        grape = rng.choice(grape_list)
        adj = rng.choice(ADJECTIVES)
        year = rng.randint(current_year - 15, current_year)
        price_base = {"Rouge": 18, "Blanc": 15, "Rosé": 12, "Effervescent": 30, "Spiritueux": 45}[category]
        price = round(gaussian_clamped(rng, price_base, price_base * 0.3, price_base * 0.5, price_base * 3), 2)
        stock_qty = int(gaussian_clamped(rng, 50, 40, 0, 300))
        rows.append({
            "product_id": pid,
            "product_name": f"{grape} {year} – {adj}",
            "category": category,
            "year": year,
            "unit_price": price,
            "stock_quantity": stock_qty,
            "bottle_size_l": rng.choice(BOTTLE_SIZES),
            "sales_channel": rng.choice(SALES_CHANNELS),
        })
    return pd.DataFrame(rows)


def inject_data_errors(df: pd.DataFrame, error_rate: float = 0.1, seed: int | None = None) -> pd.DataFrame:
    rng = random.Random(seed)
    df = df.copy()
    n_errors = int(len(df) * error_rate)
    if n_errors == 0:
        return df
    for idx in rng.sample(range(len(df)), n_errors):
        error_type = rng.choice(["stock", "price", "bottle", "channel"])
        if error_type == "stock":
            df.at[idx, "stock_quantity"] = -rng.randint(1, 50)
        elif error_type == "price":
            df.at[idx, "unit_price"] = rng.choice([0, 999])
        elif error_type == "bottle":
            df.at[idx, "bottle_size_l"] = rng.choice([-1, 3, 5])
        elif error_type == "channel":
            df.at[idx, "sales_channel"] = "UNKNOWN_CHANNEL"
    return df


def generate_customers(n: int, seed: int | None = None) -> pd.DataFrame:
    rng = random.Random(seed)
    fake = Faker("fr_FR")
    Faker.seed(seed)
    return pd.DataFrame([{
        "customer_id": i + 1,
        "name": fake.name(),
        "email": fake.email(),
        "city": fake.city(),
        "channel": rng.choice(["en ligne", "boutique"]),
    } for i in range(n)])


def generate_sales_for_day(
    day: str,
    n_orders: int,
    inventory: pd.DataFrame,
    customers: pd.DataFrame,
    seed: int,
    start_id: int = 1,
) -> pd.DataFrame:
    rng = random.Random(seed)
    start_dt = datetime.datetime.fromisoformat(day)
    delta = datetime.timedelta(days=1).total_seconds()
    rows = []
    for i in range(n_orders):
        pid = rng.choice(inventory["product_id"].tolist())
        cid = rng.choice(customers["customer_id"].tolist())
        qty = rng.choices([1, 2, 3, 6], weights=[0.6, 0.25, 0.1, 0.05])[0]
        price = inventory.loc[inventory["product_id"] == pid, "unit_price"].values[0]
        discount = round(rng.uniform(0, 10), 2) if rng.random() < 0.25 else 0.0
        sold_at = start_dt + datetime.timedelta(seconds=rng.randint(0, int(delta)))
        rows.append({
            "id": start_id + i,
            "product_id": pid,
            "customer_id": cid,
            "quantity": qty,
            "unit_price": price,
            "discount": discount,
            "sold_at": sold_at,
        })
    return pd.DataFrame(rows)


def update_inventory_with_sales(inventory: pd.DataFrame, sales: pd.DataFrame) -> pd.DataFrame:
    sales_summary = sales.groupby("product_id")["quantity"].sum().reset_index()
    inventory = inventory.merge(sales_summary, on="product_id", how="left").fillna(0)
    inventory["stock_quantity"] -= inventory["quantity"].astype(int)
    inventory["stock_quantity"] = inventory["stock_quantity"].clip(lower=0)
    return inventory.drop(columns=["quantity"])


def replenish_inventory(inventory: pd.DataFrame, amount: int = 50) -> pd.DataFrame:
    inventory = inventory.copy()
    inventory["stock_quantity"] += amount
    return inventory
