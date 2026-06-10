"""Streamlit dashboard — wine sales KPIs (monitoring layer)."""

import streamlit as st
import pandas as pd
import plotly.express as px

from python.config import DATA_DIR


@st.cache_data
def load_data():
    try:
        sales = pd.read_csv(DATA_DIR / "ventes_totales.csv")
        inventory = pd.read_csv(DATA_DIR / "inventaire_final.csv")
        customers = pd.read_csv(DATA_DIR / "clients_finaux.csv")
    except FileNotFoundError as e:
        st.error(f"Error: {e}. Run data generation or place CSV files in {DATA_DIR}.")
        return None

    sales["sold_at"] = pd.to_datetime(sales["sold_at"])
    sales["total_sales"] = sales["quantity"] * sales["unit_price"] * (1 - sales["discount"] / 100)

    full_sales = pd.merge(
        sales, inventory[["product_id", "product_name", "category"]], on="product_id", how="left"
    )
    full_sales = pd.merge(
        full_sales, customers[["customer_id", "name", "channel"]], on="customer_id", how="left"
    )
    return full_sales, inventory


def main():
    st.set_page_config(page_title="Wine Sales Dashboard", page_icon="🍷", layout="wide")
    st.title("🍷 Wine Sales KPI Dashboard")
    st.markdown("Monitoring layer — sales KPIs and channel performance.")

    data = load_data()
    if data is None:
        st.stop()
    full_sales, inventory = data

    st.sidebar.header("Filters")
    min_date = full_sales["sold_at"].min().date()
    max_date = full_sales["sold_at"].max().date()
    start_date, end_date = st.sidebar.date_input(
        "Select Date Range", value=(min_date, max_date), min_value=min_date, max_value=max_date
    )

    mask = (full_sales["sold_at"].dt.date >= start_date) & (full_sales["sold_at"].dt.date <= end_date)
    filtered = full_sales[mask]
    if filtered.empty:
        st.warning("No data for the selected date range.")
        st.stop()

    st.header(f"KPIs from {start_date} to {end_date}")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Sales", f"€{filtered['total_sales'].sum():,.2f}")

    cogs = (filtered["quantity"] * filtered["unit_price"]).sum()
    inv_value = (inventory["stock_quantity"] * inventory["unit_price"]).sum()
    c2.metric("Inventory Turnover", f"{cogs / inv_value:.2f}" if inv_value else "N/A")
    c3.metric("Total Transactions", f"{filtered['id'].nunique():,}")
    c4.metric("Unique Customers", f"{filtered['customer_id'].nunique():,}")

    st.markdown("---")
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Total Sales by Channel")
        by_channel = filtered.groupby("channel")["total_sales"].sum().sort_values(ascending=False)
        st.plotly_chart(
            px.bar(by_channel, x=by_channel.index, y=by_channel.values, template="plotly_white"),
            use_container_width=True,
        )

        st.subheader("Top 3 Best-Selling Wines")
        top_wines = filtered.groupby("product_name")["quantity"].sum().nlargest(3).sort_values()
        st.plotly_chart(
            px.bar(top_wines, y=top_wines.index, x=top_wines.values, orientation="h"),
            use_container_width=True,
        )

    with col2:
        st.subheader("Top 3 Customers")
        top_cust = filtered.groupby("name")["total_sales"].sum().nlargest(3)
        st.plotly_chart(px.pie(values=top_cust.values, names=top_cust.index, hole=0.3), use_container_width=True)


if __name__ == "__main__":
    main()
