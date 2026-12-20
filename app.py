
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# --------------------------------------------------
# PAGE CONFIGURATION
# --------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent
GOLD_DIR = PROJECT_DIR / "data" / "gold"

st.set_page_config(
    page_title="RetailPulse",
    page_icon="assets/RetailPulse Growth Cart.png",
    layout="wide"
)
st.markdown("""
<style>
    .main {
        background-color: #f7f9fc;
    }
    .block-container {
        padding-top: 1.5rem;
    }
    div[data-testid="stMetric"] {
    background: black;
    padding: 18px;
    border-radius: 12px;
    border: 1px solid #e5e7eb;
    box-shadow: 0 2px 5px rgba(0,0,0,0.04);
}

div[data-testid="stMetricValue"] {
    font-size: 1.45rem;
    white-space: nowrap;
}
</style>
""", unsafe_allow_html=True)


# --------------------------------------------------
# LOAD GOLD DATA
# --------------------------------------------------

@st.cache_data
def load_gold_table(table_name):
    path = GOLD_DIR / table_name

    if not path.exists():
        return pd.DataFrame()

    return pd.read_parquet(path)


sales = load_gold_table("sales_analytics")
customers = load_gold_table("customer_analytics")
products = load_gold_table("product_analytics")
sellers = load_gold_table("seller_analytics")


# --------------------------------------------------
# VALIDATE DATA
# --------------------------------------------------

if any(df.empty for df in [sales, customers, products, sellers]):
    st.error(
        "One or more Gold datasets are missing or empty. "
        "Please execute the Gold analytics pipeline first."
    )
    st.stop()


# --------------------------------------------------
# HEADER
# --------------------------------------------------


#st.title("📊 RetailPulse – PySpark-Based Retail Analytics")
# st.divider()
col1, col2 = st.columns([1.2, 8.8], vertical_alignment="center")

with col1:
    st.image("assets/RetailPulse Growth Cart.png", width=75)

with col2:
    st.title("RetailPulse – PySpark-Based Retail Analytics")

st.subheader("E-Commerce Business Intelligence Dashboard")

st.caption("Powered by PySpark | Bronze → Silver → Gold | Olist Dataset")

st.divider()


# --------------------------------------------------
# SIDEBAR FILTERS
# --------------------------------------------------

st.sidebar.title("Dashboard Filters")

sales["order_month"] = sales["order_month"].astype(str)

available_months = sorted(sales["order_month"].dropna().unique())

selected_months = st.sidebar.multiselect(
    "Select order months",
    available_months,
    default=available_months
)

filtered_sales = sales[
    sales["order_month"].isin(selected_months)
]


# --------------------------------------------------
# EXECUTIVE KPIs
# --------------------------------------------------

total_revenue = filtered_sales["total_item_revenue"].sum()
total_orders = filtered_sales["total_orders"].sum()

average_order_value = (
    total_revenue / total_orders if total_orders else 0
)

total_customers = customers["customer_unique_id"].nunique()

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Total Item Revenue",
    f"R$ {total_revenue:,.2f}"
)

col2.metric(
    "Total Orders",
    f"{total_orders:,.0f}"
)

col3.metric(
    "Average Order Value",
    f"R$ {average_order_value:,.2f}"
)

col4.metric(
    "Unique Customers",
    f"{total_customers:,.0f}"
)


st.divider()


# --------------------------------------------------
# MONTHLY SALES ANALYSIS
# --------------------------------------------------

st.subheader("Monthly Sales Performance")

if not filtered_sales.empty:

    sales_chart = px.line(
        filtered_sales.sort_values("order_month"),
        x="order_month",
        y="total_item_revenue",
        markers=True,
        title="Monthly Revenue Trend",
        labels={
            "order_month": "Month",
            "total_item_revenue": "Revenue (R$)"
        },
        template="plotly_white"
    )

    sales_chart.update_layout(
        hovermode="x unified"
    )

    st.plotly_chart(sales_chart, use_container_width=True)

else:
    st.info("Select at least one month to view sales performance.")


# --------------------------------------------------
# PRODUCT ANALYTICS
# --------------------------------------------------

st.divider()
st.subheader("Product Performance")

top_products = products.nlargest(
    10, "total_revenue"
)

product_chart = px.bar(
    top_products,
    x="total_revenue",
    y="product_category_name_english",
    color="total_revenue",
    orientation="h",
    title="Top 10 Products by Revenue",
    labels={
        "total_revenue": "Revenue (R$)",
        "product_category_name_english": "Category"
    },
    template="plotly_white"
)

product_chart.update_layout(
    yaxis={"categoryorder": "total ascending"},
    showlegend=False
)

st.plotly_chart(product_chart, use_container_width=True)


# --------------------------------------------------
# CUSTOMER ANALYTICS
# --------------------------------------------------

st.divider()
st.subheader("Customer Insights")

col1, col2 = st.columns(2)

with col1:

    top_customers = customers.nlargest(
        10, "total_spending"
    )

    customer_chart = px.bar(
        top_customers,
        x="total_spending",
        y="customer_unique_id",
        orientation="h",
        title="Top 10 Customers by Spending",
        labels={
            "total_spending": "Spending (R$)",
            "customer_unique_id": "Customer"
        },
        template="plotly_white"
    )

    customer_chart.update_layout(
        yaxis={"categoryorder": "total ascending"}
    )

    st.plotly_chart(
        customer_chart,
        use_container_width=True
    )


with col2:

    state_customers = (
        customers.groupby("customer_state")[
            "customer_unique_id"
        ]
        .nunique()
        .reset_index(name="customer_count")
        .sort_values("customer_count", ascending=False)
        .head(10)
    )

    state_chart = px.bar(
        state_customers,
        x="customer_state",
        y="customer_count",
        title="Top 10 States by Customer Count",
        labels={
            "customer_state": "State",
            "customer_count": "Customers"
        },
        template="plotly_white"
    )

    st.plotly_chart(
        state_chart,
        use_container_width=True
    )


# --------------------------------------------------
# SELLER ANALYTICS
# --------------------------------------------------

st.divider()
st.subheader("Seller Performance")

top_sellers = sellers.nlargest(
    10, "total_revenue"
)

seller_chart = px.bar(
    top_sellers,
    x="seller_city",
    y="total_revenue",
    color="avg_delivery_variance_days",
    title="Top 10 Seller Cities by Revenue",
    labels={
        "seller_city": "Seller City",
        "total_revenue": "Revenue (R$)",
        "avg_delivery_variance_days": "Delivery Variance (Days)"
    },
    template="plotly_white"
)

st.plotly_chart(
    seller_chart,
    use_container_width=True
)


# --------------------------------------------------
# DOWNLOAD REPORTS
# --------------------------------------------------

st.divider()
st.subheader("Download Business Reports")

col1, col2 = st.columns(2)

with col1:
    st.download_button(
        "Download Sales Report",
        data=filtered_sales.to_csv(index=False).encode("utf-8"),
        file_name="retailpulse_sales_report.csv",
        mime="text/csv"
    )

    st.download_button(
        "Download Customer Report",
        data=customers.to_csv(index=False).encode("utf-8"),
        file_name="retailpulse_customer_report.csv",
        mime="text/csv"
    )

with col2:
    st.download_button(
        "Download Product Report",
        data=products.to_csv(index=False).encode("utf-8"),
        file_name="retailpulse_product_report.csv",
        mime="text/csv"
    )

    st.download_button(
        "Download Seller Report",
        data=sellers.to_csv(index=False).encode("utf-8"),
        file_name="retailpulse_seller_report.csv",
        mime="text/csv"
    )


# --------------------------------------------------
# FOOTER
# --------------------------------------------------

st.divider()

st.caption(
    "RetailPulse | Data Engineering & Business Intelligence Project"
)

st.caption(
    "Dataset: Olist Brazilian E-Commerce Public Dataset (2016–2018)"
)
