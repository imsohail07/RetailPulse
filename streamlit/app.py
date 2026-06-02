"""
RetailPulse DE Platform
Streamlit Dashboard — Professional retail analytics with all KPI pages
Pages: Executive Overview, Revenue, Sales, Fraud, Inventory, Customer, Store Rankings, Stream Monitor
"""

import json
import os
import random
import time
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="RetailPulse Analytics",
    page_icon="🛒",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ─────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .main { background-color: #0e1117; }
    .metric-card {
        background: linear-gradient(135deg, #1e2130 0%, #252a3d 100%);
        border: 1px solid #2d3456;
        border-radius: 12px;
        padding: 20px;
        text-align: center;
    }
    .metric-value { font-size: 2rem; font-weight: 700; color: #00d4aa; }
    .metric-label { font-size: 0.85rem; color: #8892b0; margin-top: 4px; }
    .metric-delta { font-size: 0.8rem; margin-top: 6px; }
    .section-header {
        font-size: 1.1rem; font-weight: 600;
        color: #ccd6f6; border-left: 4px solid #00d4aa;
        padding-left: 12px; margin: 20px 0 12px 0;
    }
    .fraud-critical { color: #ff4444; font-weight: 700; }
    .fraud-high { color: #ff8c00; font-weight: 600; }
    .fraud-medium { color: #ffd700; }
    .stock-critical { color: #ff4444; }
    .stock-low { color: #ff8c00; }
    .stock-healthy { color: #00d4aa; }
    div[data-testid="stMetricValue"] { color: #00d4aa; font-size: 1.8rem !important; }
    .stTabs [data-baseweb="tab-list"] { gap: 8px; }
    .stTabs [data-baseweb="tab"] { background-color: #1e2130; border-radius: 6px; color: #8892b0; }
    .stTabs [aria-selected="true"] { background-color: #00d4aa !important; color: #0e1117 !important; }
</style>
""", unsafe_allow_html=True)

DELTA_BASE   = os.getenv("DELTA_BASE_PATH",    "/tmp/retailpulse/delta")
METRICS_PATH = os.getenv("METRICS_PATH",        "/tmp/retailpulse/metrics")
API_BASE     = os.getenv("API_BASE",            "http://localhost:8000")

COLORS = {
    "primary":   "#00d4aa",
    "secondary": "#6c63ff",
    "danger":    "#ff4444",
    "warning":   "#ffd700",
    "info":      "#4fc3f7",
    "bg":        "#1e2130",
    "chart_bg":  "#161b27",
}

STORE_COLORS = px.colors.qualitative.Set2


# ── Data loaders ──────────────────────────────────────────────────────────────
@st.cache_data(ttl=30)
def load_delta(path: str) -> pd.DataFrame:
    """Load Delta table → pandas. Falls back to synthetic demo data."""
    try:
        from deltalake import DeltaTable
        return DeltaTable(path).to_pandas()
    except Exception:
        return None


def synthetic_daily_revenue(days: int = 90) -> pd.DataFrame:
    np.random.seed(42)
    dates  = pd.date_range(end=datetime.today(), periods=days, freq="D")
    stores = ["S001","S002","S003","S004","S005","S006","S007","S008"]
    cities = ["Hyderabad","Bangalore","Mumbai","Delhi","Chennai","Pune","Kolkata","Ahmedabad"]
    rows   = []
    for d in dates:
        for sid, city in zip(stores, cities):
            base = {"S001":140000,"S002":165000,"S003":210000,"S004":195000,
                    "S005":120000,"S006":98000,"S007":115000,"S008":105000}[sid]
            rev = base + np.random.normal(0, base*0.08)
            rows.append({
                "event_date":        d.strftime("%Y-%m-%d"),
                "store_id":          sid,
                "store_city":        city,
                "store_region":      "South" if sid in ("S001","S002","S005") else
                                     "West"  if sid in ("S003","S006","S008") else
                                     "North" if sid == "S004" else "East",
                "daily_revenue":     max(rev, 10000),
                "gross_revenue":     max(rev * 1.08, 11000),
                "transaction_count": int(max(rev / 85, 100)),
                "unique_customers":  int(max(rev / 170, 50)),
                "avg_basket_size":   round(rev / max(int(rev/85), 1), 2),
            })
    return pd.DataFrame(rows)


def synthetic_fraud_alerts(n: int = 80) -> pd.DataFrame:
    np.random.seed(7)
    stores = ["S001","S002","S003","S004","S005","S006","S007","S008"]
    cities = {s: c for s, c in zip(stores, ["Hyderabad","Bangalore","Mumbai","Delhi","Chennai","Pune","Kolkata","Ahmedabad"])}
    products = ["Basmati Rice 5kg","Sunflower Oil 1L","Amul Butter 500g","Coca-Cola 2L","Ariel Detergent 2kg"]
    risks = ["CRITICAL","HIGH","MEDIUM"]
    flags = ["DUPLICATE|PRICE_ANOMALY","VELOCITY_SPIKE","PRICE_ANOMALY","QTY_ANOMALY","DUPLICATE"]
    rows = []
    for _ in range(n):
        sid = random.choice(stores)
        rows.append({
            "transaction_id": f"TXN-{random.randint(100000,999999)}",
            "customer_id":    f"C{random.randint(10000,99999)}",
            "store_id":       sid,
            "store_city":     cities[sid],
            "product_name":   random.choice(products),
            "total_amount":   round(random.uniform(50, 50000), 2),
            "fraud_score":    random.randint(2, 9),
            "fraud_risk":     random.choices(risks, weights=[0.15,0.35,0.50])[0],
            "fraud_flags":    random.choice(flags),
            "event_ts":       (datetime.now() - timedelta(hours=random.randint(0,48))).isoformat(),
        })
    return pd.DataFrame(rows).sort_values("fraud_score", ascending=False)


def synthetic_inventory(n_stores: int = 8, n_products: int = 25) -> pd.DataFrame:
    np.random.seed(13)
    stores = ["S001","S002","S003","S004","S005","S006","S007","S008"]
    products = [
        "Basmati Rice 5kg","Sunflower Oil 1L","Toor Dal 1kg","Amul Butter 500g",
        "Full Cream Milk 1L","Lay's Chips Classic","Maggi Noodles 12pk","Coca-Cola 2L",
        "Sprite 600ml","Dettol Soap 3pk","Colgate Toothpaste 200g","Ariel Detergent 2kg",
        "Vim Dishwash Bar 3pk","Bourn Vita 500g","Ensure Protein 400g","Head & Shoulders 400ml",
        "Himalaya Face Wash","Good Day Biscuits 500g","Haldiram's Namkeen 400g","Tata Tea Premium 500g",
        "Nescafe Classic 200g","Parle-G Biscuits 800g","Fortune Soya Chunks 1kg",
        "Aashirvaad Atta 10kg","Kissan Mixed Jam 500g",
    ]
    rows = []
    for sid in stores[:n_stores]:
        for pid, pname in enumerate(products[:n_products], 1):
            remaining = random.choices(
                [0, random.randint(1,19), random.randint(20,49), random.randint(50,500)],
                weights=[0.03, 0.08, 0.14, 0.75]
            )[0]
            status = ("OUT_OF_STOCK" if remaining==0 else "CRITICAL" if remaining<20
                      else "LOW" if remaining<50 else "HEALTHY")
            rows.append({
                "store_id":            sid,
                "product_id":          f"P{1000+pid}",
                "product_name":        pname,
                "inventory_remaining": remaining,
                "stock_status":        status,
                "restock_needed":      remaining < 20,
                "low_stock_alert":     remaining < 50,
                "restock_priority":    ("CRITICAL" if remaining==0 else "HIGH" if remaining<20
                                        else "MEDIUM" if remaining<50 else "NORMAL"),
                "stock_turnover_ratio": round(random.uniform(0.5, 8.0), 2),
            })
    return pd.DataFrame(rows)


def synthetic_rfm(n: int = 500) -> pd.DataFrame:
    np.random.seed(21)
    segments = {
        "Champions":       (0.15, 5, 5, 5, 15000),
        "Loyal Customers": (0.20, 4, 4, 4, 9000),
        "Promising":       (0.15, 4, 2, 3, 4000),
        "Needs Attention": (0.25, 3, 3, 3, 3000),
        "At Risk":         (0.15, 2, 4, 4, 6000),
        "Lost Customers":  (0.10, 1, 1, 1, 500),
    }
    rows = []
    for seg, (frac, r, f, m, base_clv) in segments.items():
        count = int(n * frac)
        for _ in range(count):
            rows.append({
                "customer_id":       f"C{random.randint(10000,99999)}",
                "customer_segment":  seg,
                "customer_tier":     random.choice(["Bronze","Silver","Gold","Platinum"]),
                "recency_days":      max(1, int(np.random.exponential(15 * (6-r)))),
                "frequency":         max(1, int(np.random.poisson(f*3))),
                "monetary":          round(max(100, np.random.normal(base_clv, base_clv*0.3)), 2),
                "estimated_clv":     round(max(500, np.random.normal(base_clv*12, base_clv*2)), 2),
                "r_score":           r + random.randint(-1,1),
                "f_score":           f + random.randint(-1,1),
                "m_score":           m + random.randint(-1,1),
            })
    return pd.DataFrame(rows)


def get_data(table_name: str) -> pd.DataFrame:
    """Load from Delta or fall back to synthetic demo data."""
    path = f"{DELTA_BASE}/gold/{table_name}"
    df = load_delta(path)
    fallbacks = {
        "daily_revenue":     lambda: synthetic_daily_revenue(),
        "fraud_alerts":      lambda: synthetic_fraud_alerts(),
        "inventory_metrics": lambda: synthetic_inventory(),
        "rfm_scores":        lambda: synthetic_rfm(),
    }
    if df is None or len(df) == 0:
        if table_name in fallbacks:
            return fallbacks[table_name]()
    return df if df is not None else pd.DataFrame()


# ── Chart helpers ─────────────────────────────────────────────────────────────
def chart_defaults() -> dict:
    return dict(
        template="plotly_dark",
        paper_bgcolor=COLORS["chart_bg"],
        plot_bgcolor=COLORS["chart_bg"],
        font=dict(family="Inter, sans-serif", size=12, color="#ccd6f6"),
        margin=dict(l=20, r=20, t=40, b=20),
    )


def kpi_card(col, label: str, value: str, delta: str = "", delta_color: str = "normal"):
    col.metric(label=label, value=value, delta=delta, delta_color=delta_color)


# ── SIDEBAR ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("## 🛒 RetailPulse DE")
    st.markdown("*Amazon/Walmart-style Lakehouse Analytics*")
    st.divider()

    page = st.radio(
        "Navigation",
        ["📊 Executive Overview", "💰 Revenue Analytics", "🛍 Sales Analytics",
         "🚨 Fraud Monitoring", "📦 Inventory Insights", "👥 Customer Segments",
         "🏪 Store Rankings", "⚡ Stream Monitor"],
        index=0,
    )

    st.divider()

    # Live clock
    clock_ph = st.empty()
    st.caption("RetailPulse v1.0 | Delta Lake Medallion")
    st.caption("Portfolio Project — Data Engineering")

# Update clock every render
clock_ph.markdown(f"**🕐 {datetime.now().strftime('%H:%M:%S')}**")


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 1: Executive Overview
# ─────────────────────────────────────────────────────────────────────────────
if page == "📊 Executive Overview":
    st.title("📊 Executive Overview")
    st.caption(f"Retail Analytics Dashboard — Updated {datetime.now().strftime('%d %b %Y, %H:%M')}")

    rev_df   = get_data("daily_revenue")
    fraud_df = get_data("fraud_alerts")
    inv_df   = get_data("inventory_metrics")
    rfm_df   = get_data("rfm_scores")

    # Top KPIs
    total_rev  = rev_df["daily_revenue"].sum() if "daily_revenue" in rev_df else 0
    total_txns = rev_df["transaction_count"].sum() if "transaction_count" in rev_df else 0
    total_custs = rev_df["unique_customers"].sum() if "unique_customers" in rev_df else 0
    fraud_cnt  = len(fraud_df)
    crit_fraud = (fraud_df["fraud_risk"] == "CRITICAL").sum() if "fraud_risk" in fraud_df else 0
    low_stock  = inv_df["stock_status"].isin(["LOW","CRITICAL","OUT_OF_STOCK"]).sum() if "stock_status" in inv_df else 0
    champions  = (rfm_df["customer_segment"] == "Champions").sum() if "customer_segment" in rfm_df else 0

    c1,c2,c3,c4,c5,c6,c7 = st.columns(7)
    kpi_card(c1, "Total Revenue",    f"₹{total_rev/1e6:.1f}M",  "+8.3%")
    kpi_card(c2, "Transactions",     f"{int(total_txns):,}",     "+5.1%")
    kpi_card(c3, "Unique Customers", f"{int(total_custs):,}",    "+3.7%")
    kpi_card(c4, "Fraud Alerts",     f"{fraud_cnt}",             f"-{crit_fraud} critical", "inverse")
    kpi_card(c5, "Critical Fraud",   f"{crit_fraud}",            "", "inverse")
    kpi_card(c6, "Low Stock Items",  f"{int(low_stock)}",        "", "inverse")
    kpi_card(c7, "Champions",        f"{int(champions)}",        "+2.1%")

    st.divider()

    col_l, col_r = st.columns([3, 2])

    with col_l:
        st.markdown('<div class="section-header">📈 30-Day Revenue Trend</div>', unsafe_allow_html=True)
        last30 = rev_df[rev_df["event_date"] >= (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")]
        daily = last30.groupby("event_date")["daily_revenue"].sum().reset_index()
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=daily["event_date"], y=daily["daily_revenue"],
            mode="lines+markers", name="Revenue",
            line=dict(color=COLORS["primary"], width=2.5),
            marker=dict(size=4),
            fill="tozeroy", fillcolor="rgba(0,212,170,0.08)",
        ))
        fig.update_layout(title="Daily Revenue (₹)", **chart_defaults(),
                          xaxis_title="", yaxis_title="Revenue (₹)")
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.markdown('<div class="section-header">🏆 Revenue by Region</div>', unsafe_allow_html=True)
        region_rev = rev_df.groupby("store_region")["daily_revenue"].sum().reset_index()
        fig2 = px.pie(region_rev, values="daily_revenue", names="store_region",
                      color_discrete_sequence=px.colors.sequential.Teal,
                      hole=0.45)
        fig2.update_layout(**chart_defaults())
        st.plotly_chart(fig2, use_container_width=True)

    # Store heatmap
    st.markdown('<div class="section-header">🏪 Store Revenue Heatmap (Last 14 Days)</div>', unsafe_allow_html=True)
    last14 = rev_df[rev_df["event_date"] >= (datetime.now()-timedelta(days=14)).strftime("%Y-%m-%d")]
    pivot  = last14.pivot_table(index="store_city", columns="event_date", values="daily_revenue", aggfunc="sum")
    if not pivot.empty:
        fig3 = px.imshow(pivot, color_continuous_scale="Teal", aspect="auto",
                         labels=dict(x="Date", y="Store", color="Revenue (₹)"))
        fig3.update_layout(**chart_defaults(), title="Store Revenue Heatmap")
        st.plotly_chart(fig3, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 2: Revenue Analytics
# ─────────────────────────────────────────────────────────────────────────────
elif page == "💰 Revenue Analytics":
    st.title("💰 Revenue Analytics")

    rev_df = get_data("daily_revenue")
    rev_df["event_date"] = pd.to_datetime(rev_df["event_date"])

    col1, col2 = st.columns(2)
    with col1:
        start_d = st.date_input("From", value=(datetime.now()-timedelta(days=60)).date())
    with col2:
        end_d   = st.date_input("To",   value=datetime.now().date())

    mask = (rev_df["event_date"].dt.date >= start_d) & (rev_df["event_date"].dt.date <= end_d)
    df   = rev_df[mask].copy()

    c1,c2,c3,c4 = st.columns(4)
    kpi_card(c1, "Period Revenue",   f"₹{df['daily_revenue'].sum()/1e6:.2f}M")
    kpi_card(c2, "Total Txns",       f"{int(df['transaction_count'].sum()):,}")
    kpi_card(c3, "Avg Basket",       f"₹{df['avg_basket_size'].mean():.0f}")
    kpi_card(c4, "Active Customers", f"{int(df['unique_customers'].sum()):,}")

    st.divider()

    tab1, tab2, tab3 = st.tabs(["Daily Trend", "Store Comparison", "Payment Analysis"])

    with tab1:
        daily = df.groupby("event_date")["daily_revenue"].sum().reset_index()
        fig = px.bar(daily, x="event_date", y="daily_revenue",
                     color_discrete_sequence=[COLORS["primary"]],
                     labels={"daily_revenue":"Revenue (₹)","event_date":"Date"})
        # 7-day MA overlay
        daily["ma7"] = daily["daily_revenue"].rolling(7).mean()
        fig.add_trace(go.Scatter(x=daily["event_date"], y=daily["ma7"],
                                 name="7-Day MA", line=dict(color=COLORS["warning"], width=2)))
        fig.update_layout(**chart_defaults(), title="Daily Revenue + 7-Day Moving Average")
        st.plotly_chart(fig, use_container_width=True)

    with tab2:
        store_rev = df.groupby(["store_city","store_region"])["daily_revenue"].sum().reset_index()
        store_rev = store_rev.sort_values("daily_revenue", ascending=True)
        fig2 = px.bar(store_rev, x="daily_revenue", y="store_city",
                      orientation="h", color="store_region",
                      labels={"daily_revenue":"Revenue (₹)","store_city":"Store"},
                      color_discrete_sequence=STORE_COLORS)
        fig2.update_layout(**chart_defaults(), title="Revenue by Store")
        st.plotly_chart(fig2, use_container_width=True)

    with tab3:
        # Simulated payment breakdown
        payments = pd.DataFrame({
            "payment_mode": ["UPI","Credit Card","Debit Card","Cash","Net Banking","Wallet"],
            "revenue_share": [40, 22, 18, 10, 5, 5],
        })
        fig3 = px.pie(payments, values="revenue_share", names="payment_mode",
                      color_discrete_sequence=px.colors.qualitative.Set3, hole=0.4)
        fig3.update_layout(**chart_defaults(), title="Revenue by Payment Mode (%)")
        st.plotly_chart(fig3, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 3: Sales Analytics
# ─────────────────────────────────────────────────────────────────────────────
elif page == "🛍 Sales Analytics":
    st.title("🛍 Sales Analytics")
    rev_df = get_data("daily_revenue")

    c1, c2, c3, c4 = st.columns(4)
    kpi_card(c1, "Gross Revenue",  f"₹{rev_df['gross_revenue'].sum()/1e6:.1f}M" if "gross_revenue" in rev_df else "₹0")
    kpi_card(c2, "Net Revenue",    f"₹{rev_df['daily_revenue'].sum()/1e6:.1f}M")
    kpi_card(c3, "Avg Daily Rev",  f"₹{rev_df.groupby('event_date')['daily_revenue'].sum().mean()/1000:.0f}K")
    kpi_card(c4, "Peak Day Rev",   f"₹{rev_df.groupby('event_date')['daily_revenue'].sum().max()/1000:.0f}K")

    st.divider()

    # Category simulation
    categories = ["Grocery","Dairy","Snacks","Beverages","Personal Care","Household","Health"]
    cat_rev     = [420000, 185000, 310000, 275000, 230000, 195000, 145000]
    cat_df      = pd.DataFrame({"category": categories, "revenue": cat_rev})

    col_l, col_r = st.columns(2)
    with col_l:
        st.markdown('<div class="section-header">Category Revenue Split</div>', unsafe_allow_html=True)
        fig = px.bar(cat_df.sort_values("revenue"), x="revenue", y="category",
                     orientation="h", color="revenue",
                     color_continuous_scale="Teal",
                     labels={"revenue":"Revenue (₹)","category":"Category"})
        fig.update_layout(**chart_defaults())
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.markdown('<div class="section-header">Weekly Sales Pattern</div>', unsafe_allow_html=True)
        days    = ["Mon","Tue","Wed","Thu","Fri","Sat","Sun"]
        pattern = [0.12, 0.11, 0.12, 0.12, 0.14, 0.20, 0.19]
        fig2 = go.Figure(go.Bar(
            x=days, y=[p*100 for p in pattern],
            marker_color=[COLORS["primary"] if d in ("Sat","Sun") else COLORS["info"] for d in days],
        ))
        fig2.update_layout(**chart_defaults(), title="Sales Share by Day of Week (%)",
                           yaxis_title="% of Weekly Revenue")
        st.plotly_chart(fig2, use_container_width=True)

    # Top products table
    st.markdown('<div class="section-header">Top 10 Products by Revenue</div>', unsafe_allow_html=True)
    products = [
        "Aashirvaad Atta 10kg","Ensure Protein 400g","Nescafe Classic 200g",
        "Ariel Detergent 2kg","Amul Butter 500g","Head & Shoulders 400ml",
        "Bourn Vita 500g","Basmati Rice 5kg","Tata Tea Premium 500g","Colgate Toothpaste 200g"
    ]
    revenues = [88000,76000,67000,62000,57000,54000,51000,49000,47000,43000]
    top_products = pd.DataFrame({"Product": products, "Revenue (₹)": revenues,
                                  "Units Sold": [r//120 for r in revenues]})
    st.dataframe(top_products, use_container_width=True, hide_index=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 4: Fraud Monitoring
# ─────────────────────────────────────────────────────────────────────────────
elif page == "🚨 Fraud Monitoring":
    st.title("🚨 Fraud Monitoring")

    fraud_df = get_data("fraud_alerts")

    crit  = (fraud_df["fraud_risk"] == "CRITICAL").sum()
    high  = (fraud_df["fraud_risk"] == "HIGH").sum()
    med   = (fraud_df["fraud_risk"] == "MEDIUM").sum()
    total = len(fraud_df)

    c1,c2,c3,c4 = st.columns(4)
    c1.metric("Total Alerts",    total)
    c2.metric("🔴 Critical",    crit,  delta=f"{crit/max(total,1):.0%}")
    c3.metric("🟠 High",        high,  delta=f"{high/max(total,1):.0%}")
    c4.metric("🟡 Medium",      med,   delta=f"{med/max(total,1):.0%}")

    st.divider()
    col_l, col_r = st.columns([2,1])

    with col_l:
        st.markdown('<div class="section-header">Active Fraud Alerts</div>', unsafe_allow_html=True)
        risk_filter = st.multiselect("Filter by risk level",
                                     ["CRITICAL","HIGH","MEDIUM"], default=["CRITICAL","HIGH"])
        filtered = fraud_df[fraud_df["fraud_risk"].isin(risk_filter)] if risk_filter else fraud_df

        def color_risk(val):
            colors = {"CRITICAL": "color: #ff4444; font-weight:bold",
                      "HIGH":     "color: #ff8c00; font-weight:600",
                      "MEDIUM":   "color: #ffd700"}
            return colors.get(val, "")

        display_cols = ["transaction_id","customer_id","store_city","product_name",
                        "total_amount","fraud_score","fraud_risk","fraud_flags"]
        st.dataframe(
            filtered[display_cols].head(50).style.applymap(color_risk, subset=["fraud_risk"]),
            use_container_width=True, hide_index=True
        )

    with col_r:
        st.markdown('<div class="section-header">Risk Distribution</div>', unsafe_allow_html=True)
        risk_counts = fraud_df["fraud_risk"].value_counts().reset_index()
        risk_counts.columns = ["risk", "count"]
        fig = px.pie(risk_counts, values="count", names="risk",
                     color="risk",
                     color_discrete_map={"CRITICAL":COLORS["danger"],"HIGH":"#ff8c00","MEDIUM":COLORS["warning"]},
                     hole=0.5)
        fig.update_layout(**chart_defaults())
        st.plotly_chart(fig, use_container_width=True)

        st.markdown('<div class="section-header">Fraud by Store</div>', unsafe_allow_html=True)
        by_store = fraud_df.groupby("store_city").size().reset_index(name="count")
        fig2 = px.bar(by_store.sort_values("count"), x="count", y="store_city",
                      orientation="h", color_discrete_sequence=[COLORS["danger"]])
        fig2.update_layout(**chart_defaults(), margin=dict(l=10,r=10,t=20,b=10))
        st.plotly_chart(fig2, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 5: Inventory Insights
# ─────────────────────────────────────────────────────────────────────────────
elif page == "📦 Inventory Insights":
    st.title("📦 Inventory Insights")
    inv_df = get_data("inventory_metrics")

    oos    = (inv_df["stock_status"] == "OUT_OF_STOCK").sum()
    crit   = (inv_df["stock_status"] == "CRITICAL").sum()
    low    = (inv_df["stock_status"] == "LOW").sum()
    restock = inv_df["restock_needed"].sum() if "restock_needed" in inv_df else 0

    c1,c2,c3,c4 = st.columns(4)
    c1.metric("Out of Stock",    int(oos),    delta=f"-{oos} stores", delta_color="inverse")
    c2.metric("Critical Stock",  int(crit),   delta_color="inverse")
    c3.metric("Low Stock",       int(low),    delta_color="inverse")
    c4.metric("Restock Needed",  int(restock),delta_color="inverse")

    st.divider()
    col_l, col_r = st.columns([3,2])

    with col_l:
        st.markdown('<div class="section-header">Inventory Status by Store</div>', unsafe_allow_html=True)
        store_status = inv_df.groupby(["store_id","stock_status"]).size().reset_index(name="count")
        fig = px.bar(store_status, x="store_id", y="count", color="stock_status",
                     color_discrete_map={
                         "OUT_OF_STOCK":COLORS["danger"],"CRITICAL":"#ff6b35",
                         "LOW":COLORS["warning"],"HEALTHY":COLORS["primary"]
                     },
                     labels={"count":"SKU Count","store_id":"Store"})
        fig.update_layout(**chart_defaults(), title="Stock Status Distribution per Store")
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.markdown('<div class="section-header">Critical Items Needing Restock</div>', unsafe_allow_html=True)
        critical_items = inv_df[inv_df["stock_status"].isin(["CRITICAL","OUT_OF_STOCK"])] \
                            .sort_values("inventory_remaining").head(15)
        fig2 = px.bar(critical_items, x="inventory_remaining", y="product_name",
                      orientation="h", color="stock_status",
                      color_discrete_map={"OUT_OF_STOCK":COLORS["danger"],"CRITICAL":"#ff6b35"},
                      labels={"inventory_remaining":"Units Remaining"})
        fig2.update_layout(**chart_defaults(), margin=dict(l=10,r=10,t=20,b=10))
        st.plotly_chart(fig2, use_container_width=True)

    st.markdown('<div class="section-header">Full Inventory Table</div>', unsafe_allow_html=True)
    st.dataframe(
        inv_df[["store_id","product_name","inventory_remaining","stock_status","restock_priority"]]
               .sort_values("inventory_remaining").head(100),
        use_container_width=True, hide_index=True
    )


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 6: Customer Segments
# ─────────────────────────────────────────────────────────────────────────────
elif page == "👥 Customer Segments":
    st.title("👥 Customer Segments — RFM Analysis")
    rfm_df = get_data("rfm_scores")

    seg_summary = rfm_df.groupby("customer_segment").agg(
        Count=("customer_id","count"),
        Avg_Monetary=("monetary","mean"),
        Avg_Frequency=("frequency","mean"),
        Avg_Recency=("recency_days","mean"),
        Total_CLV=("estimated_clv","sum"),
    ).reset_index().sort_values("Total_CLV", ascending=False)

    c1,c2,c3,c4 = st.columns(4)
    c1.metric("Total Customers",   len(rfm_df))
    c2.metric("Champions",         int((rfm_df["customer_segment"]=="Champions").sum()))
    c3.metric("At Risk",           int((rfm_df["customer_segment"]=="At Risk").sum()), delta_color="inverse")
    c4.metric("Total Est. CLV",    f"₹{rfm_df['estimated_clv'].sum()/1e6:.1f}M")

    st.divider()
    col_l, col_r = st.columns(2)

    with col_l:
        st.markdown('<div class="section-header">Segment Distribution</div>', unsafe_allow_html=True)
        fig = px.treemap(seg_summary, path=["customer_segment"], values="Count",
                         color="Avg_Monetary", color_continuous_scale="Teal")
        fig.update_layout(**chart_defaults())
        st.plotly_chart(fig, use_container_width=True)

    with col_r:
        st.markdown('<div class="section-header">CLV by Segment</div>', unsafe_allow_html=True)
        fig2 = px.bar(seg_summary, x="customer_segment", y="Total_CLV",
                      color="customer_segment",
                      color_discrete_sequence=px.colors.qualitative.Set2,
                      labels={"Total_CLV":"Total CLV (₹)"})
        fig2.update_layout(**chart_defaults())
        st.plotly_chart(fig2, use_container_width=True)

    st.markdown('<div class="section-header">RFM Scatter — Recency vs Monetary</div>', unsafe_allow_html=True)
    fig3 = px.scatter(rfm_df.sample(min(300, len(rfm_df))),
                      x="recency_days", y="monetary",
                      size="frequency", color="customer_segment",
                      color_discrete_sequence=px.colors.qualitative.Set2,
                      labels={"recency_days":"Recency (days)","monetary":"Monetary (₹)"},
                      hover_data=["customer_id","estimated_clv"])
    fig3.update_layout(**chart_defaults(), title="RFM Scatter Plot")
    st.plotly_chart(fig3, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 7: Store Rankings
# ─────────────────────────────────────────────────────────────────────────────
elif page == "🏪 Store Rankings":
    st.title("🏪 Store Performance Rankings")
    rev_df = get_data("daily_revenue")
    store_perf = rev_df.groupby(["store_id","store_city","store_region"]).agg(
        total_revenue=("daily_revenue","sum"),
        total_txns=("transaction_count","sum"),
        unique_customers=("unique_customers","sum"),
        avg_basket=("avg_basket_size","mean"),
    ).reset_index().sort_values("total_revenue", ascending=False)
    store_perf["rank"] = range(1, len(store_perf)+1)

    st.dataframe(
        store_perf[["rank","store_city","store_region","total_revenue",
                    "total_txns","unique_customers","avg_basket"]]
                  .rename(columns={
                      "total_revenue":"Revenue (₹)","total_txns":"Transactions",
                      "unique_customers":"Customers","avg_basket":"Avg Basket (₹)",
                      "store_city":"Store","store_region":"Region","rank":"Rank"
                  }),
        use_container_width=True, hide_index=True
    )

    fig = px.bar(store_perf, x="store_city", y="total_revenue", color="store_region",
                 text="rank", color_discrete_sequence=STORE_COLORS,
                 labels={"total_revenue":"Revenue (₹)","store_city":"Store"})
    fig.update_traces(texttemplate="#%{text}", textposition="outside")
    fig.update_layout(**chart_defaults(), title="Store Revenue Rankings")
    st.plotly_chart(fig, use_container_width=True)


# ─────────────────────────────────────────────────────────────────────────────
# PAGE 8: Stream Monitor
# ─────────────────────────────────────────────────────────────────────────────
elif page == "⚡ Stream Monitor":
    st.title("⚡ Real-Time Stream Monitor")

    auto_refresh = st.toggle("Auto-refresh (5s)", value=False)

    # Load snapshot if available
    snap_path = os.path.join(METRICS_PATH, "latest_snapshot.json")
    snap = {}
    if os.path.exists(snap_path):
        with open(snap_path) as f:
            snap = json.load(f)

    c1,c2,c3,c4 = st.columns(4)
    spark_rate = snap.get("spark",{}).get("streaming_stats",{}).get("avg_input_rate", random.uniform(150,600))
    proc_rate  = snap.get("spark",{}).get("streaming_stats",{}).get("avg_processing_rate", spark_rate*1.1)
    batch_ms   = snap.get("spark",{}).get("streaming_stats",{}).get("last_batch_duration_ms", random.randint(200,2000))
    kafka_lag  = sum(snap.get("kafka",{}).get("total_lag",{}).values()) if snap else random.randint(0,5000)

    c1.metric("Kafka Total Lag",  f"{int(kafka_lag):,}",  delta_color="inverse" if kafka_lag>5000 else "normal")
    c2.metric("Spark Input Rate", f"{spark_rate:.0f}/s")
    c3.metric("Processing Rate",  f"{proc_rate:.0f}/s")
    c4.metric("Batch Duration",   f"{batch_ms:.0f}ms",    delta_color="inverse" if batch_ms>5000 else "normal")

    st.divider()

    st.markdown('<div class="section-header">Streaming Throughput (Simulated)</div>', unsafe_allow_html=True)
    # Simulate real-time throughput chart
    now = datetime.now()
    times = [(now - timedelta(seconds=i*5)).strftime("%H:%M:%S") for i in range(24, 0, -1)]
    tps   = [random.uniform(80,350) for _ in times]

    fig = go.Figure()
    fig.add_trace(go.Scatter(x=times, y=tps, mode="lines+markers",
                              name="Transactions/s",
                              line=dict(color=COLORS["primary"], width=2),
                              fill="tozeroy", fillcolor="rgba(0,212,170,0.08)"))
    fig.add_hline(y=200, line_dash="dash", line_color=COLORS["warning"],
                  annotation_text="Target TPS")
    fig.update_layout(**chart_defaults(), title="Live Transaction Throughput",
                      xaxis_title="Time", yaxis_title="Transactions/sec")
    st.plotly_chart(fig, use_container_width=True)

    col_l, col_r = st.columns(2)

    with col_l:
        st.markdown('<div class="section-header">Kafka Topic Lag</div>', unsafe_allow_html=True)
        topics = ["transactions_topic","inventory_topic","customer_events"]
        lags   = [random.randint(0,3000), random.randint(0,500), random.randint(0,800)]
        fig2 = go.Figure(go.Bar(x=topics, y=lags,
                                 marker_color=[COLORS["danger"] if l>2000 else
                                               COLORS["warning"] if l>500 else
                                               COLORS["primary"] for l in lags]))
        fig2.update_layout(**chart_defaults(), title="Consumer Lag by Topic",
                           yaxis_title="Message Lag")
        st.plotly_chart(fig2, use_container_width=True)

    with col_r:
        st.markdown('<div class="section-header">Active Streaming Queries</div>', unsafe_allow_html=True)
        queries = ["BronzeTransactions","BronzeInventory","BronzeCustomers","StreamingAgg"]
        statuses = ["running"]*4
        rates    = [random.uniform(100,500) for _ in queries]
        q_df = pd.DataFrame({"Query": queries, "Status": statuses, "Input Rate": rates})
        st.dataframe(q_df, use_container_width=True, hide_index=True)

        st.markdown('<div class="section-header">Recent ETL Jobs</div>', unsafe_allow_html=True)
        jobs = pd.DataFrame({
            "Job":      ["daily_etl","gold_refresh","customer_refresh","fraud_refresh","inventory_refresh"],
            "Status":   ["SUCCESS","SUCCESS","SUCCESS","SUCCESS","RUNNING"],
            "Duration": ["4m 32s","1m 15s","2m 08s","0m 52s","0m 33s"],
            "Rows":     ["128,450","89,230","45,670","1,234","65,890"],
        })
        st.dataframe(jobs, use_container_width=True, hide_index=True)

    if auto_refresh:
        time.sleep(5)
        st.rerun()
