"""
RetailPulse DE Platform
FastAPI Analytics Serving Layer — Exposes Gold Delta tables via REST API
Endpoints: /sales, /customer-segments, /fraud-alerts, /inventory, /revenue
"""

import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Optional

import pandas as pd
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("RetailPulseAPI")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")

# ── Pydantic models ───────────────────────────────────────────────────────────
class HealthResponse(BaseModel):
    status: str
    timestamp: str
    version: str

class SalesSummaryItem(BaseModel):
    event_date: str
    product_category: str
    store_region: str
    category_revenue: float
    txn_count: int
    units_sold: int
    avg_unit_price: float
    revenue_rank: int

class CustomerSegmentItem(BaseModel):
    customer_segment: str
    customer_count: int
    avg_monetary: float
    avg_frequency: float
    avg_recency_days: float
    total_clv: float

class FraudAlertItem(BaseModel):
    transaction_id: str
    customer_id: str
    store_city: str
    product_name: str
    total_amount: float
    fraud_score: int
    fraud_risk: str
    fraud_flags: str
    event_ts: str

class InventoryItem(BaseModel):
    store_id: str
    product_id: str
    product_name: str
    inventory_remaining: int
    stock_status: str
    restock_priority: str
    stock_turnover_ratio: float
    days_of_supply: Optional[float]

class RevenueItem(BaseModel):
    event_date: str
    store_id: str
    store_city: str
    store_region: str
    daily_revenue: float
    transaction_count: int
    unique_customers: int
    avg_basket_size: float

class StorePerformanceItem(BaseModel):
    store_id: str
    store_city: str
    store_region: str
    total_revenue: float
    total_transactions: int
    total_customers: int
    avg_transaction_value: float
    revenue_rank: int

class APIResponse(BaseModel):
    success: bool
    count: int
    data: list
    timestamp: str


# ── Delta reader helper ───────────────────────────────────────────────────────
def read_delta_as_df(table_path: str, filters: dict | None = None) -> pd.DataFrame:
    """Read Delta table as pandas DataFrame using deltalake (no Spark needed for API)."""
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(table_path)
        df = dt.to_pandas()
        if filters:
            for col, val in filters.items():
                if val is not None and col in df.columns:
                    df = df[df[col] == val]
        return df
    except ImportError:
        # Fallback: try reading parquet files directly
        import glob
        parquet_files = glob.glob(f"{table_path}/**/*.parquet", recursive=True)
        if not parquet_files:
            raise HTTPException(status_code=503, detail=f"No data found at {table_path}. Run ETL first.")
        return pd.concat([pd.read_parquet(f) for f in parquet_files[:20]], ignore_index=True)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Data layer unavailable: {str(e)}")


def to_api_response(df: pd.DataFrame, limit: int = 1000) -> APIResponse:
    df = df.head(limit)
    # Convert timestamps and dates to strings for JSON serialization
    for col in df.select_dtypes(include=["datetime64[ns]", "datetime64[us]"]).columns:
        df[col] = df[col].astype(str)
    records = df.fillna("").to_dict(orient="records")
    return APIResponse(
        success=True,
        count=len(records),
        data=records,
        timestamp=datetime.now().isoformat(),
    )


# ── App setup ─────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("RetailPulse API starting up...")
    yield
    logger.info("RetailPulse API shutting down.")

app = FastAPI(
    title="RetailPulse Analytics API",
    description="Serving Gold layer analytics for RetailPulse DE Platform",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.get("/health", response_model=HealthResponse)
def health_check():
    return HealthResponse(
        status="healthy",
        timestamp=datetime.now().isoformat(),
        version="1.0.0",
    )


@app.get("/revenue", response_model=APIResponse)
def get_revenue(
    store_id:   Optional[str]  = Query(None, description="Filter by store ID"),
    start_date: Optional[date] = Query(None, description="Start date YYYY-MM-DD"),
    end_date:   Optional[date] = Query(None, description="End date YYYY-MM-DD"),
    limit:      int            = Query(100, le=5000),
):
    """Daily revenue by store with optional date and store filters."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/daily_revenue")

    if store_id:
        df = df[df["store_id"] == store_id]
    if start_date:
        df = df[df["event_date"] >= str(start_date)]
    if end_date:
        df = df[df["event_date"] <= str(end_date)]

    df = df.sort_values("event_date", ascending=False)
    return to_api_response(df, limit)


@app.get("/sales", response_model=APIResponse)
def get_sales(
    category:   Optional[str] = Query(None, description="Product category"),
    region:     Optional[str] = Query(None, description="Store region"),
    start_date: Optional[date] = Query(None),
    end_date:   Optional[date] = Query(None),
    limit:      int            = Query(100, le=5000),
):
    """Sales summary by product category and region."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/sales_summary")

    if category:
        df = df[df["product_category"].str.lower() == category.lower()]
    if region:
        df = df[df["store_region"].str.lower() == region.lower()]
    if start_date:
        df = df[df["event_date"] >= str(start_date)]
    if end_date:
        df = df[df["event_date"] <= str(end_date)]

    df = df.sort_values(["event_date", "revenue_rank"])
    return to_api_response(df, limit)


@app.get("/customer-segments", response_model=APIResponse)
def get_customer_segments(
    segment: Optional[str] = Query(None, description="Segment name (Champions, Loyal, etc.)"),
    limit:   int           = Query(100, le=5000),
):
    """Customer segments with RFM metrics."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/customer_segments")

    if segment:
        df = df[df["customer_segment"].str.lower() == segment.lower()]

    df = df.sort_values("total_clv", ascending=False)
    return to_api_response(df, limit)


@app.get("/rfm", response_model=APIResponse)
def get_rfm(
    segment:   Optional[str] = Query(None),
    tier:      Optional[str] = Query(None, description="Customer tier"),
    limit:     int           = Query(200, le=5000),
):
    """Full RFM scores per customer."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/rfm_scores")

    if segment:
        df = df[df["customer_segment"] == segment]
    if tier:
        df = df[df["customer_tier"].str.upper() == tier.upper()]

    df = df.sort_values("estimated_clv", ascending=False)
    return to_api_response(df, limit)


@app.get("/fraud-alerts", response_model=APIResponse)
def get_fraud_alerts(
    risk_level: Optional[str] = Query(None, description="CRITICAL / HIGH / MEDIUM"),
    store_id:   Optional[str] = Query(None),
    limit:      int           = Query(200, le=5000),
):
    """Fraud alerts from Gold fraud detection pipeline."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/fraud_alerts")

    if risk_level:
        df = df[df["fraud_risk"] == risk_level.upper()]
    if store_id:
        df = df[df["store_id"] == store_id]

    df = df.sort_values("fraud_score", ascending=False)
    return to_api_response(df, limit)


@app.get("/inventory", response_model=APIResponse)
def get_inventory(
    store_id:          Optional[str] = Query(None),
    low_stock_only:    bool          = Query(False, description="Return only low/critical stock"),
    restock_needed:    bool          = Query(False),
    limit:             int           = Query(200, le=5000),
):
    """Inventory metrics with stock status and restock indicators."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/inventory_metrics")

    if store_id:
        df = df[df["store_id"] == store_id]
    if low_stock_only:
        df = df[df["stock_status"].isin(["LOW", "CRITICAL", "OUT_OF_STOCK"])]
    if restock_needed:
        df = df[df["restock_needed"] == True]

    df = df.sort_values("inventory_remaining")
    return to_api_response(df, limit)


@app.get("/store-performance", response_model=APIResponse)
def get_store_performance(
    region: Optional[str] = Query(None),
    limit:  int           = Query(50, le=500),
):
    """Store performance rankings."""
    df = read_delta_as_df(f"{DELTA_BASE}/gold/store_performance")

    if region:
        df = df[df["store_region"].str.lower() == region.lower()]

    df = df.sort_values("revenue_rank")
    return to_api_response(df, limit)


@app.get("/kpi-summary")
def get_kpi_summary():
    """Executive KPI summary — aggregated view across all Gold tables."""
    try:
        rev_df  = read_delta_as_df(f"{DELTA_BASE}/gold/daily_revenue")
        fraud_df = read_delta_as_df(f"{DELTA_BASE}/gold/fraud_alerts")
        inv_df  = read_delta_as_df(f"{DELTA_BASE}/gold/inventory_metrics")
        seg_df  = read_delta_as_df(f"{DELTA_BASE}/gold/customer_segments")

        total_revenue      = float(rev_df["daily_revenue"].sum()) if "daily_revenue" in rev_df else 0
        total_transactions = int(rev_df["transaction_count"].sum()) if "transaction_count" in rev_df else 0
        total_customers    = int(rev_df["unique_customers"].sum()) if "unique_customers" in rev_df else 0
        fraud_count        = len(fraud_df)
        critical_fraud     = int((fraud_df["fraud_risk"] == "CRITICAL").sum()) if "fraud_risk" in fraud_df else 0
        low_stock_count    = int(inv_df["stock_status"].isin(["LOW","CRITICAL","OUT_OF_STOCK"]).sum()) if "stock_status" in inv_df else 0
        champions          = int(seg_df[seg_df["customer_segment"] == "Champions"]["customer_count"].sum()) if "customer_segment" in seg_df else 0

        return JSONResponse({
            "success": True,
            "timestamp": datetime.now().isoformat(),
            "kpis": {
                "total_revenue":      round(total_revenue, 2),
                "total_transactions": total_transactions,
                "total_customers":    total_customers,
                "fraud_alerts":       fraud_count,
                "critical_fraud":     critical_fraud,
                "low_stock_items":    low_stock_count,
                "champion_customers": champions,
            }
        })
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"KPI summary unavailable: {str(e)}")


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("API_PORT", 8000)),
        reload=False,
        log_level="info",
    )
