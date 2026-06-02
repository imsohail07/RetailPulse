# Databricks notebook source
# MAGIC %md
# MAGIC # RetailPulse DE Platform — Databricks Community Edition Notebook
# MAGIC ## Bronze → Silver → Gold Full Pipeline
# MAGIC ### Cluster: DBR 14.3 LTS (Spark 3.5.1, Python 3.11)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 0. Setup & Configuration

# COMMAND ----------
# Install Delta Lake (already on DBR 14.3 LTS, just confirming)
# dbutils.library.installPyPI("delta-spark", "3.1.0")  # Only if not on LTS

import os
from datetime import datetime, timedelta

# Set Delta base path (use DBFS on Databricks)
DELTA_BASE = "dbfs:/retailpulse/delta"
CHECKPOINT_BASE = "dbfs:/retailpulse/checkpoints"

# Spark config for Delta
spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

print(f"Spark version : {spark.version}")
print(f"Delta base    : {DELTA_BASE}")
print(f"Run timestamp : {datetime.now().isoformat()}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Generate Synthetic POS Data (Databricks CE — no external Kafka)

# COMMAND ----------
import json, random, uuid
from datetime import datetime, timezone
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Reference data identical to pos_generator.py
STORES = [
    {"store_id": "S001", "city": "Hyderabad", "state": "TG", "region": "South"},
    {"store_id": "S002", "city": "Bangalore",  "state": "KA", "region": "South"},
    {"store_id": "S003", "city": "Mumbai",     "state": "MH", "region": "West"},
    {"store_id": "S004", "city": "Delhi",      "state": "DL", "region": "North"},
    {"store_id": "S005", "city": "Chennai",    "state": "TN", "region": "South"},
    {"store_id": "S006", "city": "Pune",       "state": "MH", "region": "West"},
    {"store_id": "S007", "city": "Kolkata",    "state": "WB", "region": "East"},
    {"store_id": "S008", "city": "Ahmedabad",  "state": "GJ", "region": "West"},
]
PRODUCTS = [
    {"product_id": "P1001", "name": "Basmati Rice 5kg",        "category": "Grocery",      "base_price": 349.00},
    {"product_id": "P1002", "name": "Sunflower Oil 1L",        "category": "Grocery",      "base_price": 135.00},
    {"product_id": "P1003", "name": "Toor Dal 1kg",            "category": "Grocery",      "base_price": 165.00},
    {"product_id": "P1004", "name": "Amul Butter 500g",        "category": "Dairy",        "base_price": 285.00},
    {"product_id": "P1005", "name": "Full Cream Milk 1L",      "category": "Dairy",        "base_price": 68.00},
    {"product_id": "P1006", "name": "Lay's Chips Classic",     "category": "Snacks",       "base_price": 20.00},
    {"product_id": "P1007", "name": "Maggi Noodles 12pk",      "category": "Snacks",       "base_price": 144.00},
    {"product_id": "P1008", "name": "Coca-Cola 2L",            "category": "Beverages",    "base_price": 95.00},
    {"product_id": "P1009", "name": "Sprite 600ml",            "category": "Beverages",    "base_price": 40.00},
    {"product_id": "P1010", "name": "Dettol Soap 3pk",         "category": "Personal Care","base_price": 98.00},
    {"product_id": "P1011", "name": "Colgate Toothpaste 200g", "category": "Personal Care","base_price": 75.00},
    {"product_id": "P1012", "name": "Ariel Detergent 2kg",     "category": "Household",    "base_price": 380.00},
    {"product_id": "P1013", "name": "Vim Dishwash Bar 3pk",    "category": "Household",    "base_price": 72.00},
    {"product_id": "P1014", "name": "Bourn Vita 500g",         "category": "Health",       "base_price": 290.00},
    {"product_id": "P1015", "name": "Ensure Protein 400g",     "category": "Health",       "base_price": 890.00},
]
PAYMENT_MODES = ["UPI", "Credit Card", "Debit Card", "Cash", "Net Banking", "Wallet"]
PAYMENT_WEIGHTS = [0.40, 0.22, 0.18, 0.10, 0.05, 0.05]
CUSTOMER_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]

_inventory = {f"{s['store_id']}_{p['product_id']}": random.randint(50, 500)
              for s in STORES for p in PRODUCTS}

def generate_transactions(n: int = 5000, days_back: int = 30) -> list[dict]:
    """Generate n realistic POS transactions spread across last days_back days."""
    rows = []
    for _ in range(n):
        store   = random.choice(STORES)
        product = random.choice(PRODUCTS)
        qty     = random.choices([1,2,3,4,5,6], weights=[0.40,0.25,0.15,0.08,0.06,0.06])[0]
        price   = round(product["base_price"] * random.uniform(0.97, 1.03), 2)
        amount  = round(price * qty, 2)
        key     = f"{store['store_id']}_{product['product_id']}"
        _inventory[key] = max(0, _inventory.get(key, 100) - qty)
        ts = datetime.now(timezone.utc) - timedelta(
            days=random.uniform(0, days_back),
            hours=random.uniform(0, 23),
            minutes=random.uniform(0, 59)
        )
        rows.append({
            "transaction_id":      str(uuid.uuid4()),
            "store_id":            store["store_id"],
            "store_city":          store["city"],
            "store_state":         store["state"],
            "store_region":        store["region"],
            "product_id":          product["product_id"],
            "product_name":        product["name"],
            "product_category":    product["category"],
            "customer_id":         f"C{random.randint(10000,99999)}",
            "customer_tier":       random.choice(CUSTOMER_TIERS),
            "timestamp":           ts.isoformat(),
            "event_date":          ts.strftime("%Y-%m-%d"),
            "event_hour":          ts.hour,
            "qty":                 qty,
            "unit_price":          price,
            "total_amount":        amount,
            "payment_mode":        random.choices(PAYMENT_MODES, weights=PAYMENT_WEIGHTS)[0],
            "inventory_remaining": _inventory[key],
            "discount_applied":    round(random.uniform(0, 0.15), 3),
            "is_return":           random.random() < 0.02,
            "cashier_id":          f"EMP{random.randint(1000,9999)}",
            "terminal_id":         f"POS{random.randint(1,20):02d}",
            "schema_version":      "1.0",
        })
    return rows

# Generate 10,000 transactions
print("Generating 10,000 synthetic POS transactions...")
txn_data = generate_transactions(n=10000, days_back=30)
print(f"Generated: {len(txn_data):,} transactions")
print(f"Sample: {json.dumps(txn_data[0], indent=2)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Write to Bronze Delta Layer

# COMMAND ----------
from pyspark.sql.types import (StructType, StructField, StringType,
                                IntegerType, DoubleType, BooleanType)

TXN_SCHEMA = StructType([
    StructField("transaction_id",      StringType(),  False),
    StructField("store_id",            StringType(),  False),
    StructField("store_city",          StringType(),  True),
    StructField("store_state",         StringType(),  True),
    StructField("store_region",        StringType(),  True),
    StructField("product_id",          StringType(),  False),
    StructField("product_name",        StringType(),  True),
    StructField("product_category",    StringType(),  True),
    StructField("customer_id",         StringType(),  False),
    StructField("customer_tier",       StringType(),  True),
    StructField("timestamp",           StringType(),  False),
    StructField("event_date",          StringType(),  True),
    StructField("event_hour",          IntegerType(), True),
    StructField("qty",                 IntegerType(),  False),
    StructField("unit_price",          DoubleType(),  False),
    StructField("total_amount",        DoubleType(),  False),
    StructField("payment_mode",        StringType(),  True),
    StructField("inventory_remaining", IntegerType(), True),
    StructField("discount_applied",    DoubleType(),  True),
    StructField("is_return",           BooleanType(), True),
    StructField("cashier_id",          StringType(),  True),
    StructField("terminal_id",         StringType(),  True),
    StructField("schema_version",      StringType(),  True),
])

# Convert to Spark DataFrame
txn_df_raw = spark.createDataFrame(txn_data, schema=TXN_SCHEMA)

# Add Bronze metadata columns
bronze_txn = (txn_df_raw
    .withColumn("event_ts",    F.to_timestamp("timestamp"))
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("_year",       F.year("event_ts"))
    .withColumn("_month",      F.month("event_ts"))
    .withColumn("_day",        F.dayofmonth("event_ts"))
)

BRONZE_TXN_PATH = f"{DELTA_BASE}/bronze/transactions"
(bronze_txn.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("_year", "_month", "_day")
    .save(BRONZE_TXN_PATH))

print(f"Bronze transactions written: {bronze_txn.count():,} rows")
print(f"Path: {BRONZE_TXN_PATH}")
display(bronze_txn.limit(5))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Silver Transformation

# COMMAND ----------
from pyspark.sql.window import Window

# Read Bronze
bronze_df = spark.read.format("delta").load(BRONZE_TXN_PATH)
print(f"Bronze rows: {bronze_df.count():,}")

# === CLEANING ===
silver_df = (bronze_df
    # Null drops on mandatory fields
    .dropna(subset=["transaction_id","store_id","product_id","customer_id"])
    # Business rule filters
    .filter(
        (F.col("unit_price") > 0) & (F.col("unit_price") < 100000) &
        (F.col("qty") > 0)        & (F.col("qty") < 200) &
        (F.col("total_amount") > 0)
    )
    # Normalize strings
    .withColumn("payment_mode",     F.trim(F.upper("payment_mode")))
    .withColumn("product_category", F.trim("product_category"))
    .withColumn("store_city",       F.trim("store_city"))
    .withColumn("customer_tier",    F.trim(F.upper("customer_tier")))
    # Derived columns
    .withColumn("net_amount",    F.round(F.col("total_amount") * (1 - F.col("discount_applied")), 2))
    .withColumn("day_of_week",   F.dayofweek("event_ts"))
    .withColumn("is_weekend",    F.when(F.col("day_of_week").isin(1, 7), True).otherwise(False))
    .withColumn("processing_date", F.to_date("ingested_at"))
    # Deduplication — keep latest per transaction_id
    .withColumn("_row_num",
        F.row_number().over(
            Window.partitionBy("transaction_id").orderBy(F.desc("ingested_at"))
        )
    )
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
    # Quality flag
    .withColumn("silver_processed_at", F.current_timestamp())
    .withColumn("data_quality_flag",   F.lit("PASSED"))
)

SILVER_TXN_PATH = f"{DELTA_BASE}/silver/transactions"
(silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(SILVER_TXN_PATH))

print(f"Silver rows: {silver_df.count():,} (dropped {bronze_df.count() - silver_df.count()} records)")
display(silver_df.select(
    "transaction_id","store_city","product_name","qty","unit_price","net_amount",
    "payment_mode","customer_tier","is_weekend","data_quality_flag"
).limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Gold Layer — All 7 Marts

# COMMAND ----------
txn = spark.read.format("delta").load(SILVER_TXN_PATH)
print(f"Silver transactions available for Gold: {txn.count():,}")

# ── Gold 1: Daily Revenue ────────────────────────────────────────────────────
daily_revenue = (txn
    .filter(~F.col("is_return"))
    .groupBy("event_date", "store_id", "store_city", "store_region")
    .agg(
        F.sum("net_amount").alias("daily_revenue"),
        F.sum("total_amount").alias("gross_revenue"),
        F.count("transaction_id").alias("transaction_count"),
        F.sum("qty").alias("units_sold"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.avg("net_amount").alias("avg_basket_size"),
    )
    .withColumn("computed_at", F.current_timestamp())
)
(daily_revenue.write.format("delta").mode("overwrite")
    .option("overwriteSchema","true")
    .partitionBy("event_date")
    .save(f"{DELTA_BASE}/gold/daily_revenue"))
print(f"daily_revenue: {daily_revenue.count():,} rows")
display(daily_revenue.orderBy(F.desc("daily_revenue")).limit(5))

# COMMAND ----------
# ── Gold 2: Store Performance ─────────────────────────────────────────────────
from pyspark.sql.window import Window

store_perf = (txn
    .filter(~F.col("is_return"))
    .groupBy("store_id","store_city","store_state","store_region")
    .agg(
        F.sum("net_amount").alias("total_revenue"),
        F.count("transaction_id").alias("total_transactions"),
        F.countDistinct("customer_id").alias("total_customers"),
        F.sum("qty").alias("total_units_sold"),
        F.avg("net_amount").alias("avg_transaction_value"),
    )
    .withColumn("revenue_rank",
        F.rank().over(Window.orderBy(F.desc("total_revenue"))))
    .withColumn("computed_at", F.current_timestamp())
)
(store_perf.write.format("delta").mode("overwrite")
    .option("overwriteSchema","true")
    .save(f"{DELTA_BASE}/gold/store_performance"))
print(f"store_performance: {store_perf.count()} rows")
display(store_perf.orderBy("revenue_rank"))

# COMMAND ----------
# ── Gold 3: RFM Segmentation ──────────────────────────────────────────────────
reference_date = F.current_date()

rfm_raw = (txn
    .filter(~F.col("is_return"))
    .groupBy("customer_id","customer_tier")
    .agg(
        F.datediff(reference_date, F.max(F.to_date("event_ts"))).alias("recency_days"),
        F.count("transaction_id").alias("frequency"),
        F.sum("net_amount").alias("monetary"),
        F.avg("net_amount").alias("avg_order_value"),
        F.max(F.to_date("event_ts")).alias("last_purchase_date"),
    )
)

r_w = Window.orderBy("recency_days")
f_w = Window.orderBy("frequency")
m_w = Window.orderBy("monetary")

rfm_scored = (rfm_raw
    .withColumn("r_score", 6 - F.ntile(5).over(r_w))
    .withColumn("f_score", F.ntile(5).over(f_w))
    .withColumn("m_score", F.ntile(5).over(m_w))
    .withColumn("rfm_total", F.col("r_score") + F.col("f_score") + F.col("m_score"))
    .withColumn("customer_segment",
        F.when(F.col("rfm_total") >= 13, "Champions")
         .when(F.col("rfm_total") >= 10, "Loyal Customers")
         .when((F.col("r_score") >= 4) & (F.col("f_score") <= 2), "Promising")
         .when((F.col("r_score") <= 2) & (F.col("f_score") >= 4), "At Risk")
         .when(F.col("rfm_total") <= 5, "Lost Customers")
         .otherwise("Needs Attention"))
    .withColumn("estimated_clv",
        F.round(F.col("avg_order_value") * F.col("frequency") * 12, 2))
    .withColumn("computed_at", F.current_timestamp())
)
(rfm_scored.write.format("delta").mode("overwrite")
    .option("overwriteSchema","true")
    .save(f"{DELTA_BASE}/gold/rfm_scores"))

seg_summary = (rfm_scored.groupBy("customer_segment")
    .agg(
        F.count("customer_id").alias("customer_count"),
        F.avg("monetary").alias("avg_monetary"),
        F.avg("frequency").alias("avg_frequency"),
        F.avg("recency_days").alias("avg_recency_days"),
        F.sum("estimated_clv").alias("total_clv"),
    )
    .withColumn("computed_at", F.current_timestamp()))
(seg_summary.write.format("delta").mode("overwrite")
    .option("overwriteSchema","true")
    .save(f"{DELTA_BASE}/gold/customer_segments"))

print(f"RFM scores: {rfm_scored.count():,} customers")
display(seg_summary.orderBy(F.desc("total_clv")))

# COMMAND ----------
# ── Gold 4: Fraud Detection ──────────────────────────────────────────────────
# Category statistics for Z-score anomaly detection
cat_stats = (txn.groupBy("product_category")
    .agg(
        F.mean("unit_price").alias("cat_mean_price"),
        F.stddev("unit_price").alias("cat_std_price"),
    ))

dup_w   = Window.partitionBy("customer_id","product_id","total_amount")
vel_w   = Window.partitionBy("customer_id","event_date","event_hour")

fraud_df = (txn
    .join(F.broadcast(cat_stats), "product_category", "left")
    .withColumn("txn_count_in_window",  F.count("transaction_id").over(dup_w))
    .withColumn("is_duplicate",         F.col("txn_count_in_window") > 1)
    .withColumn("price_z_score",
        F.abs((F.col("unit_price") - F.col("cat_mean_price")) /
              F.greatest(F.col("cat_std_price"), F.lit(0.01))))
    .withColumn("is_price_anomaly",     F.col("price_z_score") > 5.0)
    .withColumn("customer_hourly_txns", F.count("transaction_id").over(vel_w))
    .withColumn("is_velocity_spike",    F.col("customer_hourly_txns") > 20)
    .withColumn("is_qty_anomaly",       F.col("qty") > 50)
    .withColumn("fraud_score",
        F.col("is_duplicate").cast("int")       * 3 +
        F.col("is_price_anomaly").cast("int")   * 4 +
        F.col("is_velocity_spike").cast("int")  * 2 +
        F.col("is_qty_anomaly").cast("int")     * 2)
    .withColumn("fraud_risk",
        F.when(F.col("fraud_score") >= 6, "CRITICAL")
         .when(F.col("fraud_score") >= 4, "HIGH")
         .when(F.col("fraud_score") >= 2, "MEDIUM")
         .otherwise("LOW"))
    .filter(F.col("fraud_score") > 0)
    .withColumn("alert_generated_at", F.current_timestamp())
    .select("transaction_id","customer_id","store_id","store_city",
            "product_name","unit_price","qty","total_amount","event_ts",
            "fraud_score","fraud_risk","is_duplicate","is_price_anomaly",
            "is_velocity_spike","is_qty_anomaly","price_z_score","alert_generated_at")
)
(fraud_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema","true")
    .save(f"{DELTA_BASE}/gold/fraud_alerts"))

fraud_summary = fraud_df.groupBy("fraud_risk").count()
print(f"Fraud alerts: {fraud_df.count():,}")
display(fraud_summary)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Delta Table Statistics & Optimization

# COMMAND ----------
from delta.tables import DeltaTable

tables_to_check = [
    ("bronze/transactions",         ["store_id","event_date"]),
    ("silver/transactions",         ["store_id","customer_id"]),
    ("gold/daily_revenue",          ["event_date","store_id"]),
    ("gold/store_performance",      []),
    ("gold/rfm_scores",             ["customer_segment"]),
    ("gold/fraud_alerts",           ["fraud_risk"]),
]

for rel_path, zorder_cols in tables_to_check:
    full_path = f"{DELTA_BASE}/{rel_path}"
    try:
        dt = DeltaTable.forPath(spark, full_path)
        row_count = spark.read.format("delta").load(full_path).count()
        print(f"\n{'─'*50}")
        print(f"Table : {rel_path}")
        print(f"Rows  : {row_count:,}")
        # Run OPTIMIZE
        if zorder_cols:
            dt.optimize().executeZOrderBy(*zorder_cols)
            print(f"ZOrder: {zorder_cols} ✓")
        else:
            dt.optimize().executeCompaction()
            print(f"Compacted ✓")
    except Exception as e:
        print(f"Could not optimize {rel_path}: {e}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Data Quality Report

# COMMAND ----------
silver = spark.read.format("delta").load(f"{DELTA_BASE}/silver/transactions")

total = silver.count()
null_txn_id = silver.filter(F.col("transaction_id").isNull()).count()
null_store   = silver.filter(F.col("store_id").isNull()).count()
invalid_price = silver.filter((F.col("unit_price") <= 0) | (F.col("unit_price") > 100000)).count()
invalid_qty   = silver.filter((F.col("qty") <= 0) | (F.col("qty") >= 200)).count()

# Deduplication check
from pyspark.sql.window import Window
dup_check = (silver
    .withColumn("cnt", F.count("transaction_id").over(Window.partitionBy("transaction_id")))
    .filter(F.col("cnt") > 1)
    .count())

print(f"""
{'='*50}
DATA QUALITY REPORT — silver/transactions
{'='*50}
Total rows           : {total:,}
Null transaction_id  : {null_txn_id}
Null store_id        : {null_store}
Invalid price        : {invalid_price}
Invalid qty          : {invalid_qty}
Duplicate records    : {dup_check}
Pass rate            : {((total - null_txn_id - invalid_price - invalid_qty) / max(total,1)):.2%}
{'='*50}
""")

# Category distribution
display(silver.groupBy("product_category")
    .agg(F.count("*").alias("count"), F.sum("net_amount").alias("revenue"))
    .orderBy(F.desc("revenue")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Executive KPI Summary

# COMMAND ----------
rev    = spark.read.format("delta").load(f"{DELTA_BASE}/gold/daily_revenue")
fraud  = spark.read.format("delta").load(f"{DELTA_BASE}/gold/fraud_alerts")
rfm    = spark.read.format("delta").load(f"{DELTA_BASE}/gold/rfm_scores")
stores = spark.read.format("delta").load(f"{DELTA_BASE}/gold/store_performance")

total_revenue      = rev.agg(F.sum("daily_revenue")).collect()[0][0] or 0
total_transactions = rev.agg(F.sum("transaction_count")).collect()[0][0] or 0
fraud_critical     = fraud.filter(F.col("fraud_risk") == "CRITICAL").count()
champions          = rfm.filter(F.col("customer_segment") == "Champions").count()
top_store          = stores.orderBy("revenue_rank").first()

print(f"""
╔{'═'*50}╗
║  RETAILPULSE — EXECUTIVE KPI SUMMARY         ║
╠{'═'*50}╣
║  Total Revenue     : ₹{total_revenue:>15,.2f}           ║
║  Total Transactions: {int(total_transactions):>15,}           ║
║  Critical Fraud    : {fraud_critical:>15,}           ║
║  Champions         : {champions:>15,}           ║
║  Top Store         : {top_store['store_city'] if top_store else 'N/A':>15}           ║
╚{'═'*50}╝
""")

display(stores.orderBy("revenue_rank").select(
    "revenue_rank","store_city","store_region",
    "total_revenue","total_transactions","total_customers","avg_transaction_value"
))
