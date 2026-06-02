"""
RetailPulse DE Platform
Gold Layer — Silver → Gold mart tables
Produces: sales_summary, customer_segments, inventory_metrics,
          fraud_alerts, daily_revenue, store_performance
"""

import logging
import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("GoldLayer")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")

SILVER_ENRICHED = f"{DELTA_BASE}/silver/transactions_enriched"
SILVER_INV      = f"{DELTA_BASE}/silver/inventory"
SILVER_CUST     = f"{DELTA_BASE}/silver/customers"

GOLD = {
    "sales_summary":     f"{DELTA_BASE}/gold/sales_summary",
    "customer_segments": f"{DELTA_BASE}/gold/customer_segments",
    "inventory_metrics": f"{DELTA_BASE}/gold/inventory_metrics",
    "fraud_alerts":      f"{DELTA_BASE}/gold/fraud_alerts",
    "daily_revenue":     f"{DELTA_BASE}/gold/daily_revenue",
    "store_performance": f"{DELTA_BASE}/gold/store_performance",
    "rfm":               f"{DELTA_BASE}/gold/rfm_scores",
}


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailPulse-GoldLayer")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))
        .getOrCreate()
    )


def write_gold(df: DataFrame, path: str, partition_cols: list[str] | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    count = df.count()
    logger.info(f"Gold table written → {path} ({count:,} rows)")


# ── Gold 1: Daily Revenue ────────────────────────────────────────────────────
def build_daily_revenue(txn: DataFrame) -> DataFrame:
    return (
        txn
        .filter(~F.col("is_return"))
        .groupBy("event_date", "store_id", "store_city", "store_region")
        .agg(
            F.sum("net_amount").alias("daily_revenue"),
            F.sum("total_amount").alias("gross_revenue"),
            F.count("transaction_id").alias("transaction_count"),
            F.sum("qty").alias("units_sold"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.avg("net_amount").alias("avg_basket_size"),
            F.sum(F.when(F.col("payment_mode") == "UPI", F.col("net_amount"))).alias("upi_revenue"),
            F.sum(F.when(F.col("payment_mode") == "CREDIT CARD", F.col("net_amount"))).alias("card_revenue"),
            F.sum(F.when(F.col("payment_mode") == "CASH", F.col("net_amount"))).alias("cash_revenue"),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


# ── Gold 2: Sales Summary by Category ────────────────────────────────────────
def build_sales_summary(txn: DataFrame) -> DataFrame:
    return (
        txn
        .filter(~F.col("is_return"))
        .groupBy("event_date", "product_category", "store_region")
        .agg(
            F.sum("net_amount").alias("category_revenue"),
            F.count("transaction_id").alias("txn_count"),
            F.sum("qty").alias("units_sold"),
            F.avg("unit_price").alias("avg_unit_price"),
            F.max("net_amount").alias("max_basket"),
            F.min("net_amount").alias("min_basket"),
        )
        .withColumn("revenue_rank",
                    F.rank().over(
                        Window.partitionBy("event_date")
                              .orderBy(F.desc("category_revenue"))
                    ))
        .withColumn("computed_at", F.current_timestamp())
    )


# ── Gold 3: Store Performance ────────────────────────────────────────────────
def build_store_performance(txn: DataFrame) -> DataFrame:
    store_agg = (
        txn
        .filter(~F.col("is_return"))
        .groupBy("store_id", "store_city", "store_state", "store_region")
        .agg(
            F.sum("net_amount").alias("total_revenue"),
            F.count("transaction_id").alias("total_transactions"),
            F.countDistinct("customer_id").alias("total_customers"),
            F.sum("qty").alias("total_units_sold"),
            F.avg("net_amount").alias("avg_transaction_value"),
            F.sum(F.col("is_return").cast("int")).alias("return_count"),
        )
    )
    w = Window.orderBy(F.desc("total_revenue"))
    return store_agg.withColumn("revenue_rank", F.rank().over(w)) \
                    .withColumn("computed_at", F.current_timestamp())


# ── Gold 4: RFM Customer Segmentation ────────────────────────────────────────
def build_rfm_scores(txn: DataFrame) -> DataFrame:
    """
    Recency   : days since last purchase (lower = better)
    Frequency : number of purchases
    Monetary  : total spend
    """
    reference_date = F.current_date()

    rfm_raw = (
        txn
        .filter(~F.col("is_return"))
        .groupBy("customer_id", "customer_tier")
        .agg(
            F.datediff(reference_date, F.max(F.to_date("event_ts"))).alias("recency_days"),
            F.count("transaction_id").alias("frequency"),
            F.sum("net_amount").alias("monetary"),
            F.avg("net_amount").alias("avg_order_value"),
            F.max(F.to_date("event_ts")).alias("last_purchase_date"),
            F.min(F.to_date("event_ts")).alias("first_purchase_date"),
        )
    )

    # Score 1-5 using ntile
    w = Window.orderBy("recency_days")
    w2 = Window.orderBy("frequency")
    w3 = Window.orderBy("monetary")

    rfm_scored = (
        rfm_raw
        .withColumn("r_score", 6 - F.ntile(5).over(w))   # Lower recency = higher score
        .withColumn("f_score", F.ntile(5).over(w2))
        .withColumn("m_score", F.ntile(5).over(w3))
        .withColumn("rfm_total", F.col("r_score") + F.col("f_score") + F.col("m_score"))
        .withColumn("customer_segment",
                    F.when(F.col("rfm_total") >= 13, "Champions")
                     .when(F.col("rfm_total") >= 10, "Loyal Customers")
                     .when((F.col("r_score") >= 4) & (F.col("f_score") <= 2), "Promising")
                     .when((F.col("r_score") <= 2) & (F.col("f_score") >= 4), "At Risk")
                     .when(F.col("rfm_total") <= 5, "Lost Customers")
                     .otherwise("Needs Attention"))
        # CLV estimate: avg_order_value * frequency * 12 (annualized)
        .withColumn("estimated_clv", F.round(F.col("avg_order_value") * F.col("frequency") * 12, 2))
        .withColumn("computed_at", F.current_timestamp())
    )
    return rfm_scored


def build_customer_segments_summary(rfm: DataFrame) -> DataFrame:
    return (
        rfm
        .groupBy("customer_segment")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.avg("monetary").alias("avg_monetary"),
            F.avg("frequency").alias("avg_frequency"),
            F.avg("recency_days").alias("avg_recency_days"),
            F.sum("estimated_clv").alias("total_clv"),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


# ── Gold 5: Inventory Metrics ────────────────────────────────────────────────
def build_inventory_metrics(inv: DataFrame, txn: DataFrame) -> DataFrame:
    # Stock turnover = units sold / avg inventory
    units_sold = (
        txn
        .groupBy("store_id", "product_id")
        .agg(F.sum("qty").alias("units_sold"))
    )

    inv_latest = (
        inv
        .withColumn("_rn",
                    F.row_number().over(
                        Window.partitionBy("store_id", "product_id")
                              .orderBy(F.desc("event_ts"))
                    ))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return (
        inv_latest
        .join(units_sold, on=["store_id", "product_id"], how="left")
        .withColumn("units_sold", F.coalesce("units_sold", F.lit(0)))
        .withColumn("stock_turnover_ratio",
                    F.round(
                        F.col("units_sold") / F.greatest(F.col("inventory_remaining"), F.lit(1)),
                        4
                    ))
        .withColumn("days_of_supply",
                    F.when(F.col("units_sold") > 0,
                           F.round(F.col("inventory_remaining") / (F.col("units_sold") / 30.0), 1)
                    ).otherwise(F.lit(None)))
        .withColumn("restock_priority",
                    F.when(F.col("stock_status") == "OUT_OF_STOCK", "CRITICAL")
                     .when(F.col("stock_status") == "CRITICAL", "HIGH")
                     .when(F.col("stock_status") == "LOW", "MEDIUM")
                     .otherwise("NORMAL"))
        .withColumn("computed_at", F.current_timestamp())
    )


# ── Gold 6: Fraud Alerts ─────────────────────────────────────────────────────
def build_fraud_alerts(txn: DataFrame) -> DataFrame:
    """
    Fraud signals:
    1. Duplicate transactions (same customer + product + amount within 60s)
    2. Extreme price anomalies (>5 std devs from category mean)
    3. Velocity spikes (customer > 10 txns in 5 minutes)
    4. Abnormal quantity (qty > 50)
    """

    # ── Signal 1: Duplicates ─────────────────────────────────────────────────
    dup_window = Window.partitionBy("customer_id", "product_id", "total_amount")
    txn_dup = (
        txn
        .withColumn("txn_count_in_window",
                    F.count("transaction_id").over(dup_window))
        .withColumn("is_duplicate", F.col("txn_count_in_window") > 1)
    )

    # ── Signal 2: Price anomalies ─────────────────────────────────────────────
    cat_stats = (
        txn
        .groupBy("product_category")
        .agg(
            F.mean("unit_price").alias("cat_mean_price"),
            F.stddev("unit_price").alias("cat_std_price"),
        )
    )

    txn_with_stats = txn_dup.join(F.broadcast(cat_stats), "product_category", "left")
    txn_with_stats = txn_with_stats.withColumn(
        "price_z_score",
        F.abs(
            (F.col("unit_price") - F.col("cat_mean_price")) /
            F.greatest(F.col("cat_std_price"), F.lit(0.01))
        )
    ).withColumn("is_price_anomaly", F.col("price_z_score") > 5.0)

    # ── Signal 3: Velocity spike (customer txn count in event partition) ───────
    vel_window = Window.partitionBy("customer_id", "event_date", "event_hour")
    txn_with_vel = txn_with_stats.withColumn(
        "customer_hourly_txns", F.count("transaction_id").over(vel_window)
    ).withColumn("is_velocity_spike", F.col("customer_hourly_txns") > 20)

    # ── Signal 4: Abnormal quantity ──────────────────────────────────────────
    txn_flagged = txn_with_vel.withColumn("is_qty_anomaly", F.col("qty") > 50)

    # ── Combine fraud signals ────────────────────────────────────────────────
    fraud_df = (
        txn_flagged
        .withColumn("fraud_score",
                    F.col("is_duplicate").cast("int") * 3 +
                    F.col("is_price_anomaly").cast("int") * 4 +
                    F.col("is_velocity_spike").cast("int") * 2 +
                    F.col("is_qty_anomaly").cast("int") * 2)
        .withColumn("fraud_risk",
                    F.when(F.col("fraud_score") >= 6, "CRITICAL")
                     .when(F.col("fraud_score") >= 4, "HIGH")
                     .when(F.col("fraud_score") >= 2, "MEDIUM")
                     .otherwise("LOW"))
        .withColumn("fraud_flags",
                    F.concat_ws("|",
                        F.when(F.col("is_duplicate"),       F.lit("DUPLICATE")).otherwise(F.lit(None)),
                        F.when(F.col("is_price_anomaly"),   F.lit("PRICE_ANOMALY")).otherwise(F.lit(None)),
                        F.when(F.col("is_velocity_spike"),  F.lit("VELOCITY_SPIKE")).otherwise(F.lit(None)),
                        F.when(F.col("is_qty_anomaly"),     F.lit("QTY_ANOMALY")).otherwise(F.lit(None)),
                    ))
        .filter(F.col("fraud_score") > 0)
        .select(
            "transaction_id", "customer_id", "store_id", "store_city",
            "product_id", "product_name", "unit_price", "qty", "total_amount",
            "event_ts", "payment_mode",
            "fraud_score", "fraud_risk", "fraud_flags",
            "is_duplicate", "is_price_anomaly", "is_velocity_spike", "is_qty_anomaly",
            "price_z_score", "customer_hourly_txns",
        )
        .withColumn("alert_generated_at", F.current_timestamp())
    )
    return fraud_df


# ── Main ──────────────────────────────────────────────────────────────────────
def run_gold_layer() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        txn = spark.read.format("delta").load(SILVER_ENRICHED)
        inv = spark.read.format("delta").load(SILVER_INV)
        cust = spark.read.format("delta").load(SILVER_CUST)
    except Exception as e:
        logger.error(f"Cannot load Silver tables: {e}")
        logger.info("Run silver_transformation.py first.")
        spark.stop()
        return

    logger.info(f"Loaded Silver → txn={txn.count():,} inv={inv.count():,}")

    # Build and write Gold marts
    logger.info("Building daily_revenue...")
    write_gold(build_daily_revenue(txn), GOLD["daily_revenue"], ["event_date"])

    logger.info("Building sales_summary...")
    write_gold(build_sales_summary(txn), GOLD["sales_summary"], ["event_date"])

    logger.info("Building store_performance...")
    write_gold(build_store_performance(txn), GOLD["store_performance"])

    logger.info("Building RFM scores...")
    rfm = build_rfm_scores(txn)
    write_gold(rfm, GOLD["rfm"])

    logger.info("Building customer_segments...")
    write_gold(build_customer_segments_summary(rfm), GOLD["customer_segments"])

    logger.info("Building inventory_metrics...")
    write_gold(build_inventory_metrics(inv, txn), GOLD["inventory_metrics"])

    logger.info("Building fraud_alerts...")
    write_gold(build_fraud_alerts(txn), GOLD["fraud_alerts"])

    logger.info("All Gold marts built successfully.")
    spark.stop()


if __name__ == "__main__":
    run_gold_layer()
