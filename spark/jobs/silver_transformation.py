"""
RetailPulse DE Platform
Silver Layer — Bronze → Silver transformation
Cleaning, schema validation, deduplication, enrichment, inventory joins
"""

import logging
import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverTransformation")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")

BRONZE_TXN  = f"{DELTA_BASE}/bronze/transactions"
BRONZE_INV  = f"{DELTA_BASE}/bronze/inventory"
BRONZE_CUST = f"{DELTA_BASE}/bronze/customers"

SILVER_TXN  = f"{DELTA_BASE}/silver/transactions"
SILVER_INV  = f"{DELTA_BASE}/silver/inventory"
SILVER_CUST = f"{DELTA_BASE}/silver/customers"
SILVER_ENRICHED = f"{DELTA_BASE}/silver/transactions_enriched"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailPulse-SilverTransformation")
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        # Broadcast join threshold (for small dimension tables)
        .config("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))
        .getOrCreate()
    )


# ── Cleaning functions ────────────────────────────────────────────────────────
def clean_transactions(df: DataFrame) -> DataFrame:
    """
    Silver cleaning rules for transactions:
    1. Drop records with null primary keys
    2. Filter out clearly invalid prices/quantities
    3. Normalize string fields
    4. Cast timestamps correctly
    5. Deduplicate by transaction_id (keep latest by ingested_at)
    """
    logger.info("Cleaning transactions...")

    # Step 1: Drop nulls on mandatory fields
    df = df.dropna(subset=["transaction_id", "store_id", "product_id", "customer_id"])

    # Step 2: Business rule filters
    df = df.filter(
        (F.col("unit_price") > 0) &
        (F.col("unit_price") < 100000) &
        (F.col("qty") > 0) &
        (F.col("qty") < 200) &
        (F.col("total_amount") > 0)
    )

    # Step 3: Normalize strings
    df = df.withColumn("payment_mode",     F.trim(F.upper("payment_mode"))) \
           .withColumn("product_category", F.trim("product_category")) \
           .withColumn("store_city",       F.trim("store_city")) \
           .withColumn("customer_tier",    F.trim(F.upper("customer_tier")))

    # Step 4: Add derived columns
    df = df.withColumn("net_amount",
                       F.round(F.col("total_amount") * (1 - F.col("discount_applied")), 2)) \
           .withColumn("processing_date", F.to_date("ingested_at")) \
           .withColumn("day_of_week",     F.dayofweek("event_ts")) \
           .withColumn("is_weekend",
                       F.when(F.col("day_of_week").isin(1, 7), True).otherwise(False))

    # Step 5: Deduplication — keep latest ingested record per transaction_id
    w = Window.partitionBy("transaction_id").orderBy(F.desc("ingested_at"))
    df = df.withColumn("_row_num", F.row_number().over(w)) \
           .filter(F.col("_row_num") == 1) \
           .drop("_row_num")

    # Step 6: Add silver metadata
    df = df.withColumn("silver_processed_at", F.current_timestamp()) \
           .withColumn("data_quality_flag", F.lit("PASSED"))

    return df


def clean_inventory(df: DataFrame) -> DataFrame:
    logger.info("Cleaning inventory events...")
    df = df.dropna(subset=["event_id", "store_id", "product_id"])
    df = df.filter(F.col("inventory_remaining") >= 0)

    # Dedup
    w = Window.partitionBy("event_id").orderBy(F.desc("ingested_at"))
    df = df.withColumn("_row_num", F.row_number().over(w)) \
           .filter(F.col("_row_num") == 1) \
           .drop("_row_num")

    df = df.withColumn("stock_status",
                       F.when(F.col("inventory_remaining") == 0, "OUT_OF_STOCK")
                        .when(F.col("inventory_remaining") < 20, "CRITICAL")
                        .when(F.col("inventory_remaining") < 50, "LOW")
                        .otherwise("HEALTHY"))

    df = df.withColumn("silver_processed_at", F.current_timestamp())
    return df


def clean_customers(df: DataFrame) -> DataFrame:
    logger.info("Cleaning customer events...")
    df = df.dropna(subset=["event_id", "customer_id"])
    df = df.filter(F.col("amount_spent") >= 0)

    w = Window.partitionBy("event_id").orderBy(F.desc("ingested_at"))
    df = df.withColumn("_row_num", F.row_number().over(w)) \
           .filter(F.col("_row_num") == 1) \
           .drop("_row_num")

    df = df.withColumn("silver_processed_at", F.current_timestamp())
    return df


# ── Enrichment ────────────────────────────────────────────────────────────────
def enrich_transactions_with_inventory(txn_df: DataFrame, inv_df: DataFrame) -> DataFrame:
    """Join cleaned transactions with latest inventory snapshot."""
    logger.info("Enriching transactions with inventory data...")

    # Latest inventory per store+product
    w = Window.partitionBy("store_id", "product_id").orderBy(F.desc("event_ts"))
    latest_inv = inv_df.withColumn("_rn", F.row_number().over(w)) \
                       .filter(F.col("_rn") == 1) \
                       .select("store_id", "product_id", "inventory_remaining",
                               "stock_status", "restock_needed", "low_stock_alert") \
                       .drop("_rn")

    enriched = txn_df.join(
        latest_inv,
        on=["store_id", "product_id"],
        how="left"
    ).withColumnRenamed("inventory_remaining", "current_stock_level") \
     .withColumnRenamed("stock_status", "current_stock_status")

    return enriched


# ── Delta upsert (merge into Silver) ─────────────────────────────────────────
def upsert_to_silver(spark: SparkSession, source_df: DataFrame, target_path: str, merge_key: str) -> None:
    """Merge-on-key upsert to Delta Silver table."""
    if not DeltaTable.isDeltaTable(spark, target_path):
        logger.info(f"Creating new Silver Delta table at {target_path}")
        source_df.write.format("delta").mode("overwrite").save(target_path)
        return

    delta_table = DeltaTable.forPath(spark, target_path)
    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            f"target.{merge_key} = source.{merge_key}"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    logger.info(f"Upserted {source_df.count()} rows into {target_path}")


# ── Main ──────────────────────────────────────────────────────────────────────
def run_silver_transformation() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Read Bronze (batch)
    try:
        bronze_txn  = spark.read.format("delta").load(BRONZE_TXN)
        bronze_inv  = spark.read.format("delta").load(BRONZE_INV)
        bronze_cust = spark.read.format("delta").load(BRONZE_CUST)
    except Exception as e:
        logger.error(f"Could not read Bronze tables: {e}")
        logger.info("Tip: Run bronze_streaming.py first to populate Bronze layer.")
        spark.stop()
        return

    logger.info(f"Bronze counts → txn={bronze_txn.count()} inv={bronze_inv.count()} cust={bronze_cust.count()}")

    # Clean
    silver_txn  = clean_transactions(bronze_txn)
    silver_inv  = clean_inventory(bronze_inv)
    silver_cust = clean_customers(bronze_cust)

    # Enrich
    enriched_txn = enrich_transactions_with_inventory(silver_txn, silver_inv)

    # Write Silver
    upsert_to_silver(spark, silver_txn,  SILVER_TXN,      "transaction_id")
    upsert_to_silver(spark, silver_inv,  SILVER_INV,       "event_id")
    upsert_to_silver(spark, silver_cust, SILVER_CUST,      "event_id")
    upsert_to_silver(spark, enriched_txn, SILVER_ENRICHED, "transaction_id")

    # Optimize Silver tables
    for path in [SILVER_TXN, SILVER_INV, SILVER_CUST, SILVER_ENRICHED]:
        try:
            dt = DeltaTable.forPath(spark, path)
            dt.optimize().executeZOrderBy("store_id")
            logger.info(f"Optimized: {path}")
        except Exception as e:
            logger.warning(f"Could not optimize {path}: {e}")

    logger.info("Silver transformation complete.")
    spark.stop()


if __name__ == "__main__":
    run_silver_transformation()
