"""
RetailPulse DE Platform
Performance Optimization — Partitioning, caching, broadcast joins,
Delta OPTIMIZE + ZORDER, checkpoint optimization, Spark tuning
"""

import logging
import os
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DeltaOptimizer")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")

TABLES_TO_OPTIMIZE = {
    # (path, zorder_columns)
    "bronze/transactions":          ["store_id", "event_date"],
    "silver/transactions":          ["store_id", "customer_id"],
    "silver/transactions_enriched": ["store_id", "product_id"],
    "silver/inventory":             ["store_id", "product_id"],
    "gold/daily_revenue":           ["event_date", "store_id"],
    "gold/sales_summary":           ["event_date", "product_category"],
    "gold/fraud_alerts":            ["fraud_risk", "store_id"],
    "gold/inventory_metrics":       ["stock_status", "store_id"],
    "gold/rfm_scores":              ["customer_segment"],
}


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailPulse-Optimizer")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Shuffle tuning
        .config("spark.sql.shuffle.partitions",         "8")
        .config("spark.default.parallelism",            "8")
        # Broadcast join — 50MB threshold for small dim tables
        .config("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))
        # AQE — Adaptive Query Execution (Spark 3.x)
        .config("spark.sql.adaptive.enabled",                     "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled",  "true")
        .config("spark.sql.adaptive.skewJoin.enabled",            "true")
        # Delta writer optimizations
        .config("spark.databricks.delta.optimizeWrite.enabled",   "true")
        .config("spark.databricks.delta.autoCompact.enabled",     "true")
        # Memory
        .config("spark.executor.memory",     "2g")
        .config("spark.driver.memory",       "2g")
        .config("spark.memory.fraction",     "0.8")
        .config("spark.memory.storageFraction", "0.3")
        # Kryo serializer for performance
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def optimize_delta_table(spark: SparkSession, relative_path: str, zorder_cols: list[str]) -> dict:
    """Run OPTIMIZE + ZORDER on a Delta table and return stats."""
    full_path = f"{DELTA_BASE}/{relative_path}"
    result = {"path": full_path, "status": "skipped", "zorder_cols": zorder_cols}

    if not DeltaTable.isDeltaTable(spark, full_path):
        logger.warning(f"Not a Delta table (skipping): {full_path}")
        return result

    try:
        dt = DeltaTable.forPath(spark, full_path)

        # OPTIMIZE — compact small files into larger ones (target: 128MB)
        logger.info(f"Optimizing: {relative_path} | ZOrder: {zorder_cols}")
        if zorder_cols:
            opt_result = dt.optimize().executeZOrderBy(*zorder_cols)
        else:
            opt_result = dt.optimize().executeCompaction()

        result["status"] = "success"
        result["metrics"] = opt_result.select(
            "metrics.numFilesAdded",
            "metrics.numFilesRemoved",
            "metrics.filesAdded.totalSize",
        ).first().asDict() if opt_result.count() > 0 else {}

        # VACUUM — remove old files beyond retention period (168 hours = 7 days)
        logger.info(f"Vacuuming: {relative_path}")
        dt.vacuum(retentionHours=168)
        result["vacuumed"] = True

        logger.info(f"Optimized: {relative_path} ✓")

    except Exception as e:
        logger.error(f"Optimization failed for {relative_path}: {e}")
        result["status"] = "failed"
        result["error"]  = str(e)

    return result


def print_delta_history(spark: SparkSession, relative_path: str, limit: int = 5) -> None:
    full_path = f"{DELTA_BASE}/{relative_path}"
    if DeltaTable.isDeltaTable(spark, full_path):
        dt = DeltaTable.forPath(spark, full_path)
        dt.history(limit).select(
            "version","timestamp","operation","operationParameters","operationMetrics"
        ).show(truncate=False)


def run_partition_analysis(spark: SparkSession, relative_path: str) -> None:
    """Print partition statistics to guide tuning."""
    full_path = f"{DELTA_BASE}/{relative_path}"
    if not DeltaTable.isDeltaTable(spark, full_path):
        return
    df = spark.read.format("delta").load(full_path)
    n_partitions = df.rdd.getNumPartitions()
    total_rows   = df.count()
    logger.info(
        f"Partition analysis [{relative_path}]: "
        f"rows={total_rows:,} | spark_partitions={n_partitions} | "
        f"~{total_rows//max(n_partitions,1):,} rows/partition"
    )


def run_optimization() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("=" * 60)
    logger.info("RetailPulse Delta Optimization Run")
    logger.info("=" * 60)

    results = []
    for rel_path, zorder_cols in TABLES_TO_OPTIMIZE.items():
        res = optimize_delta_table(spark, rel_path, zorder_cols)
        results.append(res)

    success = sum(1 for r in results if r["status"] == "success")
    skipped = sum(1 for r in results if r["status"] == "skipped")
    failed  = sum(1 for r in results if r["status"] == "failed")

    logger.info(f"\nOptimization complete: {success} success | {skipped} skipped | {failed} failed")
    spark.stop()


# ── Spark tuning recommendations ──────────────────────────────────────────────
TUNING_GUIDE = """
RetailPulse Spark Performance Tuning Guide
==========================================

1. PARTITIONING
   ├── Bronze: partitioned by _year, _month, _day, store_id
   ├── Silver: partitioned by processing_date
   └── Gold:   partitioned by event_date (for time-range queries)

   Rule: target 128MB–512MB per partition file
   Check: df.rdd.getNumPartitions()

2. BROADCAST JOINS
   ├── dim_store  (8 rows)   → always broadcast
   ├── dim_product (25 rows) → always broadcast
   └── category stats        → broadcast in fraud detection
   
   Config: spark.sql.autoBroadcastJoinThreshold = 50MB
   Force:  F.broadcast(small_df)

3. CACHING
   ├── Cache Silver txn_df when building multiple Gold tables
   ├── txn_df.cache(); txn_df.count()  # force materialization
   └── Unpersist after use: txn_df.unpersist()

4. DELTA OPTIMIZE
   ├── Run daily after ETL
   ├── OPTIMIZE with ZORDER on filter/join columns
   ├── ZORDER(store_id) for store-filtered queries
   └── VACUUM with 7-day retention (retentionHours=168)

5. CHECKPOINT OPTIMIZATION
   ├── Set checkpointLocation on fast local SSD
   ├── Use async checkpointing where possible
   └── Clear old checkpoints weekly

6. ADAPTIVE QUERY EXECUTION (AQE)
   ├── spark.sql.adaptive.enabled = true
   ├── spark.sql.adaptive.coalescePartitions.enabled = true
   └── spark.sql.adaptive.skewJoin.enabled = true

7. STREAMING TUNING
   ├── maxOffsetsPerTrigger = 10000 (throttle Kafka read rate)
   ├── trigger(processingTime="30 seconds") for Bronze
   └── Watermark = 10 minutes for late data tolerance

8. MEMORY CONFIGURATION
   ├── executor.memory = 2g (4g in prod)
   ├── memory.fraction = 0.8
   └── memory.storageFraction = 0.3 (for caching)
"""


if __name__ == "__main__":
    print(TUNING_GUIDE)
    run_optimization()
