"""
RetailPulse DE Platform
Spark Structured Streaming — Kafka → Bronze Delta Lake
Implements: watermarking, window aggregations, checkpointing, late-arrival handling
"""

import logging
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, BooleanType, TimestampType, LongType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeStreaming")

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BROKERS         = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DELTA_BASE            = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")
CHECKPOINT_BASE       = os.getenv("CHECKPOINT_BASE", "/tmp/retailpulse/checkpoints")
TRANSACTIONS_TOPIC    = "transactions_topic"
INVENTORY_TOPIC       = "inventory_topic"
CUSTOMER_TOPIC        = "customer_events"

# ── Schemas ───────────────────────────────────────────────────────────────────
TRANSACTION_SCHEMA = StructType([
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

INVENTORY_SCHEMA = StructType([
    StructField("event_id",            StringType(),  False),
    StructField("store_id",            StringType(),  False),
    StructField("product_id",          StringType(),  False),
    StructField("product_name",        StringType(),  True),
    StructField("product_category",    StringType(),  True),
    StructField("qty_sold",            IntegerType(), True),
    StructField("inventory_remaining", IntegerType(), True),
    StructField("timestamp",           StringType(),  False),
    StructField("restock_needed",      BooleanType(), True),
    StructField("low_stock_alert",     BooleanType(), True),
    StructField("schema_version",      StringType(),  True),
])

CUSTOMER_SCHEMA = StructType([
    StructField("event_id",       StringType(), False),
    StructField("customer_id",    StringType(), False),
    StructField("customer_tier",  StringType(), True),
    StructField("store_id",       StringType(), True),
    StructField("product_id",     StringType(), True),
    StructField("category",       StringType(), True),
    StructField("amount_spent",   DoubleType(), True),
    StructField("payment_mode",   StringType(), True),
    StructField("timestamp",      StringType(), False),
    StructField("event_type",     StringType(), True),
    StructField("schema_version", StringType(), True),
])


# ── Spark Session ─────────────────────────────────────────────────────────────
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailPulse-BronzeStreaming")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_BASE)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        # Delta optimizations
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        # Kafka tuning
        .config("spark.kafka.consumer.cache.capacity", "64")
        .getOrCreate()
    )


# ── Kafka reader factory ──────────────────────────────────────────────────────
def kafka_stream(spark: SparkSession, topic: str):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 10000)
        .option("kafka.group.id", f"spark-{topic}")
        .option("failOnDataLoss", "false")
        .load()
    )


# ── Parse and type-cast ───────────────────────────────────────────────────────
def parse_transactions(spark: SparkSession):
    raw = kafka_stream(spark, TRANSACTIONS_TOPIC)
    parsed = (
        raw
        .select(F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("_kafka_offset", F.lit(None).cast(LongType()))
        # Bronze partition columns
        .withColumn("_year",  F.year("event_ts"))
        .withColumn("_month", F.month("event_ts"))
        .withColumn("_day",   F.dayofmonth("event_ts"))
    )
    return parsed


def parse_inventory(spark: SparkSession):
    raw = kafka_stream(spark, INVENTORY_TOPIC)
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), INVENTORY_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_ts",    F.to_timestamp("timestamp"))
        .withColumn("ingested_at", F.current_timestamp())
    )


def parse_customers(spark: SparkSession):
    raw = kafka_stream(spark, CUSTOMER_TOPIC)
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), CUSTOMER_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_ts",    F.to_timestamp("timestamp"))
        .withColumn("ingested_at", F.current_timestamp())
    )


# ── Real-time aggregations (Silver-lite for streaming dashboard) ──────────────
def build_windowed_sales(txn_df):
    """5-minute tumbling window sales aggregation with 10-min watermark."""
    return (
        txn_df
        .withWatermark("event_ts", "10 minutes")
        .groupBy(
            F.window("event_ts", "5 minutes"),
            "store_id", "store_city", "product_category"
        )
        .agg(
            F.sum("total_amount").alias("revenue"),
            F.count("transaction_id").alias("txn_count"),
            F.sum("qty").alias("units_sold"),
            F.avg("total_amount").alias("avg_basket"),
            F.countDistinct("customer_id").alias("unique_customers"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "store_id", "store_city", "product_category",
            "revenue", "txn_count", "units_sold", "avg_basket", "unique_customers",
            F.current_timestamp().alias("computed_at"),
        )
    )


# ── Write streams ─────────────────────────────────────────────────────────────
def write_bronze_transactions(txn_df):
    return (
        txn_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .partitionBy("_year", "_month", "_day", "store_id")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze_transactions")
        .option("path", f"{DELTA_BASE}/bronze/transactions")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_bronze_inventory(inv_df):
    return (
        inv_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze_inventory")
        .option("path", f"{DELTA_BASE}/bronze/inventory")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_bronze_customers(cust_df):
    return (
        cust_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze_customers")
        .option("path", f"{DELTA_BASE}/bronze/customers")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_streaming_aggregates(agg_df):
    return (
        agg_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/streaming_agg")
        .option("path", f"{DELTA_BASE}/streaming/sales_windows")
        .trigger(processingTime="60 seconds")
        .start()
    )


# ── Entry point ───────────────────────────────────────────────────────────────
def main():
    logger.info("Starting RetailPulse Bronze Streaming Job...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Parse streams
    txn_df  = parse_transactions(spark)
    inv_df  = parse_inventory(spark)
    cust_df = parse_customers(spark)
    agg_df  = build_windowed_sales(txn_df)

    # Start all streams
    q1 = write_bronze_transactions(txn_df)
    q2 = write_bronze_inventory(inv_df)
    q3 = write_bronze_customers(cust_df)
    q4 = write_streaming_aggregates(agg_df)

    logger.info("All streaming queries started:")
    logger.info(f"  [1] Bronze Transactions : {q1.id}")
    logger.info(f"  [2] Bronze Inventory    : {q2.id}")
    logger.info(f"  [3] Bronze Customers    : {q3.id}")
    logger.info(f"  [4] Streaming Aggregates: {q4.id}")

    # Await termination
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
