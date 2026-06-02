"""
RetailPulse DE Platform
Data Warehouse Layer — Star Schema dimensional model
Fact tables: fact_sales, fact_inventory, fact_transactions
Dimensions: dim_customer, dim_store, dim_product, dim_date
"""

import logging
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, BooleanType, DateType, LongType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Warehouse")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")
DW_BASE    = os.getenv("DW_BASE_PATH",    "/tmp/retailpulse/warehouse")


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailPulse-Warehouse")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def write_dw(df: DataFrame, table_name: str, partition_cols: list[str] | None = None) -> None:
    path = f"{DW_BASE}/{table_name}"
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    logger.info(f"DW table written: {table_name} ({df.count():,} rows) → {path}")


# ─────────────────────────────────────────────────────────────────────────────
# DIMENSION: dim_date
# ─────────────────────────────────────────────────────────────────────────────
def build_dim_date(spark: SparkSession, start: str = "2024-01-01", end: str = "2026-12-31") -> DataFrame:
    """Generate a complete date dimension spanning 3 years."""
    start_dt = date.fromisoformat(start)
    end_dt   = date.fromisoformat(end)
    num_days = (end_dt - start_dt).days + 1

    rows = []
    for i in range(num_days):
        d = start_dt + timedelta(days=i)
        rows.append({
            "date_key":        int(d.strftime("%Y%m%d")),   # Surrogate key
            "full_date":       d.isoformat(),
            "year":            d.year,
            "quarter":         (d.month - 1) // 3 + 1,
            "month":           d.month,
            "month_name":      d.strftime("%B"),
            "week":            d.isocalendar()[1],
            "day_of_month":    d.day,
            "day_of_week":     d.isoweekday(),              # 1=Mon, 7=Sun
            "day_name":        d.strftime("%A"),
            "is_weekend":      d.isoweekday() >= 6,
            "is_month_start":  d.day == 1,
            "is_month_end":    (d + timedelta(days=1)).day == 1,
            "is_quarter_start": d.day == 1 and d.month in (1, 4, 7, 10),
            "is_quarter_end":   (d + timedelta(days=1)).day == 1 and d.month in (3, 6, 9, 12),
            # Indian festivals (approximate)
            "is_festival_season": d.month in (10, 11),      # Diwali season
            "fiscal_year":     d.year if d.month >= 4 else d.year - 1,
            "fiscal_quarter":  ((d.month - 4) % 12) // 3 + 1,
        })

    return spark.createDataFrame(rows)


# ─────────────────────────────────────────────────────────────────────────────
# DIMENSION: dim_store
# ─────────────────────────────────────────────────────────────────────────────
def build_dim_store(spark: SparkSession) -> DataFrame:
    stores = [
        ("SK001", "S001", "Hyderabad Banjara Hills", "Hyderabad", "Telangana", "TG", "South", "Urban", 5000, "2020-01-15"),
        ("SK002", "S002", "Bangalore Koramangala",   "Bangalore",  "Karnataka",  "KA", "South", "Urban", 6200, "2019-06-01"),
        ("SK003", "S003", "Mumbai Andheri",           "Mumbai",    "Maharashtra","MH", "West",  "Urban", 7800, "2018-03-20"),
        ("SK004", "S004", "Delhi Connaught Place",    "Delhi",     "Delhi",      "DL", "North", "Urban", 8500, "2017-11-10"),
        ("SK005", "S005", "Chennai Anna Nagar",       "Chennai",   "Tamil Nadu", "TN", "South", "Urban", 4800, "2021-02-28"),
        ("SK006", "S006", "Pune Hinjewadi",           "Pune",      "Maharashtra","MH", "West",  "Suburban",3600,"2022-07-01"),
        ("SK007", "S007", "Kolkata Park Street",      "Kolkata",   "West Bengal","WB", "East",  "Urban", 4200, "2020-09-15"),
        ("SK008", "S008", "Ahmedabad CG Road",        "Ahmedabad", "Gujarat",    "GJ", "West",  "Urban", 3900, "2021-12-01"),
    ]
    schema = StructType([
        StructField("store_key",         StringType(),  False),
        StructField("store_id",          StringType(),  False),
        StructField("store_name",        StringType(),  True),
        StructField("city",              StringType(),  True),
        StructField("state",             StringType(),  True),
        StructField("state_code",        StringType(),  True),
        StructField("region",            StringType(),  True),
        StructField("store_type",        StringType(),  True),
        StructField("store_area_sqft",   IntegerType(), True),
        StructField("opening_date",      StringType(),  True),
    ])
    df = spark.createDataFrame(stores, schema)
    return df.withColumn("is_active", F.lit(True)) \
             .withColumn("dw_created_at", F.current_timestamp())


# ─────────────────────────────────────────────────────────────────────────────
# DIMENSION: dim_product
# ─────────────────────────────────────────────────────────────────────────────
def build_dim_product(spark: SparkSession) -> DataFrame:
    products = [
        ("PK1001","P1001","Basmati Rice 5kg","Grocery","Staples","India Gate","KG","Food & Grocery",True),
        ("PK1002","P1002","Sunflower Oil 1L","Grocery","Edible Oils","Fortune","Litre","Food & Grocery",True),
        ("PK1003","P1003","Toor Dal 1kg","Grocery","Pulses","Tata Sampann","KG","Food & Grocery",True),
        ("PK1004","P1004","Amul Butter 500g","Dairy","Butter","Amul","GM","Food & Grocery",True),
        ("PK1005","P1005","Full Cream Milk 1L","Dairy","Milk","Amul","Litre","Food & Grocery",True),
        ("PK1006","P1006","Lay's Chips Classic","Snacks","Chips","PepsiCo","Pack","Food & Grocery",True),
        ("PK1007","P1007","Maggi Noodles 12pk","Snacks","Noodles","Nestle","Pack","Food & Grocery",True),
        ("PK1008","P1008","Coca-Cola 2L","Beverages","Aerated","Coca-Cola","Litre","Food & Grocery",True),
        ("PK1009","P1009","Sprite 600ml","Beverages","Aerated","Coca-Cola","ML","Food & Grocery",True),
        ("PK1010","P1010","Dettol Soap 3pk","Personal Care","Soap","Reckitt","Pack","Health & Beauty",True),
        ("PK1011","P1011","Colgate Toothpaste 200g","Personal Care","Oral Care","Colgate","GM","Health & Beauty",True),
        ("PK1012","P1012","Ariel Detergent 2kg","Household","Detergent","P&G","KG","Home Care",True),
        ("PK1013","P1013","Vim Dishwash Bar 3pk","Household","Dishwash","HUL","Pack","Home Care",True),
        ("PK1014","P1014","Bourn Vita 500g","Health","Health Drink","Cadbury","GM","Health & Beauty",True),
        ("PK1015","P1015","Ensure Protein 400g","Health","Nutrition","Abbott","GM","Health & Beauty",True),
        ("PK1016","P1016","Head & Shoulders 400ml","Personal Care","Shampoo","P&G","ML","Health & Beauty",True),
        ("PK1017","P1017","Himalaya Face Wash","Personal Care","Skin Care","Himalaya","ML","Health & Beauty",True),
        ("PK1018","P1018","Good Day Biscuits 500g","Snacks","Biscuits","Britannia","GM","Food & Grocery",True),
        ("PK1019","P1019","Haldiram's Namkeen 400g","Snacks","Namkeen","Haldiram's","GM","Food & Grocery",True),
        ("PK1020","P1020","Tata Tea Premium 500g","Beverages","Tea","Tata Consumer","GM","Food & Grocery",True),
        ("PK1021","P1021","Nescafe Classic 200g","Beverages","Coffee","Nestle","GM","Food & Grocery",True),
        ("PK1022","P1022","Parle-G Biscuits 800g","Snacks","Biscuits","Parle","GM","Food & Grocery",True),
        ("PK1023","P1023","Fortune Soya Chunks 1kg","Grocery","Protein","Adani Wilmar","KG","Food & Grocery",True),
        ("PK1024","P1024","Aashirvaad Atta 10kg","Grocery","Flour","ITC","KG","Food & Grocery",True),
        ("PK1025","P1025","Kissan Mixed Jam 500g","Grocery","Spreads","HUL","GM","Food & Grocery",True),
    ]
    schema = StructType([
        StructField("product_key",      StringType(),  False),
        StructField("product_id",       StringType(),  False),
        StructField("product_name",     StringType(),  True),
        StructField("category",         StringType(),  True),
        StructField("sub_category",     StringType(),  True),
        StructField("brand",            StringType(),  True),
        StructField("unit_of_measure",  StringType(),  True),
        StructField("department",       StringType(),  True),
        StructField("is_active",        BooleanType(), True),
    ])
    df = spark.createDataFrame(products, schema)
    return df.withColumn("dw_created_at", F.current_timestamp())


# ─────────────────────────────────────────────────────────────────────────────
# DIMENSION: dim_customer
# ─────────────────────────────────────────────────────────────────────────────
def build_dim_customer(spark: SparkSession, txn_df: DataFrame) -> DataFrame:
    """Derive customer dimension from transaction history."""
    return (
        txn_df
        .groupBy("customer_id", "customer_tier")
        .agg(
            F.min(F.to_date("event_ts")).alias("first_purchase_date"),
            F.max(F.to_date("event_ts")).alias("last_purchase_date"),
            F.count("transaction_id").alias("total_transactions"),
            F.sum("net_amount").alias("lifetime_value"),
            F.countDistinct("store_id").alias("stores_visited"),
            F.first("payment_mode").alias("preferred_payment"),
        )
        .withColumn("customer_key", F.concat(F.lit("CK"), F.col("customer_id")))
        .withColumn("is_active", F.lit(True))
        .withColumn("dw_created_at", F.current_timestamp())
    )


# ─────────────────────────────────────────────────────────────────────────────
# FACT: fact_transactions (grain: one row per transaction line)
# ─────────────────────────────────────────────────────────────────────────────
def build_fact_transactions(spark: SparkSession, txn_df: DataFrame) -> DataFrame:
    return (
        txn_df
        .select(
            "transaction_id",
            F.concat(F.lit("CK"), F.col("customer_id")).alias("customer_key"),
            F.regexp_replace("store_id", "S", "SK").alias("store_key"),
            F.concat(F.lit("PK"), F.col("product_id")).alias("product_key"),
            F.date_format("event_ts", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
            "qty",
            "unit_price",
            "total_amount",
            "net_amount",
            "discount_applied",
            "payment_mode",
            "is_return",
            "cashier_id",
            "terminal_id",
            "event_ts",
            F.current_timestamp().alias("dw_loaded_at"),
        )
    )


# ─────────────────────────────────────────────────────────────────────────────
# FACT: fact_sales (grain: daily store-product aggregate)
# ─────────────────────────────────────────────────────────────────────────────
def build_fact_sales(spark: SparkSession, txn_df: DataFrame) -> DataFrame:
    return (
        txn_df
        .filter(~F.col("is_return"))
        .groupBy(
            F.date_format("event_ts", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
            F.regexp_replace("store_id", "S", "SK").alias("store_key"),
            F.concat(F.lit("PK"), F.col("product_id")).alias("product_key"),
            "product_category",
        )
        .agg(
            F.sum("qty").alias("units_sold"),
            F.sum("net_amount").alias("net_revenue"),
            F.sum("total_amount").alias("gross_revenue"),
            F.count("transaction_id").alias("transaction_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.avg("unit_price").alias("avg_selling_price"),
            F.sum("discount_applied").alias("total_discount_rate"),
        )
        .withColumn("dw_loaded_at", F.current_timestamp())
    )


# ─────────────────────────────────────────────────────────────────────────────
# FACT: fact_inventory (grain: daily store-product snapshot)
# ─────────────────────────────────────────────────────────────────────────────
def build_fact_inventory(spark: SparkSession, inv_df: DataFrame) -> DataFrame:
    from pyspark.sql.window import Window
    w = Window.partitionBy("store_id", "product_id", F.to_date("event_ts")).orderBy(F.desc("event_ts"))
    return (
        inv_df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            F.date_format("event_ts", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
            F.regexp_replace("store_id", "S", "SK").alias("store_key"),
            F.concat(F.lit("PK"), F.col("product_id")).alias("product_key"),
            "inventory_remaining",
            "qty_sold",
            "stock_status",
            "restock_needed",
            "low_stock_alert",
        )
        .withColumn("dw_loaded_at", F.current_timestamp())
    )


# ── Main ──────────────────────────────────────────────────────────────────────
def build_warehouse() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    # Load Silver enriched data
    try:
        txn_df = spark.read.format("delta").load(f"{DELTA_BASE}/silver/transactions_enriched")
        inv_df = spark.read.format("delta").load(f"{DELTA_BASE}/silver/inventory")
    except Exception as e:
        logger.error(f"Cannot load Silver tables: {e}")
        spark.stop()
        return

    # Build dimensions
    logger.info("Building dim_date...")
    write_dw(build_dim_date(spark), "dim_date")

    logger.info("Building dim_store...")
    write_dw(build_dim_store(spark), "dim_store")

    logger.info("Building dim_product...")
    write_dw(build_dim_product(spark), "dim_product")

    logger.info("Building dim_customer...")
    write_dw(build_dim_customer(spark, txn_df), "dim_customer")

    # Build facts
    logger.info("Building fact_transactions...")
    write_dw(build_fact_transactions(spark, txn_df), "fact_transactions", ["date_key"])

    logger.info("Building fact_sales...")
    write_dw(build_fact_sales(spark, txn_df), "fact_sales", ["date_key"])

    logger.info("Building fact_inventory...")
    write_dw(build_fact_inventory(spark, inv_df), "fact_inventory", ["date_key"])

    logger.info("Warehouse build complete.")
    spark.stop()


if __name__ == "__main__":
    build_warehouse()
