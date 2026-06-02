"""
RetailPulse DE Platform
Data Quality Layer — Schema enforcement, null checks, duplicate validation,
                     data drift indicators, validation reports, failed records handling
"""

import logging
import os
import json
from datetime import datetime
from typing import Optional
from dataclasses import dataclass, field, asdict

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DataQuality")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")
QUALITY_REPORTS_PATH = os.getenv("QUALITY_REPORTS_PATH", "/tmp/retailpulse/quality_reports")


# ── Data classes for quality results ─────────────────────────────────────────
@dataclass
class ColumnQuality:
    column_name: str
    null_count: int
    null_pct: float
    distinct_count: int
    min_val: Optional[str] = None
    max_val: Optional[str] = None
    mean_val: Optional[float] = None
    passed: bool = True
    failures: list[str] = field(default_factory=list)


@dataclass
class QualityReport:
    table_name: str
    run_timestamp: str
    total_rows: int
    passed_rows: int
    failed_rows: int
    pass_rate: float
    schema_valid: bool
    duplicate_count: int
    column_reports: list[ColumnQuality]
    drift_alerts: list[str] = field(default_factory=list)
    overall_status: str = "PASSED"


# ── Quality rules definition ──────────────────────────────────────────────────
TRANSACTION_RULES = {
    "mandatory_columns": [
        "transaction_id", "store_id", "product_id",
        "customer_id", "timestamp", "qty", "unit_price", "total_amount"
    ],
    "not_null_columns": [
        "transaction_id", "store_id", "product_id", "customer_id"
    ],
    "numeric_ranges": {
        "qty":          (1, 200),
        "unit_price":   (0.01, 99999),
        "total_amount": (0.01, 999999),
    },
    "allowed_values": {
        "payment_mode":   ["UPI", "CREDIT CARD", "DEBIT CARD", "CASH", "NET BANKING", "WALLET"],
        "customer_tier":  ["BRONZE", "SILVER", "GOLD", "PLATINUM"],
    },
    "unique_columns": ["transaction_id"],
    "max_null_pct": {
        "transaction_id": 0.0,
        "store_id":       0.0,
        "product_id":     0.0,
        "customer_id":    0.0,
        "store_city":     0.02,
        "payment_mode":   0.01,
    }
}


# ── Core quality checker ──────────────────────────────────────────────────────
class DataQualityChecker:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def check_schema(self, df: DataFrame, expected_schema: StructType | None) -> tuple[bool, list[str]]:
        if expected_schema is None:
            return True, []
        actual_cols = set(df.columns)
        expected_cols = set([f.name for f in expected_schema.fields])
        missing = expected_cols - actual_cols
        extra   = actual_cols - expected_cols
        issues = []
        if missing:
            issues.append(f"Missing columns: {missing}")
        if extra:
            issues.append(f"Extra columns: {extra}")
        return len(issues) == 0, issues

    def check_nulls(self, df: DataFrame, rules: dict) -> tuple[DataFrame, list[str]]:
        """Returns failed records (nulls in mandatory cols) and list of issues."""
        not_null_cols = rules.get("not_null_columns", [])
        if not not_null_cols:
            return self.spark.createDataFrame([], df.schema), []

        null_filter = F.lit(False)
        for col in not_null_cols:
            if col in df.columns:
                null_filter = null_filter | F.col(col).isNull()

        failed = df.filter(null_filter).withColumn("failure_reason", F.lit("NULL_IN_MANDATORY_FIELD"))
        issues = []
        for col in not_null_cols:
            if col in df.columns:
                cnt = df.filter(F.col(col).isNull()).count()
                if cnt > 0:
                    issues.append(f"NULL in {col}: {cnt} rows")
        return failed, issues

    def check_duplicates(self, df: DataFrame, unique_cols: list[str]) -> tuple[int, DataFrame]:
        if not unique_cols:
            return 0, self.spark.createDataFrame([], df.schema)
        dupes = df.groupBy(unique_cols).count().filter(F.col("count") > 1)
        dup_count = dupes.agg(F.sum("count")).collect()[0][0] or 0
        dup_records = df.join(dupes.select(*unique_cols), on=unique_cols, how="inner") \
                        .withColumn("failure_reason", F.lit("DUPLICATE_KEY"))
        return int(dup_count), dup_records

    def check_numeric_ranges(self, df: DataFrame, ranges: dict) -> tuple[DataFrame, list[str]]:
        failed_filter = F.lit(False)
        issues = []
        for col, (lo, hi) in ranges.items():
            if col in df.columns:
                out_of_range = df.filter(
                    F.col(col).isNotNull() & ((F.col(col) < lo) | (F.col(col) > hi))
                ).count()
                if out_of_range > 0:
                    issues.append(f"{col} out of range [{lo},{hi}]: {out_of_range} rows")
                    failed_filter = failed_filter | ((F.col(col) < lo) | (F.col(col) > hi))

        failed = df.filter(failed_filter).withColumn("failure_reason", F.lit("OUT_OF_RANGE"))
        return failed, issues

    def check_allowed_values(self, df: DataFrame, allowed: dict) -> tuple[DataFrame, list[str]]:
        issues = []
        failed_filter = F.lit(False)
        for col, values in allowed.items():
            if col in df.columns:
                invalid_count = df.filter(
                    F.col(col).isNotNull() & ~F.upper(F.col(col)).isin(values)
                ).count()
                if invalid_count > 0:
                    issues.append(f"{col} has {invalid_count} rows with invalid values")
                    failed_filter = failed_filter | (~F.upper(F.col(col)).isin(values))

        failed = df.filter(failed_filter).withColumn("failure_reason", F.lit("INVALID_VALUE"))
        return failed, issues

    def compute_column_profiles(self, df: DataFrame) -> list[ColumnQuality]:
        profiles = []
        total = df.count()
        for col_name in df.columns:
            col_type = dict(df.dtypes)[col_name]
            null_count = df.filter(F.col(col_name).isNull()).count()
            null_pct = null_count / max(total, 1)
            distinct_count = df.select(col_name).distinct().count()

            cq = ColumnQuality(
                column_name=col_name,
                null_count=null_count,
                null_pct=round(null_pct, 4),
                distinct_count=distinct_count,
            )

            if col_type in ("double", "float", "int", "long", "bigint"):
                stats = df.select(
                    F.min(col_name).alias("min"),
                    F.max(col_name).alias("max"),
                    F.mean(col_name).alias("mean"),
                ).collect()[0]
                cq.min_val = str(stats["min"])
                cq.max_val = str(stats["max"])
                cq.mean_val = round(stats["mean"] or 0, 4)

            profiles.append(cq)
        return profiles

    def detect_drift(self, current_df: DataFrame, baseline_path: Optional[str]) -> list[str]:
        """Compare current statistics vs baseline (stored as JSON)."""
        alerts = []
        if baseline_path is None or not os.path.exists(baseline_path):
            return ["No baseline available — drift detection skipped"]

        try:
            with open(baseline_path) as f:
                baseline = json.load(f)

            current_count = current_df.count()
            baseline_count = baseline.get("total_rows", current_count)

            row_change_pct = abs(current_count - baseline_count) / max(baseline_count, 1)
            if row_change_pct > 0.3:
                alerts.append(f"Row count drift: {baseline_count} → {current_count} ({row_change_pct:.1%})")

            for col_profile in baseline.get("column_reports", []):
                col = col_profile["column_name"]
                baseline_null_pct = col_profile.get("null_pct", 0)
                if col in current_df.columns:
                    current_nulls = current_df.filter(F.col(col).isNull()).count() / max(current_count, 1)
                    if abs(current_nulls - baseline_null_pct) > 0.05:
                        alerts.append(
                            f"Null rate drift in {col}: {baseline_null_pct:.2%} → {current_nulls:.2%}"
                        )
        except Exception as e:
            alerts.append(f"Drift detection error: {e}")

        return alerts

    def run_quality_checks(
        self,
        df: DataFrame,
        table_name: str,
        rules: dict,
        failed_records_path: Optional[str] = None,
        baseline_path: Optional[str] = None,
    ) -> QualityReport:
        logger.info(f"Running quality checks on: {table_name}")
        total_rows = df.count()
        all_failed = []

        # Schema check
        schema_valid, schema_issues = self.check_schema(df, None)

        # Null checks
        null_failed, null_issues = self.check_nulls(df, rules)
        all_failed.append(null_failed)

        # Duplicate checks
        dup_count, dup_failed = self.check_duplicates(df, rules.get("unique_columns", []))
        all_failed.append(dup_failed)

        # Range checks
        range_failed, range_issues = self.check_numeric_ranges(df, rules.get("numeric_ranges", {}))
        all_failed.append(range_failed)

        # Allowed value checks
        value_failed, value_issues = self.check_allowed_values(df, rules.get("allowed_values", {}))
        all_failed.append(value_failed)

        # Column profiles
        profiles = self.compute_column_profiles(df)

        # Drift detection
        drift_alerts = self.detect_drift(df, baseline_path)

        # Aggregate failed records
        failed_union = all_failed[0]
        for fd in all_failed[1:]:
            try:
                failed_union = failed_union.union(fd.select(*failed_union.columns))
            except Exception:
                pass

        failed_rows = failed_union.distinct().count()
        passed_rows = total_rows - failed_rows
        pass_rate = passed_rows / max(total_rows, 1)

        all_issues = schema_issues + null_issues + range_issues + value_issues
        overall_status = "PASSED" if pass_rate >= 0.95 and not drift_alerts else "WARNING"
        if pass_rate < 0.80:
            overall_status = "FAILED"

        report = QualityReport(
            table_name=table_name,
            run_timestamp=datetime.now().isoformat(),
            total_rows=total_rows,
            passed_rows=passed_rows,
            failed_rows=failed_rows,
            pass_rate=round(pass_rate, 4),
            schema_valid=schema_valid,
            duplicate_count=dup_count,
            column_reports=profiles,
            drift_alerts=drift_alerts,
            overall_status=overall_status,
        )

        # Save failed records
        if failed_records_path and failed_rows > 0:
            failed_union.distinct().write.mode("overwrite").parquet(
                f"{failed_records_path}/{table_name}/failed_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            )
            logger.warning(f"Saved {failed_rows} failed records to {failed_records_path}")

        # Save report as JSON (baseline for next run)
        os.makedirs(QUALITY_REPORTS_PATH, exist_ok=True)
        report_dict = asdict(report)
        report_path = f"{QUALITY_REPORTS_PATH}/{table_name}_quality_report.json"
        with open(report_path, "w") as f:
            json.dump(report_dict, f, indent=2, default=str)

        logger.info(
            f"Quality check complete: {table_name} | "
            f"status={overall_status} | "
            f"pass_rate={pass_rate:.2%} | "
            f"failed={failed_rows}"
        )
        return report


# ── Quality dashboard metrics ─────────────────────────────────────────────────
def build_quality_metrics_df(spark: SparkSession, reports: list[QualityReport]) -> DataFrame:
    """Convert quality reports into a metrics DataFrame for dashboard."""
    rows = []
    for r in reports:
        rows.append({
            "table_name":       r.table_name,
            "run_timestamp":    r.run_timestamp,
            "total_rows":       r.total_rows,
            "passed_rows":      r.passed_rows,
            "failed_rows":      r.failed_rows,
            "pass_rate":        r.pass_rate,
            "duplicate_count":  r.duplicate_count,
            "overall_status":   r.overall_status,
            "drift_alert_count": len(r.drift_alerts),
        })
    return spark.createDataFrame(rows)


# ── Main ──────────────────────────────────────────────────────────────────────
def run_quality_checks() -> None:
    spark = (
        SparkSession.builder
        .appName("RetailPulse-DataQuality")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    checker = DataQualityChecker(spark)
    reports = []

    try:
        txn_df = spark.read.format("delta").load(f"{DELTA_BASE}/silver/transactions")
        report = checker.run_quality_checks(
            df=txn_df,
            table_name="silver_transactions",
            rules=TRANSACTION_RULES,
            failed_records_path=f"{DELTA_BASE}/quality/failed_records",
        )
        reports.append(report)

        logger.info(f"\n{'='*60}")
        logger.info(f"QUALITY REPORT: {report.table_name}")
        logger.info(f"Status       : {report.overall_status}")
        logger.info(f"Total rows   : {report.total_rows:,}")
        logger.info(f"Passed rows  : {report.passed_rows:,}")
        logger.info(f"Failed rows  : {report.failed_rows:,}")
        logger.info(f"Pass rate    : {report.pass_rate:.2%}")
        logger.info(f"Duplicates   : {report.duplicate_count:,}")
        if report.drift_alerts:
            logger.warning(f"Drift alerts : {report.drift_alerts}")
        logger.info(f"{'='*60}\n")

    except Exception as e:
        logger.error(f"Quality check failed: {e}")

    spark.stop()


if __name__ == "__main__":
    run_quality_checks()
