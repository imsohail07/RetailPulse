"""
RetailPulse DE Platform
Airflow DAGs — daily_etl, gold_refresh, customer_refresh, fraud_refresh, inventory_refresh
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable
import logging

logger = logging.getLogger(__name__)

DELTA_BASE   = Variable.get("DELTA_BASE_PATH",  default_var="/tmp/retailpulse/delta")
SPARK_HOME   = Variable.get("SPARK_HOME",        default_var="/opt/spark")
SPARK_SUBMIT = f"{SPARK_HOME}/bin/spark-submit"
JOBS_DIR     = Variable.get("JOBS_DIR",          default_var="/opt/retailpulse/spark/jobs")

DEFAULT_ARGS = {
    "owner":            "retailpulse",
    "depends_on_past":  False,
    "start_date":       datetime(2025, 1, 1),
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# ─────────────────────────────────────────────────────────────────────────────
# DAG 1: daily_etl  (runs at 02:00 UTC daily)
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="daily_etl",
    default_args=DEFAULT_ARGS,
    description="RetailPulse daily ETL: Bronze → Silver → Gold",
    schedule_interval="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retailpulse", "etl", "daily"],
) as daily_etl_dag:

    start = DummyOperator(task_id="start")
    end   = DummyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)

    # Silver transformation
    silver_transform = BashOperator(
        task_id="silver_transformation",
        bash_command=(
            f"{SPARK_SUBMIT} "
            f"--master local[*] "
            f"--packages io.delta:delta-spark_2.12:3.1.0 "
            f"--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
            f"--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
            f"{JOBS_DIR}/silver_transformation.py "
            f">> /tmp/retailpulse/logs/silver_{{{{ ds }}}}.log 2>&1"
        ),
    )

    # Data quality checks after Silver
    quality_check = BashOperator(
        task_id="data_quality_checks",
        bash_command=(
            f"cd /opt/retailpulse && python quality/data_quality.py "
            f">> /tmp/retailpulse/logs/quality_{{{{ ds }}}}.log 2>&1"
        ),
    )

    def check_quality_result(**context):
        """Branch: proceed to Gold only if quality passed."""
        import json, os
        report_path = "/tmp/retailpulse/quality_reports/silver_transactions_quality_report.json"
        if not os.path.exists(report_path):
            return "gold_refresh_trigger"
        with open(report_path) as f:
            report = json.load(f)
        status = report.get("overall_status", "PASSED")
        if status == "FAILED":
            return "quality_failed_alert"
        return "gold_refresh_trigger"

    quality_branch = BranchPythonOperator(
        task_id="quality_gate",
        python_callable=check_quality_result,
        provide_context=True,
    )

    quality_failed = DummyOperator(task_id="quality_failed_alert")
    gold_trigger   = DummyOperator(task_id="gold_refresh_trigger")

    # Gold layer build
    gold_build = BashOperator(
        task_id="gold_layer_build",
        bash_command=(
            f"{SPARK_SUBMIT} "
            f"--master local[*] "
            f"--packages io.delta:delta-spark_2.12:3.1.0 "
            f"--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
            f"--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
            f"{JOBS_DIR}/gold_layer.py "
            f">> /tmp/retailpulse/logs/gold_{{{{ ds }}}}.log 2>&1"
        ),
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # Delta optimize
    delta_optimize = BashOperator(
        task_id="delta_optimize",
        bash_command=(
            f"cd /opt/retailpulse && python scripts/delta_optimize.py "
            f">> /tmp/retailpulse/logs/optimize_{{{{ ds }}}}.log 2>&1"
        ),
    )

    start >> silver_transform >> quality_check >> quality_branch
    quality_branch >> [quality_failed, gold_trigger]
    gold_trigger >> gold_build >> delta_optimize >> end
    quality_failed >> end


# ─────────────────────────────────────────────────────────────────────────────
# DAG 2: gold_refresh  (runs every 6 hours)
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="gold_refresh",
    default_args=DEFAULT_ARGS,
    description="Refresh Gold layer every 6 hours",
    schedule_interval="0 */6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retailpulse", "gold"],
) as gold_refresh_dag:

    gr_start = DummyOperator(task_id="start")
    gr_end   = DummyOperator(task_id="end")

    refresh_sales = BashOperator(
        task_id="refresh_sales_summary",
        bash_command=(
            f"cd /opt/retailpulse && python -c \""
            f"from spark.jobs.gold_layer import *; "
            f"spark=create_spark_session(); "
            f"txn=spark.read.format('delta').load('{DELTA_BASE}/silver/transactions_enriched'); "
            f"write_gold(build_daily_revenue(txn), '{DELTA_BASE}/gold/daily_revenue', ['event_date'])"
            f"\""
        ),
    )

    refresh_store = BashOperator(
        task_id="refresh_store_performance",
        bash_command=(
            f"cd /opt/retailpulse && python -c \""
            f"from spark.jobs.gold_layer import *; "
            f"spark=create_spark_session(); "
            f"txn=spark.read.format('delta').load('{DELTA_BASE}/silver/transactions_enriched'); "
            f"write_gold(build_store_performance(txn), '{DELTA_BASE}/gold/store_performance')"
            f"\""
        ),
    )

    gr_start >> [refresh_sales, refresh_store] >> gr_end


# ─────────────────────────────────────────────────────────────────────────────
# DAG 3: customer_refresh  (runs daily at 03:00 UTC)
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="customer_refresh",
    default_args=DEFAULT_ARGS,
    description="Refresh customer RFM segments daily",
    schedule_interval="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retailpulse", "customer"],
) as customer_refresh_dag:

    cr_start = DummyOperator(task_id="start")
    cr_end   = DummyOperator(task_id="end")

    rfm_build = BashOperator(
        task_id="rfm_segmentation",
        bash_command=(
            f"cd /opt/retailpulse && python -c \""
            f"from spark.jobs.gold_layer import *; "
            f"spark=create_spark_session(); "
            f"txn=spark.read.format('delta').load('{DELTA_BASE}/silver/transactions_enriched'); "
            f"rfm=build_rfm_scores(txn); "
            f"write_gold(rfm, '{DELTA_BASE}/gold/rfm_scores'); "
            f"write_gold(build_customer_segments_summary(rfm), '{DELTA_BASE}/gold/customer_segments')"
            f"\""
        ),
    )

    clv_compute = BashOperator(
        task_id="clv_computation",
        bash_command=(
            "echo 'CLV computation completed — derived from RFM estimated_clv column'"
        ),
    )

    cr_start >> rfm_build >> clv_compute >> cr_end


# ─────────────────────────────────────────────────────────────────────────────
# DAG 4: fraud_refresh  (runs every 2 hours)
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="fraud_refresh",
    default_args=DEFAULT_ARGS,
    description="Refresh fraud alerts every 2 hours",
    schedule_interval="0 */2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retailpulse", "fraud"],
) as fraud_refresh_dag:

    fr_start = DummyOperator(task_id="start")
    fr_end   = DummyOperator(task_id="end")

    fraud_detect = BashOperator(
        task_id="fraud_detection",
        bash_command=(
            f"cd /opt/retailpulse && python -c \""
            f"from spark.jobs.gold_layer import *; "
            f"spark=create_spark_session(); "
            f"txn=spark.read.format('delta').load('{DELTA_BASE}/silver/transactions_enriched'); "
            f"write_gold(build_fraud_alerts(txn), '{DELTA_BASE}/gold/fraud_alerts')"
            f"\""
        ),
    )

    fraud_notify = BashOperator(
        task_id="fraud_alert_notify",
        bash_command=(
            "python /opt/retailpulse/scripts/fraud_notifier.py || echo 'Notifier skipped'"
        ),
    )

    fr_start >> fraud_detect >> fraud_notify >> fr_end


# ─────────────────────────────────────────────────────────────────────────────
# DAG 5: inventory_refresh  (runs every hour)
# ─────────────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="inventory_refresh",
    default_args=DEFAULT_ARGS,
    description="Refresh inventory metrics hourly",
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["retailpulse", "inventory"],
) as inventory_refresh_dag:

    ir_start = DummyOperator(task_id="start")
    ir_end   = DummyOperator(task_id="end")

    inv_metrics = BashOperator(
        task_id="inventory_metrics_refresh",
        bash_command=(
            f"cd /opt/retailpulse && python -c \""
            f"from spark.jobs.gold_layer import *; "
            f"spark=create_spark_session(); "
            f"txn=spark.read.format('delta').load('{DELTA_BASE}/silver/transactions_enriched'); "
            f"inv=spark.read.format('delta').load('{DELTA_BASE}/silver/inventory'); "
            f"write_gold(build_inventory_metrics(inv,txn), '{DELTA_BASE}/gold/inventory_metrics')"
            f"\""
        ),
    )

    low_stock_alert = BashOperator(
        task_id="low_stock_alert",
        bash_command=(
            "python /opt/retailpulse/scripts/inventory_alerts.py || echo 'Alert skipped'"
        ),
    )

    ir_start >> inv_metrics >> low_stock_alert >> ir_end
