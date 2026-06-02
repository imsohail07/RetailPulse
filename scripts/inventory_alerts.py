"""
RetailPulse DE Platform
Fraud Notifier + Inventory Alerts — Utility scripts called by Airflow DAGs
"""

import json
import logging
import os
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("RetailPulseAlerts")

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "/tmp/retailpulse/delta")


def send_fraud_alerts() -> None:
    """Read Gold fraud_alerts table and log critical alerts (extend to email/Slack in prod)."""
    logger.info("Fraud Notifier running...")
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(f"{DELTA_BASE}/gold/fraud_alerts")
        df = dt.to_pandas()
        critical = df[df["fraud_risk"] == "CRITICAL"]
        high     = df[df["fraud_risk"] == "HIGH"]

        logger.warning(f"FRAUD SUMMARY: {len(critical)} CRITICAL | {len(high)} HIGH | {len(df)} total")
        for _, row in critical.head(5).iterrows():
            logger.critical(
                f"CRITICAL FRAUD: txn={row['transaction_id']} | "
                f"customer={row['customer_id']} | "
                f"store={row.get('store_city','?')} | "
                f"amount=₹{row['total_amount']} | "
                f"flags={row.get('fraud_flags','?')}"
            )
        # In production: send to Slack webhook, PagerDuty, or email
        # slack_notify(f"🚨 {len(critical)} critical fraud alerts detected")
    except Exception as e:
        logger.error(f"Fraud notifier failed: {e}")


def send_inventory_alerts() -> None:
    """Read Gold inventory_metrics and alert on critical/out-of-stock items."""
    logger.info("Inventory Alerts running...")
    try:
        from deltalake import DeltaTable
        dt = DeltaTable(f"{DELTA_BASE}/gold/inventory_metrics")
        df = dt.to_pandas()

        oos      = df[df["stock_status"] == "OUT_OF_STOCK"]
        critical = df[df["stock_status"] == "CRITICAL"]
        restock  = df[df["restock_needed"] == True]

        logger.warning(
            f"INVENTORY SUMMARY: {len(oos)} OUT_OF_STOCK | "
            f"{len(critical)} CRITICAL | {len(restock)} need restock"
        )
        for _, row in oos.head(10).iterrows():
            logger.warning(
                f"OUT OF STOCK: store={row['store_id']} | "
                f"product={row.get('product_name','?')} | "
                f"remaining={row['inventory_remaining']}"
            )
        # In production: trigger auto-restock purchase orders
    except Exception as e:
        logger.error(f"Inventory alerts failed: {e}")


if __name__ == "__main__":
    import sys
    mode = sys.argv[1] if len(sys.argv) > 1 else "fraud"
    if mode == "fraud":
        send_fraud_alerts()
    elif mode == "inventory":
        send_inventory_alerts()
    else:
        send_fraud_alerts()
        send_inventory_alerts()
