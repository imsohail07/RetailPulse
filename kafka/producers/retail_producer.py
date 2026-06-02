"""
RetailPulse DE Platform
Kafka Producer — Multi-topic retail event publisher with error handling and DLQ
"""

import json
import logging
import time
import sys
import os
from typing import Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "streaming"))
from pos_generator import (
    transaction_stream,
    generate_inventory_event,
    generate_customer_event,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("RetailPulseProducer")

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS = {
    "transactions": "transactions_topic",
    "inventory":    "inventory_topic",
    "customers":    "customer_events",
    "dlq":          "dlq_topic",
}

# ── Serializers ────────────────────────────────────────────────────────────────
def json_serializer(data: dict) -> bytes:
    return json.dumps(data, default=str).encode("utf-8")

def key_serializer(key: str) -> bytes:
    return key.encode("utf-8")


# ── Delivery callbacks ────────────────────────────────────────────────────────
def on_send_success(record_metadata):
    logger.debug(
        f"Delivered → topic={record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )

def on_send_error(exc, event: dict, producer: KafkaProducer):
    logger.error(f"Delivery failed: {exc} | event_id={event.get('transaction_id','?')}")
    try:
        producer.send(
            TOPICS["dlq"],
            key=event.get("transaction_id", "unknown"),
            value={**event, "error": str(exc), "dlq_timestamp": time.time()}
        ).add_errback(lambda e: logger.critical(f"DLQ write also failed: {e}"))
    except Exception as dlq_err:
        logger.critical(f"Cannot write to DLQ: {dlq_err}")


# ── Producer factory ──────────────────────────────────────────────────────────
def create_producer(
    retries: int = 3,
    retry_delay: float = 5.0,
) -> Optional[KafkaProducer]:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                key_serializer=key_serializer,
                value_serializer=json_serializer,
                acks="all",                    # Strongest durability guarantee
                retries=5,
                retry_backoff_ms=300,
                linger_ms=10,                  # Micro-batching
                batch_size=32768,              # 32 KB batch
                compression_type="gzip",
                max_in_flight_requests_per_connection=5,
                enable_idempotence=True,       # Exactly-once semantics
                request_timeout_ms=30000,
                max_block_ms=60000,
            )
            logger.info(f"Kafka producer connected to {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Kafka not available (attempt {attempt}/{retries}). Retrying in {retry_delay}s...")
            time.sleep(retry_delay)
    logger.error("Could not connect to Kafka after all retries.")
    return None


# ── Main publishing loop ──────────────────────────────────────────────────────
def run_producer(
    interval_seconds: float = 0.3,
    max_events: Optional[int] = None,
    dry_run: bool = False,
) -> None:
    """
    Publishes POS events to Kafka topics:
      - transactions_topic  → full transaction
      - inventory_topic     → stock update
      - customer_events     → customer behavior
    """
    producer = None if dry_run else create_producer()
    if not dry_run and producer is None:
        logger.error("Exiting: no Kafka connection.")
        return

    published = {"transactions": 0, "inventory": 0, "customers": 0, "errors": 0}

    try:
        for txn in transaction_stream(interval_seconds=interval_seconds, max_events=max_events):
            txn_id = txn["transaction_id"]
            store_id = txn["store_id"]

            # ── Transactions topic ──────────────────────────────────────────
            if dry_run:
                logger.info(f"[DRY RUN] Transaction: {txn_id} | {txn['store_city']} | {txn['product_name']} | ₹{txn['total_amount']}")
            else:
                future = producer.send(
                    TOPICS["transactions"],
                    key=store_id,         # Partition by store for ordering
                    value=txn
                )
                future.add_callback(on_send_success)
                future.add_errback(lambda exc, e=txn: on_send_error(exc, e, producer))
            published["transactions"] += 1

            # ── Inventory topic ─────────────────────────────────────────────
            inv_event = generate_inventory_event(txn)
            if not dry_run:
                producer.send(
                    TOPICS["inventory"],
                    key=f"{store_id}_{txn['product_id']}",
                    value=inv_event
                )
            published["inventory"] += 1

            # ── Customer events topic ───────────────────────────────────────
            cust_event = generate_customer_event(txn)
            if not dry_run:
                producer.send(
                    TOPICS["customers"],
                    key=txn["customer_id"],
                    value=cust_event
                )
            published["customers"] += 1

            # Progress log every 500 events
            if published["transactions"] % 500 == 0:
                logger.info(
                    f"Published → txn={published['transactions']} "
                    f"inv={published['inventory']} "
                    f"cust={published['customers']} "
                    f"errors={published['errors']}"
                )
                if not dry_run:
                    producer.flush()

    except KeyboardInterrupt:
        logger.info("Producer shutting down...")
    finally:
        if producer:
            producer.flush()
            producer.close()
        logger.info(f"Final stats: {published}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="RetailPulse Kafka Producer")
    parser.add_argument("--interval", type=float, default=0.3, help="Seconds between events")
    parser.add_argument("--max-events", type=int, default=None, help="Max events (None = infinite)")
    parser.add_argument("--dry-run", action="store_true", help="Print events without Kafka")
    args = parser.parse_args()

    run_producer(
        interval_seconds=args.interval,
        max_events=args.max_events,
        dry_run=args.dry_run,
    )
