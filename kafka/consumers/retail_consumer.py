"""
RetailPulse DE Platform
Kafka Consumer — Multi-topic consumer with manual offset management and DLQ
"""

import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime
from typing import Callable, Optional

from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("RetailPulseConsumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS = {
    "transactions": "transactions_topic",
    "inventory":    "inventory_topic",
    "customers":    "customer_events",
    "dlq":          "dlq_topic",
}

# ── In-memory aggregation buffers (flushed to Delta via Spark in prod) ─────────
_txn_buffer: list[dict] = []
_inv_buffer: list[dict] = []
_cust_buffer: list[dict] = []

_stats = defaultdict(int)
_start_time = time.time()


# ── Message handlers ──────────────────────────────────────────────────────────
def handle_transaction(msg: dict) -> None:
    _txn_buffer.append(msg)
    _stats["transactions"] += 1
    amount = msg.get("total_amount", 0)
    _stats["total_revenue"] += amount

    if msg.get("is_return"):
        _stats["returns"] += 1

    logger.debug(
        f"TXN: {msg['transaction_id']} | "
        f"{msg['store_city']} | {msg['product_name']} | ₹{amount}"
    )


def handle_inventory(msg: dict) -> None:
    _inv_buffer.append(msg)
    _stats["inventory_events"] += 1

    if msg.get("low_stock_alert"):
        logger.warning(
            f"LOW STOCK: store={msg['store_id']} "
            f"product={msg['product_name']} "
            f"remaining={msg['inventory_remaining']}"
        )
    if msg.get("restock_needed"):
        logger.warning(
            f"RESTOCK NEEDED: store={msg['store_id']} "
            f"product={msg['product_name']}"
        )


def handle_customer(msg: dict) -> None:
    _cust_buffer.append(msg)
    _stats["customer_events"] += 1


def handle_dlq(msg: dict) -> None:
    _stats["dlq_events"] += 1
    logger.error(f"DLQ event received: {msg.get('transaction_id')} | error={msg.get('error')}")


HANDLERS: dict[str, Callable] = {
    TOPICS["transactions"]: handle_transaction,
    TOPICS["inventory"]:    handle_inventory,
    TOPICS["customers"]:    handle_customer,
    TOPICS["dlq"]:          handle_dlq,
}


# ── Stats printer ─────────────────────────────────────────────────────────────
def print_stats() -> None:
    elapsed = time.time() - _start_time
    tps = _stats["transactions"] / max(elapsed, 1)
    logger.info(
        f"\n{'='*60}\n"
        f"  RETAILPULSE CONSUMER STATS\n"
        f"  Uptime          : {elapsed:.0f}s\n"
        f"  Transactions    : {_stats['transactions']:,}\n"
        f"  Total Revenue   : ₹{_stats['total_revenue']:,.2f}\n"
        f"  Returns         : {_stats['returns']:,}\n"
        f"  Inventory Events: {_stats['inventory_events']:,}\n"
        f"  Customer Events : {_stats['customer_events']:,}\n"
        f"  DLQ Events      : {_stats['dlq_events']:,}\n"
        f"  Throughput      : {tps:.1f} TPS\n"
        f"{'='*60}"
    )


# ── Consumer factory ──────────────────────────────────────────────────────────
def create_consumer(group_id: str = "retailpulse-consumers") -> KafkaConsumer:
    return KafkaConsumer(
        *list(TOPICS.values()),
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,          # Manual commit for exactly-once
        max_poll_records=500,
        fetch_max_bytes=52428800,          # 50 MB
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: b.decode("utf-8") if b else None,
        consumer_timeout_ms=-1,            # Block indefinitely
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
        max_poll_interval_ms=300000,
    )


# ── Main consume loop ─────────────────────────────────────────────────────────
_running = True

def _signal_handler(sig, frame):
    global _running
    logger.info("Shutdown signal received.")
    _running = False

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


def run_consumer(
    group_id: str = "retailpulse-consumers",
    stats_interval: int = 60,
    commit_interval: int = 100,
) -> None:
    global _running

    logger.info(f"Starting consumer | group={group_id} | topics={list(TOPICS.values())}")
    consumer = create_consumer(group_id)
    last_stats_time = time.time()
    msg_since_commit = 0

    try:
        while _running:
            records = consumer.poll(timeout_ms=1000)

            for tp, messages in records.items():
                for message in messages:
                    topic = message.topic
                    try:
                        handler = HANDLERS.get(topic)
                        if handler:
                            handler(message.value)
                        else:
                            logger.warning(f"No handler for topic: {topic}")
                        msg_since_commit += 1
                    except Exception as e:
                        logger.error(f"Handler error on topic {topic}: {e}")
                        _stats["handler_errors"] += 1

            # Manual commit every N messages
            if msg_since_commit >= commit_interval:
                consumer.commit()
                msg_since_commit = 0

            # Print stats every N seconds
            if time.time() - last_stats_time >= stats_interval:
                print_stats()
                last_stats_time = time.time()

    except KafkaError as e:
        logger.error(f"Kafka error: {e}")
    finally:
        consumer.commit()
        consumer.close()
        print_stats()
        logger.info("Consumer closed.")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="RetailPulse Kafka Consumer")
    parser.add_argument("--group-id", default="retailpulse-consumers")
    parser.add_argument("--stats-interval", type=int, default=30)
    args = parser.parse_args()
    run_consumer(group_id=args.group_id, stats_interval=args.stats_interval)
