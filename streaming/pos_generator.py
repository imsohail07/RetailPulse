"""
RetailPulse DE Platform
POS Transaction Generator — Realistic Retail Event Streaming Engine
Generates synthetic but realistic POS events resembling Amazon/Walmart-style transactions
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Generator
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("POSGenerator")

# ── Reference data ─────────────────────────────────────────────────────────────
STORES = [
    {"store_id": "S001", "city": "Hyderabad", "state": "TG", "region": "South"},
    {"store_id": "S002", "city": "Bangalore",  "state": "KA", "region": "South"},
    {"store_id": "S003", "city": "Mumbai",     "state": "MH", "region": "West"},
    {"store_id": "S004", "city": "Delhi",      "state": "DL", "region": "North"},
    {"store_id": "S005", "city": "Chennai",    "state": "TN", "region": "South"},
    {"store_id": "S006", "city": "Pune",       "state": "MH", "region": "West"},
    {"store_id": "S007", "city": "Kolkata",    "state": "WB", "region": "East"},
    {"store_id": "S008", "city": "Ahmedabad",  "state": "GJ", "region": "West"},
]

PRODUCTS = [
    {"product_id": "P1001", "name": "Basmati Rice 5kg",        "category": "Grocery",      "base_price": 349.00},
    {"product_id": "P1002", "name": "Sunflower Oil 1L",        "category": "Grocery",      "base_price": 135.00},
    {"product_id": "P1003", "name": "Toor Dal 1kg",            "category": "Grocery",      "base_price": 165.00},
    {"product_id": "P1004", "name": "Amul Butter 500g",        "category": "Dairy",        "base_price": 285.00},
    {"product_id": "P1005", "name": "Full Cream Milk 1L",      "category": "Dairy",        "base_price": 68.00},
    {"product_id": "P1006", "name": "Lay's Chips Classic",     "category": "Snacks",       "base_price": 20.00},
    {"product_id": "P1007", "name": "Maggi Noodles 12pk",      "category": "Snacks",       "base_price": 144.00},
    {"product_id": "P1008", "name": "Coca-Cola 2L",            "category": "Beverages",    "base_price": 95.00},
    {"product_id": "P1009", "name": "Sprite 600ml",            "category": "Beverages",    "base_price": 40.00},
    {"product_id": "P1010", "name": "Dettol Soap 3pk",         "category": "Personal Care","base_price": 98.00},
    {"product_id": "P1011", "name": "Colgate Toothpaste 200g", "category": "Personal Care","base_price": 75.00},
    {"product_id": "P1012", "name": "Ariel Detergent 2kg",     "category": "Household",    "base_price": 380.00},
    {"product_id": "P1013", "name": "Vim Dishwash Bar 3pk",    "category": "Household",    "base_price": 72.00},
    {"product_id": "P1014", "name": "Bourn Vita 500g",         "category": "Health",       "base_price": 290.00},
    {"product_id": "P1015", "name": "Ensure Protein 400g",     "category": "Health",       "base_price": 890.00},
    {"product_id": "P1016", "name": "Head & Shoulders 400ml",  "category": "Personal Care","base_price": 320.00},
    {"product_id": "P1017", "name": "Himalaya Face Wash",      "category": "Personal Care","base_price": 150.00},
    {"product_id": "P1018", "name": "Good Day Biscuits 500g",  "category": "Snacks",       "base_price": 50.00},
    {"product_id": "P1019", "name": "Haldiram's Namkeen 400g", "category": "Snacks",       "base_price": 120.00},
    {"product_id": "P1020", "name": "Tata Tea Premium 500g",   "category": "Beverages",    "base_price": 210.00},
    {"product_id": "P1021", "name": "Nescafe Classic 200g",    "category": "Beverages",    "base_price": 420.00},
    {"product_id": "P1022", "name": "Parle-G Biscuits 800g",   "category": "Snacks",       "base_price": 60.00},
    {"product_id": "P1023", "name": "Fortune Soya Chunks 1kg", "category": "Grocery",      "base_price": 95.00},
    {"product_id": "P1024", "name": "Aashirvaad Atta 10kg",    "category": "Grocery",      "base_price": 440.00},
    {"product_id": "P1025", "name": "Kissan Mixed Jam 500g",   "category": "Grocery",      "base_price": 145.00},
]

PAYMENT_MODES = ["UPI", "Credit Card", "Debit Card", "Cash", "Net Banking", "Wallet"]
PAYMENT_WEIGHTS = [0.40, 0.22, 0.18, 0.10, 0.05, 0.05]

CUSTOMER_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]

# Inventory pool per store/product (simulated)
_inventory_pool: dict[str, int] = {}


def _init_inventory() -> None:
    for store in STORES:
        for product in PRODUCTS:
            key = f"{store['store_id']}_{product['product_id']}"
            _inventory_pool[key] = random.randint(50, 500)


def _get_inventory(store_id: str, product_id: str, qty: int) -> int:
    key = f"{store_id}_{product_id}"
    if key not in _inventory_pool:
        _inventory_pool[key] = random.randint(50, 500)
    _inventory_pool[key] = max(0, _inventory_pool[key] - qty)
    return _inventory_pool[key]


def _hour_based_volume_factor() -> float:
    """Retail traffic peaks: morning 9-11, lunch 12-14, evening 17-21."""
    hour = datetime.now().hour
    if 9 <= hour <= 11:
        return 1.8
    elif 12 <= hour <= 14:
        return 1.5
    elif 17 <= hour <= 21:
        return 2.2
    elif 0 <= hour <= 6:
        return 0.2
    return 1.0


def generate_transaction() -> dict:
    """Generate a single realistic POS transaction event."""
    store = random.choice(STORES)
    product = random.choice(PRODUCTS)
    qty = random.choices(
        [1, 2, 3, 4, 5, 6, 10],
        weights=[0.40, 0.25, 0.15, 0.08, 0.06, 0.04, 0.02]
    )[0]

    # Price with minor variance (±3%) simulating promotions/discounts
    price_variance = random.uniform(0.97, 1.03)
    unit_price = round(product["base_price"] * price_variance, 2)
    total_amount = round(unit_price * qty, 2)

    payment_mode = random.choices(PAYMENT_MODES, weights=PAYMENT_WEIGHTS)[0]
    customer_id = f"C{random.randint(10000, 99999)}"
    inventory_remaining = _get_inventory(store["store_id"], product["product_id"], qty)

    # Simulate occasional anomalies for fraud detection (1% of events)
    is_anomalous = random.random() < 0.01
    if is_anomalous:
        unit_price = round(unit_price * random.choice([0.01, 0.1, 10.0, 50.0]), 2)
        qty = random.choice([100, 200, 500])

    event = {
        "transaction_id":      str(uuid.uuid4()),
        "store_id":            store["store_id"],
        "store_city":          store["city"],
        "store_state":         store["state"],
        "store_region":        store["region"],
        "product_id":          product["product_id"],
        "product_name":        product["name"],
        "product_category":    product["category"],
        "customer_id":         customer_id,
        "customer_tier":       random.choice(CUSTOMER_TIERS),
        "timestamp":           datetime.now(timezone.utc).isoformat(),
        "event_date":          datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "event_hour":          datetime.now(timezone.utc).hour,
        "qty":                 qty,
        "unit_price":          unit_price,
        "total_amount":        total_amount,
        "payment_mode":        payment_mode,
        "inventory_remaining": inventory_remaining,
        "discount_applied":    round(random.uniform(0, 0.15), 3),
        "is_return":           random.random() < 0.02,   # 2% returns
        "cashier_id":          f"EMP{random.randint(1000, 9999)}",
        "terminal_id":         f"POS{random.randint(1, 20):02d}",
        "schema_version":      "1.0",
    }
    return event


def generate_inventory_event(transaction: dict) -> dict:
    """Derive inventory event from a transaction."""
    return {
        "event_id":          str(uuid.uuid4()),
        "store_id":          transaction["store_id"],
        "product_id":        transaction["product_id"],
        "product_name":      transaction["product_name"],
        "product_category":  transaction["product_category"],
        "qty_sold":          transaction["qty"],
        "inventory_remaining": transaction["inventory_remaining"],
        "timestamp":         transaction["timestamp"],
        "restock_needed":    transaction["inventory_remaining"] < 20,
        "low_stock_alert":   transaction["inventory_remaining"] < 50,
        "schema_version":    "1.0",
    }


def generate_customer_event(transaction: dict) -> dict:
    """Derive customer behavior event from a transaction."""
    return {
        "event_id":       str(uuid.uuid4()),
        "customer_id":    transaction["customer_id"],
        "customer_tier":  transaction["customer_tier"],
        "store_id":       transaction["store_id"],
        "product_id":     transaction["product_id"],
        "category":       transaction["product_category"],
        "amount_spent":   transaction["total_amount"],
        "payment_mode":   transaction["payment_mode"],
        "timestamp":      transaction["timestamp"],
        "event_type":     "RETURN" if transaction["is_return"] else "PURCHASE",
        "schema_version": "1.0",
    }


def transaction_stream(
    interval_seconds: float = 0.5,
    max_events: int | None = None
) -> Generator[dict, None, None]:
    """
    Yields POS transaction events continuously.
    interval_seconds: base delay between events (adjusted by hour-of-day factor)
    max_events: stop after N events (None = infinite)
    """
    _init_inventory()
    count = 0
    logger.info("POS Generator started. Press Ctrl+C to stop.")
    try:
        while max_events is None or count < max_events:
            factor = _hour_based_volume_factor()
            actual_interval = interval_seconds / factor
            event = generate_transaction()
            yield event
            count += 1
            if count % 100 == 0:
                logger.info(f"Generated {count} events | Last: {event['store_city']} | {event['product_name']}")
            time.sleep(actual_interval)
    except KeyboardInterrupt:
        logger.info(f"Generator stopped after {count} events.")


# ── Standalone test ──────────────────────────────────────────────────────────
if __name__ == "__main__":
    _init_inventory()
    print("=== RetailPulse POS Generator — Sample Events ===\n")
    for i, txn in enumerate(transaction_stream(interval_seconds=0.1, max_events=5), 1):
        print(f"Event {i}:")
        print(json.dumps(txn, indent=2))
        print()
