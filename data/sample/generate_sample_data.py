"""
RetailPulse DE Platform
Sample Data Generator — Creates CSV/JSON test data for offline testing
No Kafka or Spark required. Run this first to get test data.
"""

import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

OUTPUT_DIR = os.getenv("SAMPLE_DATA_DIR", os.path.join(os.path.dirname(__file__), "..","data","sample"))
os.makedirs(OUTPUT_DIR, exist_ok=True)

STORES = [
    {"store_id":"S001","city":"Hyderabad","state":"TG","region":"South"},
    {"store_id":"S002","city":"Bangalore","state":"KA","region":"South"},
    {"store_id":"S003","city":"Mumbai","state":"MH","region":"West"},
    {"store_id":"S004","city":"Delhi","state":"DL","region":"North"},
    {"store_id":"S005","city":"Chennai","state":"TN","region":"South"},
    {"store_id":"S006","city":"Pune","state":"MH","region":"West"},
    {"store_id":"S007","city":"Kolkata","state":"WB","region":"East"},
    {"store_id":"S008","city":"Ahmedabad","state":"GJ","region":"West"},
]
PRODUCTS = [
    {"product_id":"P1001","name":"Basmati Rice 5kg","category":"Grocery","base_price":349.00},
    {"product_id":"P1002","name":"Sunflower Oil 1L","category":"Grocery","base_price":135.00},
    {"product_id":"P1003","name":"Toor Dal 1kg","category":"Grocery","base_price":165.00},
    {"product_id":"P1004","name":"Amul Butter 500g","category":"Dairy","base_price":285.00},
    {"product_id":"P1005","name":"Full Cream Milk 1L","category":"Dairy","base_price":68.00},
    {"product_id":"P1006","name":"Lay's Chips Classic","category":"Snacks","base_price":20.00},
    {"product_id":"P1007","name":"Maggi Noodles 12pk","category":"Snacks","base_price":144.00},
    {"product_id":"P1008","name":"Coca-Cola 2L","category":"Beverages","base_price":95.00},
    {"product_id":"P1009","name":"Sprite 600ml","category":"Beverages","base_price":40.00},
    {"product_id":"P1010","name":"Dettol Soap 3pk","category":"Personal Care","base_price":98.00},
    {"product_id":"P1011","name":"Colgate Toothpaste 200g","category":"Personal Care","base_price":75.00},
    {"product_id":"P1012","name":"Ariel Detergent 2kg","category":"Household","base_price":380.00},
    {"product_id":"P1013","name":"Vim Dishwash Bar 3pk","category":"Household","base_price":72.00},
    {"product_id":"P1014","name":"Bourn Vita 500g","category":"Health","base_price":290.00},
    {"product_id":"P1015","name":"Ensure Protein 400g","category":"Health","base_price":890.00},
    {"product_id":"P1016","name":"Head & Shoulders 400ml","category":"Personal Care","base_price":320.00},
    {"product_id":"P1017","name":"Himalaya Face Wash","category":"Personal Care","base_price":150.00},
    {"product_id":"P1018","name":"Good Day Biscuits 500g","category":"Snacks","base_price":50.00},
    {"product_id":"P1019","name":"Haldiram's Namkeen 400g","category":"Snacks","base_price":120.00},
    {"product_id":"P1020","name":"Tata Tea Premium 500g","category":"Beverages","base_price":210.00},
    {"product_id":"P1021","name":"Nescafe Classic 200g","category":"Beverages","base_price":420.00},
    {"product_id":"P1022","name":"Parle-G Biscuits 800g","category":"Snacks","base_price":60.00},
    {"product_id":"P1023","name":"Fortune Soya Chunks 1kg","category":"Grocery","base_price":95.00},
    {"product_id":"P1024","name":"Aashirvaad Atta 10kg","category":"Grocery","base_price":440.00},
    {"product_id":"P1025","name":"Kissan Mixed Jam 500g","category":"Grocery","base_price":145.00},
]
PAYMENT_MODES  = ["UPI","Credit Card","Debit Card","Cash","Net Banking","Wallet"]
PAYMENT_WEIGHTS = [0.40, 0.22, 0.18, 0.10, 0.05, 0.05]
CUSTOMER_TIERS  = ["Bronze","Silver","Gold","Platinum"]

_inventory = {
    f"{s['store_id']}_{p['product_id']}": random.randint(50, 500)
    for s in STORES for p in PRODUCTS
}


def _gen_txn(days_back: int = 90) -> dict:
    store   = random.choice(STORES)
    product = random.choice(PRODUCTS)
    qty     = random.choices([1,2,3,4,5,6], weights=[0.40,0.25,0.15,0.08,0.06,0.06])[0]
    price   = round(product["base_price"] * random.uniform(0.97, 1.03), 2)
    amount  = round(price * qty, 2)
    key     = f"{store['store_id']}_{product['product_id']}"
    _inventory[key] = max(0, _inventory.get(key, 100) - qty)

    ts = datetime.now(timezone.utc) - timedelta(
        days=random.uniform(0, days_back),
        hours=random.uniform(0, 23),
        minutes=random.uniform(0, 59),
    )
    discount = round(random.uniform(0, 0.15), 3)
    return {
        "transaction_id":      str(uuid.uuid4()),
        "store_id":            store["store_id"],
        "store_city":          store["city"],
        "store_state":         store["state"],
        "store_region":        store["region"],
        "product_id":          product["product_id"],
        "product_name":        product["name"],
        "product_category":    product["category"],
        "customer_id":         f"C{random.randint(10000,99999)}",
        "customer_tier":       random.choice(CUSTOMER_TIERS),
        "timestamp":           ts.isoformat(),
        "event_date":          ts.strftime("%Y-%m-%d"),
        "event_hour":          ts.hour,
        "qty":                 qty,
        "unit_price":          price,
        "total_amount":        amount,
        "net_amount":          round(amount * (1 - discount), 2),
        "payment_mode":        random.choices(PAYMENT_MODES, weights=PAYMENT_WEIGHTS)[0],
        "inventory_remaining": _inventory[key],
        "discount_applied":    discount,
        "is_return":           random.random() < 0.02,
        "cashier_id":          f"EMP{random.randint(1000,9999)}",
        "terminal_id":         f"POS{random.randint(1,20):02d}",
        "schema_version":      "1.0",
    }


def generate_transactions_csv(n: int = 5000, days_back: int = 90) -> str:
    rows = [_gen_txn(days_back) for _ in range(n)]
    path = os.path.join(OUTPUT_DIR, "transactions.csv")
    if rows:
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
    print(f"Saved {n:,} transactions → {path}")
    return path


def generate_transactions_json(n: int = 100) -> str:
    rows = [_gen_txn(7) for _ in range(n)]
    path = os.path.join(OUTPUT_DIR, "transactions_sample.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, default=str)
    print(f"Saved {n} transactions (JSON) → {path}")
    return path


def generate_inventory_csv() -> str:
    rows = []
    for store in STORES:
        for product in PRODUCTS:
            remaining = _inventory.get(f"{store['store_id']}_{product['product_id']}", 100)
            status = ("OUT_OF_STOCK" if remaining == 0
                      else "CRITICAL" if remaining < 20
                      else "LOW" if remaining < 50
                      else "HEALTHY")
            rows.append({
                "store_id":            store["store_id"],
                "store_city":          store["city"],
                "product_id":          product["product_id"],
                "product_name":        product["name"],
                "product_category":    product["category"],
                "inventory_remaining": remaining,
                "stock_status":        status,
                "restock_needed":      remaining < 20,
                "low_stock_alert":     remaining < 50,
            })
    path = os.path.join(OUTPUT_DIR, "inventory.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} inventory records → {path}")
    return path


def generate_stores_csv() -> str:
    rows = [
        {"store_key":"SK001","store_id":"S001","store_name":"Hyderabad Banjara Hills",
         "city":"Hyderabad","state":"Telangana","region":"South","store_type":"Urban","area_sqft":5000},
        {"store_key":"SK002","store_id":"S002","store_name":"Bangalore Koramangala",
         "city":"Bangalore","state":"Karnataka","region":"South","store_type":"Urban","area_sqft":6200},
        {"store_key":"SK003","store_id":"S003","store_name":"Mumbai Andheri",
         "city":"Mumbai","state":"Maharashtra","region":"West","store_type":"Urban","area_sqft":7800},
        {"store_key":"SK004","store_id":"S004","store_name":"Delhi Connaught Place",
         "city":"Delhi","state":"Delhi","region":"North","store_type":"Urban","area_sqft":8500},
        {"store_key":"SK005","store_id":"S005","store_name":"Chennai Anna Nagar",
         "city":"Chennai","state":"Tamil Nadu","region":"South","store_type":"Urban","area_sqft":4800},
        {"store_key":"SK006","store_id":"S006","store_name":"Pune Hinjewadi",
         "city":"Pune","state":"Maharashtra","region":"West","store_type":"Suburban","area_sqft":3600},
        {"store_key":"SK007","store_id":"S007","store_name":"Kolkata Park Street",
         "city":"Kolkata","state":"West Bengal","region":"East","store_type":"Urban","area_sqft":4200},
        {"store_key":"SK008","store_id":"S008","store_name":"Ahmedabad CG Road",
         "city":"Ahmedabad","state":"Gujarat","region":"West","store_type":"Urban","area_sqft":3900},
    ]
    path = os.path.join(OUTPUT_DIR, "dim_store.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} store records → {path}")
    return path


def generate_products_csv() -> str:
    path = os.path.join(OUTPUT_DIR, "dim_product.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["product_id","product_name","category","base_price","brand","department"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        brands = {
            "Grocery":"Various","Dairy":"Amul","Snacks":"PepsiCo/Parle/Nestle",
            "Beverages":"Coca-Cola/Tata","Personal Care":"P&G/HUL","Household":"P&G/HUL","Health":"Abbott/Cadbury"
        }
        for p in PRODUCTS:
            writer.writerow({
                "product_id":   p["product_id"],
                "product_name": p["name"],
                "category":     p["category"],
                "base_price":   p["base_price"],
                "brand":        brands.get(p["category"],"Various"),
                "department":   "Food & Grocery" if p["category"] in ("Grocery","Dairy","Snacks","Beverages")
                                else "Health & Beauty" if p["category"] in ("Personal Care","Health")
                                else "Home Care",
            })
    print(f"Saved {len(PRODUCTS)} product records → {path}")
    return path


if __name__ == "__main__":
    print("=" * 55)
    print("RetailPulse DE — Sample Data Generator")
    print("=" * 55)
    random.seed(42)

    generate_transactions_csv(n=10000, days_back=90)
    generate_transactions_json(n=50)
    generate_inventory_csv()
    generate_stores_csv()
    generate_products_csv()

    print("\nAll sample data files generated successfully.")
    print(f"Output directory: {OUTPUT_DIR}")
    print("\nFiles created:")
    for f in os.listdir(OUTPUT_DIR):
        size = os.path.getsize(os.path.join(OUTPUT_DIR, f))
        print(f"  {f:<40} {size/1024:.1f} KB")
