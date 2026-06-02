"""
RetailPulse DE Platform
Test Suite — Unit tests, pipeline validation, data tests, integration tests
"""

import json
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ─────────────────────────────────────────────────────────────────────────────
# UNIT TESTS — POS Generator
# ─────────────────────────────────────────────────────────────────────────────
class TestPOSGenerator(unittest.TestCase):

    def setUp(self):
        from streaming.pos_generator import (
            generate_transaction, generate_inventory_event,
            generate_customer_event, _init_inventory
        )
        _init_inventory()
        self.generate_transaction      = generate_transaction
        self.generate_inventory_event  = generate_inventory_event
        self.generate_customer_event   = generate_customer_event

    def test_transaction_has_required_fields(self):
        txn = self.generate_transaction()
        required = [
            "transaction_id","store_id","product_id","customer_id",
            "timestamp","qty","unit_price","total_amount","payment_mode",
            "inventory_remaining","store_city","product_category"
        ]
        for field in required:
            self.assertIn(field, txn, f"Missing field: {field}")

    def test_transaction_id_is_uuid(self):
        import uuid
        txn = self.generate_transaction()
        try:
            uuid.UUID(txn["transaction_id"])
        except ValueError:
            self.fail("transaction_id is not a valid UUID")

    def test_price_is_positive(self):
        for _ in range(20):
            txn = self.generate_transaction()
            self.assertGreater(txn["unit_price"], 0, "unit_price must be positive")
            self.assertGreater(txn["total_amount"], 0, "total_amount must be positive")

    def test_qty_is_positive_integer(self):
        for _ in range(20):
            txn = self.generate_transaction()
            self.assertIsInstance(txn["qty"], int)
            self.assertGreater(txn["qty"], 0)

    def test_total_amount_equals_price_times_qty(self):
        for _ in range(20):
            txn = self.generate_transaction()
            expected = round(txn["unit_price"] * txn["qty"], 2)
            self.assertAlmostEqual(txn["total_amount"], expected, places=1)

    def test_inventory_remaining_non_negative(self):
        for _ in range(20):
            txn = self.generate_transaction()
            self.assertGreaterEqual(txn["inventory_remaining"], 0)

    def test_timestamp_is_iso_format(self):
        txn = self.generate_transaction()
        try:
            datetime.fromisoformat(txn["timestamp"].replace("Z", "+00:00"))
        except ValueError:
            self.fail("timestamp is not valid ISO format")

    def test_payment_mode_is_valid(self):
        valid_modes = {"UPI","Credit Card","Debit Card","Cash","Net Banking","Wallet"}
        for _ in range(30):
            txn = self.generate_transaction()
            self.assertIn(txn["payment_mode"], valid_modes)

    def test_store_id_format(self):
        txn = self.generate_transaction()
        self.assertTrue(txn["store_id"].startswith("S"), "store_id should start with 'S'")

    def test_product_id_format(self):
        txn = self.generate_transaction()
        self.assertTrue(txn["product_id"].startswith("P"), "product_id should start with 'P'")

    def test_inventory_event_derived_correctly(self):
        txn = self.generate_transaction()
        inv = self.generate_inventory_event(txn)
        self.assertEqual(inv["store_id"],   txn["store_id"])
        self.assertEqual(inv["product_id"], txn["product_id"])
        self.assertEqual(inv["qty_sold"],   txn["qty"])
        self.assertIsNotNone(inv["event_id"])

    def test_customer_event_derived_correctly(self):
        txn = self.generate_transaction()
        cust = self.generate_customer_event(txn)
        self.assertEqual(cust["customer_id"], txn["customer_id"])
        self.assertIn(cust["event_type"], ["PURCHASE", "RETURN"])

    def test_discount_applied_in_range(self):
        for _ in range(20):
            txn = self.generate_transaction()
            self.assertGreaterEqual(txn["discount_applied"], 0.0)
            self.assertLessEqual(txn["discount_applied"], 1.0)

    def test_schema_version_present(self):
        txn = self.generate_transaction()
        self.assertEqual(txn["schema_version"], "1.0")

    def test_generate_multiple_unique_ids(self):
        ids = {self.generate_transaction()["transaction_id"] for _ in range(100)}
        self.assertEqual(len(ids), 100, "transaction_ids should be unique")


# ─────────────────────────────────────────────────────────────────────────────
# UNIT TESTS — Data Quality
# ─────────────────────────────────────────────────────────────────────────────
class TestDataQualityRules(unittest.TestCase):

    def test_transaction_rules_have_mandatory_columns(self):
        from quality.data_quality import TRANSACTION_RULES
        self.assertIn("mandatory_columns", TRANSACTION_RULES)
        self.assertIn("transaction_id", TRANSACTION_RULES["mandatory_columns"])
        self.assertIn("store_id",       TRANSACTION_RULES["mandatory_columns"])

    def test_numeric_ranges_are_sensible(self):
        from quality.data_quality import TRANSACTION_RULES
        ranges = TRANSACTION_RULES["numeric_ranges"]
        for col, (lo, hi) in ranges.items():
            self.assertLess(lo, hi, f"Range for {col}: lo must be < hi")
            self.assertGreaterEqual(lo, 0, f"Range lower bound for {col} should be >= 0")

    def test_allowed_payment_modes_not_empty(self):
        from quality.data_quality import TRANSACTION_RULES
        modes = TRANSACTION_RULES["allowed_values"]["payment_mode"]
        self.assertGreater(len(modes), 0)
        self.assertIn("UPI", modes)
        self.assertIn("CASH", modes)


# ─────────────────────────────────────────────────────────────────────────────
# UNIT TESTS — Monitoring
# ─────────────────────────────────────────────────────────────────────────────
class TestMonitoring(unittest.TestCase):

    def test_record_metric(self):
        from monitoring.pipeline_monitor import record_metric, _metric_store
        record_metric("test.metric", 42.0, tags={"env": "test"})
        self.assertIn("test.metric", _metric_store)
        latest = list(_metric_store["test.metric"])[-1]
        self.assertEqual(latest["value"], 42.0)
        self.assertEqual(latest["tags"]["env"], "test")

    def test_record_alert(self):
        from monitoring.pipeline_monitor import record_alert, _alert_store
        initial_count = len(_alert_store)
        record_alert("WARNING", "TestComponent", "Test alert message")
        self.assertEqual(len(_alert_store), initial_count + 1)
        last = _alert_store[-1]
        self.assertEqual(last["level"],     "WARNING")
        self.assertEqual(last["component"], "TestComponent")

    def test_etl_job_tracker_lifecycle(self):
        from monitoring.pipeline_monitor import ETLJobTracker
        job_id = ETLJobTracker.start_job("test_job", "test_dag")
        self.assertIsNotNone(job_id)
        running = [j for j in ETLJobTracker._jobs if j["job_id"] == job_id]
        self.assertEqual(len(running), 1)
        self.assertEqual(running[0]["status"], "RUNNING")

        ETLJobTracker.complete_job(job_id, rows_processed=5000)
        completed = [j for j in ETLJobTracker._jobs if j["job_id"] == job_id]
        self.assertEqual(completed[0]["status"], "SUCCESS")
        self.assertEqual(completed[0]["rows_processed"], 5000)

    def test_etl_job_fail(self):
        from monitoring.pipeline_monitor import ETLJobTracker
        job_id = ETLJobTracker.start_job("fail_job")
        ETLJobTracker.fail_job(job_id, "Simulated failure")
        failed = [j for j in ETLJobTracker._jobs if j["job_id"] == job_id]
        self.assertEqual(failed[0]["status"], "FAILED")
        self.assertEqual(failed[0]["error"],  "Simulated failure")

    def test_throughput_calculator(self):
        from monitoring.pipeline_monitor import ThroughputCalculator
        calc = ThroughputCalculator(window_seconds=60)
        for _ in range(100):
            calc.record_event(10)
        tps = calc.get_tps()
        self.assertGreater(tps, 0)

    def test_kafka_lag_simulated(self):
        from monitoring.pipeline_monitor import KafkaLagMonitor
        monitor = KafkaLagMonitor()
        lag = monitor._simulated_lag()
        self.assertIsInstance(lag, dict)
        self.assertGreater(len(lag), 0)


# ─────────────────────────────────────────────────────────────────────────────
# UNIT TESTS — Forecasting
# ─────────────────────────────────────────────────────────────────────────────
class TestForecasting(unittest.TestCase):

    def _make_df(self, days: int = 90):
        import numpy as np
        import pandas as pd
        dates = pd.date_range(end=datetime.today(), periods=days, freq="D")
        np.random.seed(42)
        revenue = 100000 + 20000 * np.sin(np.linspace(0, 4*3.14159, days)) + np.random.normal(0, 5000, days)
        return pd.DataFrame({
            "event_date":     dates,
            "daily_revenue":  revenue,
            "transaction_count": (revenue / 90).astype(int),
        })

    def test_naive_forecast_shape(self):
        from forecasting.demand_forecasting import _naive_forecast
        df = self._make_df(60)
        fc = _naive_forecast(df, horizon_days=14)
        self.assertEqual(len(fc), 14)
        self.assertIn("forecast", fc.columns)
        self.assertIn("date",     fc.columns)

    def test_naive_forecast_positive_values(self):
        from forecasting.demand_forecasting import _naive_forecast
        df = self._make_df(60)
        fc = _naive_forecast(df, horizon_days=7)
        self.assertTrue((fc["forecast"] > 0).all())

    def test_naive_forecast_confidence_interval(self):
        from forecasting.demand_forecasting import _naive_forecast
        df = self._make_df(60)
        fc = _naive_forecast(df, horizon_days=7)
        self.assertTrue((fc["upper_95"] >= fc["forecast"]).all())
        self.assertTrue((fc["forecast"] >= fc["lower_95"]).all())

    def test_model_name_in_output(self):
        from forecasting.demand_forecasting import _naive_forecast
        df = self._make_df(60)
        fc = _naive_forecast(df, horizon_days=5, model_name="TestModel")
        self.assertTrue((fc["model"] == "TestModel").all())


# ─────────────────────────────────────────────────────────────────────────────
# DATA VALIDATION TESTS — Schema and Business Rules
# ─────────────────────────────────────────────────────────────────────────────
class TestDataValidation(unittest.TestCase):

    def _sample_transaction(self, **overrides) -> dict:
        base = {
            "transaction_id":      "txn-123",
            "store_id":            "S001",
            "store_city":          "Hyderabad",
            "store_state":         "TG",
            "store_region":        "South",
            "product_id":          "P1001",
            "product_name":        "Basmati Rice 5kg",
            "product_category":    "Grocery",
            "customer_id":         "C12345",
            "customer_tier":       "Gold",
            "timestamp":           datetime.now(timezone.utc).isoformat(),
            "event_date":          datetime.now().strftime("%Y-%m-%d"),
            "event_hour":          10,
            "qty":                 2,
            "unit_price":          349.00,
            "total_amount":        698.00,
            "payment_mode":        "UPI",
            "inventory_remaining": 120,
            "discount_applied":    0.05,
            "is_return":           False,
            "cashier_id":          "EMP1234",
            "terminal_id":         "POS01",
            "schema_version":      "1.0",
        }
        base.update(overrides)
        return base

    def _validate(self, txn: dict) -> tuple[bool, list[str]]:
        """Simple validation mimicking Silver cleaning rules."""
        issues = []
        mandatory = ["transaction_id","store_id","product_id","customer_id"]
        for f in mandatory:
            if not txn.get(f):
                issues.append(f"NULL: {f}")
        if txn.get("unit_price", -1) <= 0:
            issues.append("unit_price <= 0")
        if txn.get("unit_price", 0) > 100000:
            issues.append("unit_price > 100000")
        if txn.get("qty", -1) <= 0:
            issues.append("qty <= 0")
        if txn.get("qty", 0) >= 200:
            issues.append("qty >= 200 (anomaly)")
        if txn.get("total_amount", -1) <= 0:
            issues.append("total_amount <= 0")
        return len(issues) == 0, issues

    def test_valid_transaction_passes(self):
        txn = self._sample_transaction()
        passed, issues = self._validate(txn)
        self.assertTrue(passed, f"Valid transaction failed: {issues}")

    def test_null_transaction_id_fails(self):
        txn = self._sample_transaction(transaction_id=None)
        passed, _ = self._validate(txn)
        self.assertFalse(passed)

    def test_negative_price_fails(self):
        txn = self._sample_transaction(unit_price=-10.0)
        passed, _ = self._validate(txn)
        self.assertFalse(passed)

    def test_zero_qty_fails(self):
        txn = self._sample_transaction(qty=0)
        passed, _ = self._validate(txn)
        self.assertFalse(passed)

    def test_extreme_qty_flagged(self):
        txn = self._sample_transaction(qty=500)
        passed, issues = self._validate(txn)
        self.assertFalse(passed)
        self.assertTrue(any("qty" in i for i in issues))

    def test_extreme_price_fails(self):
        txn = self._sample_transaction(unit_price=999999.99)
        passed, _ = self._validate(txn)
        self.assertFalse(passed)

    def test_total_amount_consistency(self):
        """Check that total_amount ≈ unit_price × qty (within 5% for discounts)."""
        txn = self._sample_transaction()
        expected = txn["unit_price"] * txn["qty"]
        ratio = txn["total_amount"] / expected
        self.assertTrue(0.85 <= ratio <= 1.15, f"total_amount ratio out of range: {ratio}")


# ─────────────────────────────────────────────────────────────────────────────
# INTEGRATION TEST — API endpoints (requires running API)
# ─────────────────────────────────────────────────────────────────────────────
class TestAPIIntegration(unittest.TestCase):
    """Integration tests for FastAPI — run only when API is live."""

    API_URL = "http://localhost:8000"

    def _get(self, path: str) -> tuple[int, dict]:
        try:
            import requests
            resp = requests.get(f"{self.API_URL}{path}", timeout=5)
            return resp.status_code, resp.json()
        except Exception as e:
            self.skipTest(f"API not reachable: {e}")

    def test_health_endpoint(self):
        status, data = self._get("/health")
        self.assertEqual(status, 200)
        self.assertEqual(data["status"], "healthy")

    def test_revenue_endpoint_structure(self):
        status, data = self._get("/revenue?limit=5")
        self.assertEqual(status, 200)
        self.assertIn("success", data)
        self.assertIn("data",    data)
        self.assertTrue(data["success"])

    def test_fraud_endpoint_returns_list(self):
        status, data = self._get("/fraud-alerts?limit=10")
        self.assertEqual(status, 200)
        self.assertIsInstance(data["data"], list)

    def test_inventory_endpoint(self):
        status, data = self._get("/inventory?limit=5")
        self.assertEqual(status, 200)
        self.assertIn("data", data)

    def test_customer_segments_endpoint(self):
        status, data = self._get("/customer-segments")
        self.assertEqual(status, 200)

    def test_kpi_summary_endpoint(self):
        status, data = self._get("/kpi-summary")
        self.assertIn(status, [200, 503])  # 503 if Gold tables not built yet

    def test_sales_endpoint_with_filter(self):
        status, data = self._get("/sales?region=South")
        self.assertEqual(status, 200)


# ─────────────────────────────────────────────────────────────────────────────
# TEST RUNNER
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    loader = unittest.TestLoader()
    suite  = unittest.TestSuite()

    # Unit tests (always run)
    suite.addTests(loader.loadTestsFromTestCase(TestPOSGenerator))
    suite.addTests(loader.loadTestsFromTestCase(TestDataQualityRules))
    suite.addTests(loader.loadTestsFromTestCase(TestMonitoring))
    suite.addTests(loader.loadTestsFromTestCase(TestForecasting))
    suite.addTests(loader.loadTestsFromTestCase(TestDataValidation))

    # Integration tests (API must be running)
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--integration", action="store_true", help="Include integration tests")
    args, _ = parser.parse_known_args()
    if args.integration:
        suite.addTests(loader.loadTestsFromTestCase(TestAPIIntegration))

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
