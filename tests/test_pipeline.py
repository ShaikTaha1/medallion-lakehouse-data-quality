"""Unit and integration tests for the medallion lakehouse pipeline."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from lakehouse.pipeline import run_pipeline, validate_record

BATCHES_DIR = Path(__file__).resolve().parent.parent / "data" / "batches"


class TestValidation(unittest.TestCase):
    def _base_row(self, **overrides: str) -> dict[str, str]:
        row = {
            "order_id": "ORD-9001",
            "customer_id": "C-900",
            "customer_name": "Acme Corp",
            "customer_tier": "pro",
            "product_id": "P-10",
            "product_name": "Sensor",
            "category": "Hardware",
            "quantity": "2",
            "unit_price": "50.00",
            "currency": "USD",
            "status": "completed",
            "order_ts": "2026-12-01T10:00:00Z",
            "updated_at": "2026-12-01T10:00:00Z",
        }
        row.update(overrides)
        return row

    def test_valid_record_computes_gross_amount(self) -> None:
        cleaned, error = validate_record(self._base_row(discount_code="SAVE10"))
        self.assertIsNone(error)
        assert cleaned is not None
        self.assertEqual(cleaned["gross_amount"], 100.0)
        self.assertEqual(cleaned["discount_code"], "SAVE10")

    def test_rejects_negative_price(self) -> None:
        cleaned, error = validate_record(self._base_row(unit_price="-1.00"))
        self.assertIsNone(cleaned)
        assert error is not None
        self.assertEqual(error[0], "INVALID_PRICE")

    def test_rejects_missing_customer_id(self) -> None:
        cleaned, error = validate_record(self._base_row(customer_id=""))
        self.assertIsNone(cleaned)
        assert error is not None
        self.assertEqual(error[0], "MISSING_REQUIRED_FIELD")

    def test_rejects_invalid_status(self) -> None:
        cleaned, error = validate_record(self._base_row(status="shipped_maybe"))
        self.assertIsNone(cleaned)
        assert error is not None
        self.assertEqual(error[0], "INVALID_STATUS")


class TestMedallionPipeline(unittest.TestCase):
    def test_end_to_end_pipeline_and_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "lakehouse.db"
            report_dir = tmp_path / "reports"

            report_1 = run_pipeline(BATCHES_DIR, db_path, report_dir)
            self.assertEqual(report_1["overall_status"], "PASS")
            self.assertEqual(report_1["counts"]["bronze_rows"], 11)
            self.assertEqual(report_1["counts"]["silver_rows"], 5)
            self.assertEqual(report_1["counts"]["quarantine_rows"], 4)
            self.assertEqual(report_1["counts"]["superseded_rows"], 2)

            # Schema drift captured for additive column in batch_02.csv
            self.assertEqual(len(report_1["schema_drift"]), 1)
            self.assertEqual(report_1["schema_drift"][0]["added_columns"], ["discount_code"])

            # SCD Type 2 history preserved for C-001 (standard -> enterprise)
            conn = sqlite3.connect(str(db_path))
            try:
                c001_versions = conn.execute(
                    "SELECT customer_tier, is_current FROM dim_customer WHERE customer_id = 'C-001' ORDER BY customer_sk"
                ).fetchall()
                self.assertEqual(c001_versions, [("standard", 0), ("enterprise", 1)])

                # Late update on ORD-1003 reflected as refunded in Gold fact_orders
                ord_1003 = conn.execute(
                    "SELECT status FROM fact_orders WHERE order_id = 'ORD-1003'"
                ).fetchone()
                self.assertEqual(ord_1003, ("refunded",))

                # Duplicate ORD-1002 resolved to latest completed status
                ord_1002 = conn.execute(
                    "SELECT status FROM silver_orders WHERE order_id = 'ORD-1002'"
                ).fetchone()
                self.assertEqual(ord_1002, ("completed",))
            finally:
                conn.close()

            # Re-running the pipeline with the exact same files must be idempotent
            report_2 = run_pipeline(BATCHES_DIR, db_path, report_dir)
            self.assertEqual(report_2["counts"], report_1["counts"])
            self.assertTrue(all(b["skipped"] for b in report_2["batches"]))

            # Report artifacts written cleanly
            json_report = json.loads((report_dir / "dq_report.json").read_text(encoding="utf-8"))
            self.assertEqual(json_report["overall_status"], "PASS")
            self.assertTrue((report_dir / "run_summary.md").is_file())


if __name__ == "__main__":
    unittest.main()
