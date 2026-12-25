"""Failure-mode and chaos tests verifying quarantine thresholds, out-of-order replays, and drift resilience."""

from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from lakehouse.config import EXPECTED_COLUMNS
from lakehouse.pipeline import run_pipeline


def _write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)


class TestFailureModes(unittest.TestCase):
    def test_high_quarantine_ratio_triggers_warn_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            batches = t / "batches"
            batches.mkdir()
            _write_csv(
                batches / "bad_feed.csv",
                list(EXPECTED_COLUMNS),
                [
                    ["ORD-1", "C-1", "Alice", "pro", "P-1", "Item", "Sw", "1", "-5.00", "USD", "completed", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z"],
                    ["ORD-2", "", "Bob", "pro", "P-1", "Item", "Sw", "1", "10.00", "USD", "completed", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z"],
                    ["ORD-3", "C-3", "Carol", "pro", "P-1", "Item", "Sw", "1", "20.00", "USD", "completed", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z"],
                ],
            )
            report = run_pipeline(batches, t / "lh.db", t / "reports")
            self.assertEqual(report["overall_status"], "WARN")
            statuses = {c["name"]: c["status"] for c in report["checks"]}
            self.assertEqual(statuses["quarantine_ratio_threshold"], "WARN")
            self.assertEqual(statuses["row_count_reconciliation"], "PASS")

    def test_out_of_order_older_event_never_overwrites_newer_state(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            batches = t / "batches"
            batches.mkdir()
            # Newer event ingested FIRST
            _write_csv(
                batches / "b1_newer.csv",
                list(EXPECTED_COLUMNS),
                [
                    ["ORD-77", "C-1", "Alice", "enterprise", "P-1", "Item", "Sw", "1", "100.00", "USD", "refunded", "2026-12-01T09:00:00Z", "2026-12-02T12:00:00Z"],
                ],
            )
            # Older delayed replay ingested SECOND
            _write_csv(
                batches / "b2_older_replay.csv",
                list(EXPECTED_COLUMNS),
                [
                    ["ORD-77", "C-1", "Alice", "standard", "P-1", "Item", "Sw", "1", "100.00", "USD", "pending", "2026-12-01T09:00:00Z", "2026-12-01T09:05:00Z"],
                ],
            )
            report = run_pipeline(batches, t / "lh.db", t / "reports")
            self.assertEqual(report["overall_status"], "PASS")
            self.assertEqual(report["counts"]["superseded_rows"], 1)
            self.assertEqual(report["daily_revenue_mart"][0]["refunded_amount"], 100.0)


if __name__ == "__main__":
    unittest.main()
