"""Reproducible local throughput benchmark for the medallion lakehouse pipeline."""

from __future__ import annotations

import csv
import tempfile
import time
from pathlib import Path

from lakehouse.pipeline import run_pipeline

HEADER = [
    "order_id",
    "customer_id",
    "customer_name",
    "customer_tier",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "currency",
    "status",
    "order_ts",
    "updated_at",
]


def _write_synthetic_batch(path: Path, row_count: int) -> None:
    tiers = ("standard", "pro", "enterprise")
    statuses = ("completed", "pending", "refunded")
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(HEADER)
        for i in range(row_count):
            # Include ~5% duplicates and ~2% malformed rows to mirror realistic input mix
            oid = f"ORD-{(i - 1) if (i % 20 == 19) else i}"
            price = "-10.00" if (i % 50 == 49) else f"{49.5 + (i % 7) * 20:.2f}"
            writer.writerow([
                oid,
                f"C-{i % 250:04d}",
                f"Customer {i % 250}",
                tiers[(i // 100) % 3],
                f"P-{i % 15:02d}",
                f"Product {i % 15}",
                "Software" if i % 2 == 0 else "Hardware",
                str((i % 5) + 1),
                price,
                "USD",
                statuses[i % 3],
                f"2026-12-{(i % 20) + 1:02d}T10:00:00Z",
                f"2026-12-{(i % 20) + 1:02d}T10:{(i % 59):02d}:00Z",
            ])


def run_benchmarks(sizes: tuple[int, ...] = (1_000, 10_000, 25_000)) -> list[dict[str, float | int | str]]:
    results: list[dict[str, float | int | str]] = []
    for n in sizes:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            batch_dir = tmp_path / "batches"
            batch_dir.mkdir()
            _write_synthetic_batch(batch_dir / "synth.csv", n)
            t0 = time.perf_counter()
            report = run_pipeline(batch_dir, tmp_path / "lh.db", tmp_path / "reports")
            elapsed = time.perf_counter() - t0
            results.append(
                {
                    "rows": n,
                    "elapsed_ms": round(elapsed * 1000, 1),
                    "rows_per_sec": round(n / max(elapsed, 1e-6)),
                    "dq_status": report["overall_status"],
                    "silver_rows": report["counts"]["silver_rows"],
                    "quarantine_rows": report["counts"]["quarantine_rows"],
                }
            )
    return results


if __name__ == "__main__":
    print("| Input Rows | Elapsed (ms) | Throughput (rows/s) | Silver | Quarantine | DQ Status |")
    print("| --- | --- | --- | --- | --- | --- |")
    for row in run_benchmarks():
        print(
            f"| {row['rows']:,} | {row['elapsed_ms']} | {row['rows_per_sec']:,} "
            f"| {row['silver_rows']:,} | {row['quarantine_rows']:,} | {row['dq_status']} |"
        )
