"""Data quality gate evaluation and Markdown/JSON report writers."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import ACCEPTED_STATUSES, MAX_QUARANTINE_RATIO_WARN


@dataclass(frozen=True)
class QualityCheck:
    name: str
    status: str  # PASS | WARN | FAIL
    observed: Any
    expected: str
    details: str


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def evaluate_quality_gates(conn: sqlite3.Connection) -> dict[str, Any]:
    """Run automated data quality checks across Bronze, Silver, Quarantine, and Gold."""
    bronze_rows = conn.execute("SELECT COUNT(*) FROM bronze_orders").fetchone()[0]
    silver_rows = conn.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
    quarantine_rows = conn.execute("SELECT COUNT(*) FROM quarantine_orders").fetchone()[0]
    superseded_rows = conn.execute(
        "SELECT COUNT(*) FROM bronze_orders WHERE disposition = 'superseded'"
    ).fetchone()[0]
    pending_rows = conn.execute(
        "SELECT COUNT(*) FROM bronze_orders WHERE disposition = 'pending'"
    ).fetchone()[0]

    checks: list[QualityCheck] = []

    # 1. Row-count reconciliation: Bronze == Silver + Quarantine + Superseded
    accounted = silver_rows + quarantine_rows + superseded_rows
    reconciled = (bronze_rows == accounted) and (pending_rows == 0)
    checks.append(
        QualityCheck(
            name="row_count_reconciliation",
            status="PASS" if reconciled else "FAIL",
            observed=f"bronze={bronze_rows}, silver={silver_rows}, quarantine={quarantine_rows}, superseded={superseded_rows}",
            expected="bronze == silver + quarantine + superseded (pending == 0)",
            details="Every ingested raw event is accounted for across Silver, Quarantine, or superseded duplicates.",
        )
    )

    # 2. Primary key uniqueness in Silver and Gold fact_orders
    dup_silver = conn.execute(
        "SELECT COUNT(*) FROM (SELECT order_id FROM silver_orders GROUP BY order_id HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    dup_fact = conn.execute(
        "SELECT COUNT(*) FROM (SELECT order_id FROM fact_orders GROUP BY order_id HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    checks.append(
        QualityCheck(
            name="primary_key_uniqueness",
            status="PASS" if (dup_silver == 0 and dup_fact == 0) else "FAIL",
            observed={"silver_duplicates": dup_silver, "fact_duplicates": dup_fact},
            expected="0 duplicate order_id values in silver_orders and fact_orders",
            details="Ensures idempotent deduplication and upsert semantics.",
        )
    )

    # 3. Non-null required fields in Silver
    null_violations = conn.execute(
        """
        SELECT COUNT(*) FROM silver_orders
        WHERE order_id IS NULL OR TRIM(order_id) = ''
           OR customer_id IS NULL OR TRIM(customer_id) = ''
           OR product_id IS NULL OR TRIM(product_id) = ''
           OR status IS NULL OR TRIM(status) = ''
        """
    ).fetchone()[0]
    checks.append(
        QualityCheck(
            name="required_fields_not_null",
            status="PASS" if null_violations == 0 else "FAIL",
            observed=null_violations,
            expected="0 rows with null/blank required keys",
            details="Validates completeness of order_id, customer_id, product_id, and status.",
        )
    )

    # 4. Accepted status domain and non-negative monetary bounds
    placeholders = ",".join("?" for _ in ACCEPTED_STATUSES)
    invalid_status = conn.execute(
        f"SELECT COUNT(*) FROM silver_orders WHERE status NOT IN ({placeholders})",
        tuple(sorted(ACCEPTED_STATUSES)),
    ).fetchone()[0]
    negative_amounts = conn.execute(
        "SELECT COUNT(*) FROM silver_orders WHERE quantity <= 0 OR unit_price < 0 OR gross_amount < 0"
    ).fetchone()[0]
    checks.append(
        QualityCheck(
            name="domain_and_bounds",
            status="PASS" if (invalid_status == 0 and negative_amounts == 0) else "FAIL",
            observed={"invalid_status": invalid_status, "invalid_amounts": negative_amounts},
            expected="0 invalid statuses and 0 non-positive quantities / negative amounts",
            details="Confirms business rule enforcement before publishing Gold marts.",
        )
    )

    # 5. Referential integrity from Gold fact_orders to dimensions
    orphan_customers = conn.execute(
        """
        SELECT COUNT(*) FROM fact_orders f
        LEFT JOIN dim_customer c ON c.customer_sk = f.customer_sk
        WHERE c.customer_sk IS NULL
        """
    ).fetchone()[0]
    orphan_products = conn.execute(
        """
        SELECT COUNT(*) FROM fact_orders f
        LEFT JOIN dim_product p ON p.product_id = f.product_id
        WHERE p.product_id IS NULL
        """
    ).fetchone()[0]
    checks.append(
        QualityCheck(
            name="gold_referential_integrity",
            status="PASS" if (orphan_customers == 0 and orphan_products == 0) else "FAIL",
            observed={"orphan_customers": orphan_customers, "orphan_products": orphan_products},
            expected="0 orphaned foreign keys in fact_orders",
            details="Verifies every fact row resolves to valid customer_sk and product_id dimensions.",
        )
    )

    # 6. Quarantine ratio monitor (WARN above threshold to alert on bad upstream feeds)
    quarantine_ratio = (quarantine_rows / bronze_rows) if bronze_rows else 0.0
    checks.append(
        QualityCheck(
            name="quarantine_ratio_threshold",
            status="PASS" if quarantine_ratio <= MAX_QUARANTINE_RATIO_WARN else "WARN",
            observed=round(quarantine_ratio, 4),
            expected=f"<= {MAX_QUARANTINE_RATIO_WARN:.0%} of Bronze records quarantined",
            details="Flags unexpected spikes in malformed upstream records for triage.",
        )
    )

    statuses = {c.status for c in checks}
    if "FAIL" in statuses:
        overall = "FAIL"
    elif "WARN" in statuses:
        overall = "WARN"
    else:
        overall = "PASS"

    drift_rows = conn.execute(
        """
        SELECT batch_id, source_file, added_columns_json, missing_columns_json
        FROM ingested_batches
        ORDER BY ingested_at, batch_id
        """
    ).fetchall()
    schema_drift = [
        {
            "batch_id": row[0],
            "source_file": row[1],
            "added_columns": json.loads(row[2]),
            "missing_columns": json.loads(row[3]),
        }
        for row in drift_rows
        if json.loads(row[2]) or json.loads(row[3])
    ]

    daily_revenue = [
        {
            "date_key": r[0],
            "order_count": r[1],
            "completed_revenue": round(r[2], 2),
            "refunded_amount": round(r[3], 2),
            "completed_units": r[4],
        }
        for r in conn.execute("SELECT * FROM mart_daily_revenue").fetchall()
    ]

    quarantine_reasons = [
        {"reason_code": r[0], "count": r[1]}
        for r in conn.execute(
            "SELECT reason_code, COUNT(*) FROM quarantine_orders GROUP BY reason_code ORDER BY COUNT(*) DESC, reason_code"
        ).fetchall()
    ]

    return {
        "executed_at": _utc_now(),
        "overall_status": overall,
        "counts": {
            "bronze_rows": bronze_rows,
            "silver_rows": silver_rows,
            "quarantine_rows": quarantine_rows,
            "superseded_rows": superseded_rows,
            "dim_customer_versions": conn.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0],
            "fact_orders": conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0],
        },
        "schema_drift": schema_drift,
        "quarantine_breakdown": quarantine_reasons,
        "daily_revenue_mart": daily_revenue,
        "checks": [asdict(c) for c in checks],
    }


def write_reports(report: dict[str, Any], report_dir: Path) -> tuple[Path, Path]:
    """Write dq_report.json and run_summary.md to report_dir."""
    report_dir.mkdir(parents=True, exist_ok=True)
    json_path = report_dir / "dq_report.json"
    md_path = report_dir / "run_summary.md"

    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    counts = report["counts"]
    lines = [
        "# Lakehouse Pipeline Run Summary",
        "",
        f"- **Executed at:** `{report['executed_at']}`",
        f"- **Overall DQ Status:** **{report['overall_status']}**",
        f"- **Reconciliation:** Bronze `{counts['bronze_rows']}` = Silver `{counts['silver_rows']}` + Quarantine `{counts['quarantine_rows']}` + Superseded `{counts['superseded_rows']}`",
        f"- **Gold Star Schema:** `{counts['fact_orders']}` fact rows · `{counts['dim_customer_versions']}` SCD2 customer version rows",
        "",
        "## Data Quality Gates",
        "",
        "| Check | Status | Observed | Expected |",
        "| --- | --- | --- | --- |",
    ]
    for check in report["checks"]:
        obs = json.dumps(check["observed"]) if isinstance(check["observed"], dict) else str(check["observed"])
        lines.append(f"| `{check['name']}` | **{check['status']}** | `{obs}` | {check['expected']} |")

    if report["schema_drift"]:
        lines.extend(["", "## Schema Drift Detected", ""])
        for entry in report["schema_drift"]:
            lines.append(
                f"- **`{entry['source_file']}`** (`{entry['batch_id']}`): added=`{entry['added_columns']}`, missing=`{entry['missing_columns']}`"
            )

    if report["quarantine_breakdown"]:
        lines.extend(["", "## Quarantine Breakdown", "", "| Reason | Count |", "| --- | --- |"])
        for row in report["quarantine_breakdown"]:
            lines.append(f"| `{row['reason_code']}` | {row['count']} |")

    if report["daily_revenue_mart"]:
        lines.extend(
            [
                "",
                "## Gold Mart: Daily Revenue",
                "",
                "| Date | Orders | Completed Revenue | Refunded Amount | Completed Units |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for day in report["daily_revenue_mart"]:
            lines.append(
                f"| `{day['date_key']}` | {day['order_count']} | ${day['completed_revenue']:.2f} | ${day['refunded_amount']:.2f} | {day['completed_units']} |"
            )

    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return json_path, md_path
