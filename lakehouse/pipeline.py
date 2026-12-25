"""Core Bronze -> Silver -> Gold medallion lakehouse execution engine."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import (
    ACCEPTED_CURRENCIES,
    ACCEPTED_STATUSES,
    ACCEPTED_TIERS,
    EXPECTED_COLUMNS,
    REQUIRED_FIELDS,
)
from .quality import evaluate_quality_gates, write_reports

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _parse_iso_ts(value: str) -> datetime:
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def connect_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
    conn.commit()


def validate_record(row: dict[str, str]) -> tuple[dict[str, Any] | None, tuple[str, str] | None]:
    """Validate and type-cast a raw order record. Returns (cleaned, error)."""
    for field in REQUIRED_FIELDS:
        if row.get(field) is None or str(row.get(field)).strip() == "":
            return None, ("MISSING_REQUIRED_FIELD", f"Required field '{field}' is blank or missing.")

    try:
        quantity = int(row["quantity"].strip())
    except ValueError:
        return None, ("INVALID_QUANTITY", f"Quantity '{row['quantity']}' is not an integer.")
    if quantity <= 0:
        return None, ("INVALID_QUANTITY", f"Quantity must be > 0, got {quantity}.")

    try:
        unit_price = float(row["unit_price"].strip())
    except ValueError:
        return None, ("INVALID_PRICE", f"Unit price '{row['unit_price']}' is not numeric.")
    if unit_price < 0:
        return None, ("INVALID_PRICE", f"Unit price must be >= 0, got {unit_price}.")

    status = row["status"].strip().lower()
    if status not in ACCEPTED_STATUSES:
        return None, ("INVALID_STATUS", f"Status '{status}' not in {sorted(ACCEPTED_STATUSES)}.")

    tier = (row.get("customer_tier") or "standard").strip().lower()
    if tier not in ACCEPTED_TIERS:
        return None, ("INVALID_TIER", f"Customer tier '{tier}' not in {sorted(ACCEPTED_TIERS)}.")

    currency = row["currency"].strip().upper()
    if currency not in ACCEPTED_CURRENCIES:
        return None, ("INVALID_CURRENCY", f"Currency '{currency}' not in {sorted(ACCEPTED_CURRENCIES)}.")

    try:
        order_dt = _parse_iso_ts(row["order_ts"])
        updated_dt = _parse_iso_ts(row["updated_at"])
    except ValueError as exc:
        return None, ("INVALID_TIMESTAMP", f"Timestamp parse failed: {exc}")

    discount_raw = row.get("discount_code")
    discount_code = discount_raw.strip() if discount_raw and discount_raw.strip() else None

    return (
        {
            "order_id": row["order_id"].strip(),
            "customer_id": row["customer_id"].strip(),
            "customer_name": row["customer_name"].strip(),
            "customer_tier": tier,
            "product_id": row["product_id"].strip(),
            "product_name": row["product_name"].strip(),
            "category": row["category"].strip(),
            "quantity": quantity,
            "unit_price": round(unit_price, 2),
            "gross_amount": round(quantity * unit_price, 2),
            "currency": currency,
            "status": status,
            "discount_code": discount_code,
            "order_ts": order_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "updated_at": updated_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        },
        None,
    )


def ingest_bronze(conn: sqlite3.Connection, input_dir: Path) -> list[dict[str, Any]]:
    """Idempotently ingest CSV batch files into bronze_orders and log schema drift."""
    batch_files = sorted(input_dir.glob("*.csv"))
    ingested_summary: list[dict[str, Any]] = []
    expected_set = set(EXPECTED_COLUMNS)

    for csv_path in batch_files:
        sha = _file_sha256(csv_path)
        existing = conn.execute(
            "SELECT batch_id FROM ingested_batches WHERE file_sha256 = ?", (sha,)
        ).fetchone()
        if existing:
            ingested_summary.append({"file": csv_path.name, "batch_id": existing[0], "skipped": True})
            continue

        batch_id = f"{csv_path.stem}-{sha[:8]}"
        now = _utc_now()
        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            fieldnames = list(reader.fieldnames or [])
            rows = list(reader)

        incoming_set = set(fieldnames)
        added_cols = sorted(incoming_set - expected_set)
        missing_cols = sorted(expected_set - incoming_set)

        conn.execute(
            """
            INSERT INTO ingested_batches
                (batch_id, source_file, file_sha256, row_count, schema_columns_json,
                 added_columns_json, missing_columns_json, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch_id,
                csv_path.name,
                sha,
                len(rows),
                json.dumps(fieldnames),
                json.dumps(added_cols),
                json.dumps(missing_cols),
                now,
            ),
        )

        for idx, row in enumerate(rows, start=1):
            conn.execute(
                """
                INSERT INTO bronze_orders
                    (batch_id, source_file, row_number, order_id, customer_id,
                     raw_payload_json, ingested_at, disposition)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
                """,
                (
                    batch_id,
                    csv_path.name,
                    idx,
                    (row.get("order_id") or "").strip() or None,
                    (row.get("customer_id") or "").strip() or None,
                    json.dumps(row, sort_keys=True),
                    now,
                ),
            )

        ingested_summary.append(
            {
                "file": csv_path.name,
                "batch_id": batch_id,
                "rows": len(rows),
                "added_columns": added_cols,
                "missing_columns": missing_cols,
                "skipped": False,
            }
        )

    conn.commit()
    return ingested_summary


def process_silver_and_quarantine(conn: sqlite3.Connection) -> None:
    """Validate all Bronze records, quarantine invalid ones, and deduplicate into Silver."""
    now = _utc_now()
    rows = conn.execute(
        """
        SELECT bronze_id, batch_id, order_id, raw_payload_json
        FROM bronze_orders
        ORDER BY bronze_id ASC
        """
    ).fetchall()

    # Rebuild Silver & Quarantine deterministically from Bronze so late updates reconcile cleanly.
    conn.execute("DELETE FROM fact_orders")
    conn.execute("DELETE FROM dim_customer")
    conn.execute("DELETE FROM dim_product")
    conn.execute("DELETE FROM dim_date")
    conn.execute("DELETE FROM silver_orders")
    conn.execute("DELETE FROM quarantine_orders")

    latest_by_order: dict[str, tuple[int, dict[str, Any], datetime]] = {}
    superseded_ids: list[int] = []
    quarantine_records: list[tuple[Any, ...]] = []

    for bronze_id, batch_id, raw_order_id, payload_json in rows:
        payload = json.loads(payload_json)
        cleaned, error = validate_record(payload)
        if error is not None or cleaned is None:
            code, detail = error or ("VALIDATION_ERROR", "Unknown error")
            quarantine_records.append(
                (bronze_id, batch_id, raw_order_id, code, detail, payload_json, now)
            )
            conn.execute(
                "UPDATE bronze_orders SET disposition = 'quarantine' WHERE bronze_id = ?",
                (bronze_id,),
            )
            continue

        order_id = cleaned["order_id"]
        updated_dt = _parse_iso_ts(cleaned["updated_at"])
        existing = latest_by_order.get(order_id)
        if existing is None:
            latest_by_order[order_id] = (bronze_id, cleaned, updated_dt)
        else:
            prev_bronze_id, _prev_data, prev_dt = existing
            if (updated_dt, bronze_id) >= (prev_dt, prev_bronze_id):
                superseded_ids.append(prev_bronze_id)
                latest_by_order[order_id] = (bronze_id, cleaned, updated_dt)
            else:
                superseded_ids.append(bronze_id)

    conn.executemany(
        """
        INSERT INTO quarantine_orders
            (bronze_id, batch_id, order_id, reason_code, reason_detail, raw_payload_json, quarantined_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        quarantine_records,
    )

    for bronze_id in superseded_ids:
        conn.execute(
            "UPDATE bronze_orders SET disposition = 'superseded' WHERE bronze_id = ?",
            (bronze_id,),
        )

    for order_id, (bronze_id, rec, _dt) in sorted(latest_by_order.items()):
        conn.execute(
            "UPDATE bronze_orders SET disposition = 'silver' WHERE bronze_id = ?",
            (bronze_id,),
        )
        conn.execute(
            """
            INSERT INTO silver_orders
                (order_id, bronze_id, customer_id, customer_name, customer_tier,
                 product_id, product_name, category, quantity, unit_price, gross_amount,
                 currency, status, discount_code, order_ts, updated_at, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                bronze_id,
                rec["customer_id"],
                rec["customer_name"],
                rec["customer_tier"],
                rec["product_id"],
                rec["product_name"],
                rec["category"],
                rec["quantity"],
                rec["unit_price"],
                rec["gross_amount"],
                rec["currency"],
                rec["status"],
                rec["discount_code"],
                rec["order_ts"],
                rec["updated_at"],
                now,
            ),
        )

    conn.commit()


def build_gold_star_schema(conn: sqlite3.Connection) -> None:
    """Build SCD Type 2 dim_customer, dim_product, dim_date, and fact_orders."""
    # Derive chronological valid events (excluding quarantined records) for accurate SCD2 history.
    bronze_rows = conn.execute(
        """
        SELECT b.bronze_id, b.raw_payload_json
        FROM bronze_orders b
        LEFT JOIN quarantine_orders q ON q.bronze_id = b.bronze_id
        WHERE q.bronze_id IS NULL
        ORDER BY b.bronze_id ASC
        """
    ).fetchall()

    customer_events: list[tuple[datetime, int, dict[str, Any]]] = []
    for bronze_id, payload_json in bronze_rows:
        cleaned, error = validate_record(json.loads(payload_json))
        if error is None and cleaned is not None:
            customer_events.append((_parse_iso_ts(cleaned["updated_at"]), bronze_id, cleaned))
    customer_events.sort(key=lambda item: (item[0], item[1]))

    active_customer_sk: dict[str, tuple[int, str, str]] = {}
    for _dt, _bronze_id, rec in customer_events:
        cid = rec["customer_id"]
        cname = rec["customer_name"]
        ctier = rec["customer_tier"]
        eff = rec["updated_at"]

        current = active_customer_sk.get(cid)
        if current is None:
            cur = conn.execute(
                """
                INSERT INTO dim_customer
                    (customer_id, customer_name, customer_tier, effective_from, effective_to, is_current)
                VALUES (?, ?, ?, ?, NULL, 1)
                """,
                (cid, cname, ctier, eff),
            )
            active_customer_sk[cid] = (int(cur.lastrowid), cname, ctier)
        else:
            sk, prev_name, prev_tier = current
            if (cname, ctier) != (prev_name, prev_tier):
                conn.execute(
                    "UPDATE dim_customer SET effective_to = ?, is_current = 0 WHERE customer_sk = ?",
                    (eff, sk),
                )
                cur = conn.execute(
                    """
                    INSERT INTO dim_customer
                        (customer_id, customer_name, customer_tier, effective_from, effective_to, is_current)
                    VALUES (?, ?, ?, ?, NULL, 1)
                    """,
                    (cid, cname, ctier, eff),
                )
                active_customer_sk[cid] = (int(cur.lastrowid), cname, ctier)

    silver_rows = conn.execute(
        """
        SELECT order_id, customer_id, product_id, product_name, category,
               quantity, unit_price, gross_amount, currency, status,
               discount_code, order_ts, updated_at
        FROM silver_orders
        ORDER BY order_id ASC
        """
    ).fetchall()

    for row in silver_rows:
        (
            order_id,
            customer_id,
            product_id,
            product_name,
            category,
            quantity,
            unit_price,
            gross_amount,
            currency,
            status,
            discount_code,
            order_ts,
            updated_at,
        ) = row

        conn.execute(
            """
            INSERT INTO dim_product (product_id, product_name, category)
            VALUES (?, ?, ?)
            ON CONFLICT(product_id) DO UPDATE SET
                product_name = excluded.product_name,
                category = excluded.category
            """,
            (product_id, product_name, category),
        )

        order_dt = _parse_iso_ts(order_ts)
        date_key = order_dt.strftime("%Y-%m-%d")
        conn.execute(
            """
            INSERT OR IGNORE INTO dim_date (date_key, year, month, day, weekday)
            VALUES (?, ?, ?, ?, ?)
            """,
            (date_key, order_dt.year, order_dt.month, order_dt.day, order_dt.strftime("%A")),
        )

        customer_sk = active_customer_sk[customer_id][0]
        conn.execute(
            """
            INSERT INTO fact_orders
                (order_id, customer_sk, customer_id, product_id, date_key,
                 quantity, unit_price, gross_amount, currency, status,
                 discount_code, order_ts, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                customer_sk,
                customer_id,
                product_id,
                date_key,
                quantity,
                unit_price,
                gross_amount,
                currency,
                status,
                discount_code,
                order_ts,
                updated_at,
            ),
        )

    conn.commit()


def run_pipeline(input_dir: Path, db_path: Path, report_dir: Path) -> dict[str, Any]:
    """Execute the full Bronze -> Silver -> Gold pipeline and persist DQ reports."""
    conn = connect_db(db_path)
    try:
        init_schema(conn)
        batches = ingest_bronze(conn, input_dir)
        process_silver_and_quarantine(conn)
        build_gold_star_schema(conn)
        report = evaluate_quality_gates(conn)
        report["batches"] = batches

        run_id = f"run-{hashlib.sha256(report['executed_at'].encode('utf-8')).hexdigest()[:10]}"
        counts = report["counts"]
        conn.execute(
            """
            INSERT OR REPLACE INTO dq_runs
                (run_id, overall_status, bronze_rows, silver_rows, quarantine_rows,
                 superseded_rows, checks_json, executed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                report["overall_status"],
                counts["bronze_rows"],
                counts["silver_rows"],
                counts["quarantine_rows"],
                counts["superseded_rows"],
                json.dumps(report["checks"]),
                report["executed_at"],
            ),
        )
        conn.commit()

        json_path, md_path = write_reports(report, report_dir)
        report["run_id"] = run_id
        report["artifacts"] = {"json": str(json_path), "markdown": str(md_path)}
        return report
    finally:
        conn.close()
