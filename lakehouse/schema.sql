-- Bronze layer: append-only raw order events with ingestion & lineage metadata
CREATE TABLE IF NOT EXISTS ingested_batches (
    batch_id TEXT PRIMARY KEY,
    source_file TEXT NOT NULL,
    file_sha256 TEXT NOT NULL UNIQUE,
    row_count INTEGER NOT NULL,
    schema_columns_json TEXT NOT NULL,
    added_columns_json TEXT NOT NULL,
    missing_columns_json TEXT NOT NULL,
    ingested_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_orders (
    bronze_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    source_file TEXT NOT NULL,
    row_number INTEGER NOT NULL,
    order_id TEXT,
    customer_id TEXT,
    raw_payload_json TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    disposition TEXT NOT NULL DEFAULT 'pending',
    FOREIGN KEY (batch_id) REFERENCES ingested_batches(batch_id)
);

-- Quarantine / dead-letter layer for invalid records
CREATE TABLE IF NOT EXISTS quarantine_orders (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    bronze_id INTEGER NOT NULL UNIQUE,
    batch_id TEXT NOT NULL,
    order_id TEXT,
    reason_code TEXT NOT NULL,
    reason_detail TEXT NOT NULL,
    raw_payload_json TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    FOREIGN KEY (bronze_id) REFERENCES bronze_orders(bronze_id)
);

-- Silver layer: validated, deduplicated, latest-state orders
CREATE TABLE IF NOT EXISTS silver_orders (
    order_id TEXT PRIMARY KEY,
    bronze_id INTEGER NOT NULL,
    customer_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    customer_tier TEXT NOT NULL,
    product_id TEXT NOT NULL,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price REAL NOT NULL CHECK (unit_price >= 0),
    gross_amount REAL NOT NULL CHECK (gross_amount >= 0),
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    discount_code TEXT,
    order_ts TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    processed_at TEXT NOT NULL
);

-- Gold layer: SCD Type 2 customer dimension
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    customer_tier TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    effective_to TEXT,
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1))
);

CREATE INDEX IF NOT EXISTS idx_dim_customer_lookup
    ON dim_customer(customer_id, is_current);

CREATE TABLE IF NOT EXISTS dim_product (
    product_id TEXT PRIMARY KEY,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key TEXT PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    weekday TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id TEXT PRIMARY KEY,
    customer_sk INTEGER NOT NULL,
    customer_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    date_key TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    gross_amount REAL NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    discount_code TEXT,
    order_ts TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (customer_sk) REFERENCES dim_customer(customer_sk),
    FOREIGN KEY (product_id) REFERENCES dim_product(product_id),
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key)
);

-- Analytics marts
DROP VIEW IF EXISTS mart_daily_revenue;
CREATE VIEW mart_daily_revenue AS
SELECT
    f.date_key,
    COUNT(*) AS order_count,
    SUM(CASE WHEN f.status = 'completed' THEN f.gross_amount ELSE 0 END) AS completed_revenue,
    SUM(CASE WHEN f.status = 'refunded' THEN f.gross_amount ELSE 0 END) AS refunded_amount,
    SUM(CASE WHEN f.status = 'completed' THEN f.quantity ELSE 0 END) AS completed_units
FROM fact_orders f
GROUP BY f.date_key
ORDER BY f.date_key;

DROP VIEW IF EXISTS mart_category_performance;
CREATE VIEW mart_category_performance AS
SELECT
    p.category,
    COUNT(*) AS order_count,
    SUM(CASE WHEN f.status = 'completed' THEN f.gross_amount ELSE 0 END) AS net_completed_revenue,
    AVG(CASE WHEN f.status = 'completed' THEN f.gross_amount END) AS avg_order_value
FROM fact_orders f
JOIN dim_product p ON p.product_id = f.product_id
GROUP BY p.category
ORDER BY net_completed_revenue DESC;

-- Quality run log
CREATE TABLE IF NOT EXISTS dq_runs (
    run_id TEXT PRIMARY KEY,
    overall_status TEXT NOT NULL,
    bronze_rows INTEGER NOT NULL,
    silver_rows INTEGER NOT NULL,
    quarantine_rows INTEGER NOT NULL,
    superseded_rows INTEGER NOT NULL,
    checks_json TEXT NOT NULL,
    executed_at TEXT NOT NULL
);
