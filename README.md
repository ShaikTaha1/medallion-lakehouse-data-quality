# Medallion Lakehouse & Data Quality Pipeline

[![CI](https://github.com/ShaikTaha1/medallion-lakehouse-data-quality/actions/workflows/ci.yml/badge.svg)](https://github.com/ShaikTaha1/medallion-lakehouse-data-quality/actions)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-SQLite%20%7C%20Snowflake%20%7C%20Databricks-4479A1?style=flat-square)
![Airflow](https://img.shields.io/badge/Airflow-DAG%20Included-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

An end-to-end, locally runnable **Bronze → Silver → Gold** medallion lakehouse pipeline written in Python and SQL with **zero third-party runtime dependencies**. It demonstrates production data engineering patterns—idempotent ingestion, schema-drift detection, dead-letter quarantine, SCD Type 2 customer history, automated data quality gates, and star-schema marts—alongside a ready-to-adapt Apache Airflow DAG and Snowflake/Databricks portability notes.

## Architecture

```mermaid
flowchart LR
    A["Raw CSV Batches\n(batch_01, batch_02)"] --> B["Bronze Layer\nbronze_orders\n(append-only + ingestion metadata)"]
    B --> C["Schema Drift Check\n& Record Validation"]
    C -->|"valid & deduped"| D["Silver Layer\nsilver_orders (upsert)\ndim_customer (SCD Type 2)"]
    C -->|"invalid records"| Q["Quarantine\nquarantine_orders\n(reason + raw payload)"]
    D --> E["Data Quality Gates\nnot-null, PK unique, bounds,\nreconciliation, freshness"]
    E -->|"PASS / WARN"| F["Gold Star Schema\ndim_product, dim_date,\nfact_orders, mart_daily_revenue"]
    E --> G["Audit Artifacts\ndq_report.json\nrun_summary.md"]
```

## Key Features

- **Idempotent Bronze Ingestion:** Tracks file hashes (`sha256`), batch IDs, ingestion timestamps, and source filenames so re-running the same batch never duplicates raw loads.
- **Schema Evolution & Drift Detection:** Compares incoming CSV headers against the baseline contract (`expected_columns`) and records additive columns (e.g., `discount_code` appearing in `batch_02.csv`) without breaking downstream jobs.
- **Dead-Letter Quarantine:** Routes malformed records (missing required IDs, negative unit prices, invalid statuses, bad timestamps) to `quarantine_orders` with structured failure reasons instead of silently dropping rows or crashing the batch.
- **Silver Deduplication & SCD Type 2:** Deduplicates replayed `order_id` records by latest `updated_at` timestamp and maintains historical customer tier changes (`effective_from`, `effective_to`, `is_current`) in `dim_customer`.
- **Automated Data Quality Gates:** Evaluates 6 checks (PK uniqueness, required-field completeness, accepted status domain, non-negative amount bounds, referential integrity, and Bronze = Silver + Quarantine row reconciliation) and writes `artifacts/dq_report.json` + `artifacts/run_summary.md`.
- **Gold Star Schema & Analytics Marts:** Populates `dim_product`, `dim_date`, `fact_orders`, and SQL views `mart_daily_revenue` and `mart_category_performance`.
- **Airflow & Cloud Portability:** Includes [`dags/medallion_lakehouse_dag.py`](dags/medallion_lakehouse_dag.py) and [`docs/cloud_mapping.md`](docs/cloud_mapping.md) mapping each layer directly to **Azure/Databricks Delta Lake** and **Snowflake**.

## Quick Start

Requires only **Python 3.11+** (uses the standard library `sqlite3` engine):

```bash
# Run the full medallion pipeline over the sample batches
python3 -m lakehouse.cli run --input-dir data/batches --db artifacts/lakehouse.db --report-dir artifacts

# Inspect the generated summary report
cat artifacts/run_summary.md

# Run the automated test suite (works with unittest or pytest)
python3 -m unittest discover -s tests -v
```

## Architecture Decisions & Measured Benchmarks

<p align="center">
  <img src="./assets/benchmark-throughput.svg" alt="Measured Medallion Lakehouse Pipeline Throughput and Latency" width="100%" />
</p>

- **Design Record:** [`docs/ADR-001-lakehouse-design.md`](docs/ADR-001-lakehouse-design.md) — covers immutable SHA-256 ingestion ledger, quarantine vs. crash-all trade-offs, deterministic Silver/SCD2 rebuild rationale, known scale limits, and migration path to Delta Lake / Snowflake.
- **Failure-Mode Tests:** [`tests/test_failure_modes.py`](tests/test_failure_modes.py) — verifies `WARN` gate triggering above 40% quarantine ratio and out-of-order delayed replays never overwriting newer `updated_at` state.

Measured on single-threaded Python 3.12 + SQLite via `python3 -m benchmarks.bench_pipeline` (includes ~5% duplicates and ~2% malformed rows quarantined):

| Input Rows | Elapsed (ms) | Throughput (rows/s) | Silver | Quarantine | DQ Status |
| --- | --- | --- | --- | --- | --- |
| 1,000 | 82.2 | 12,164 | 940 | 20 | PASS |
| 10,000 | 746.3 | 13,399 | 9,400 | 200 | PASS |
| 25,000 | 1,839.7 | 13,589 | 23,500 | 500 | PASS |

## Sample Data Edge Cases Covered

| Batch | Edge Case | How the Pipeline Handles It |
| --- | --- | --- |
| `batch_01.csv` | Duplicate `order_id` (`ORD-1002`) | Deduplicates by keeping the latest `updated_at` record in Silver |
| `batch_01.csv` | Negative `unit_price` (`ORD-1004`) | Routed to `quarantine_orders` with `INVALID_PRICE` |
| `batch_01.csv` | Missing `customer_id` (`ORD-1005`) | Routed to `quarantine_orders` with `MISSING_REQUIRED_FIELD` |
| `batch_02.csv` | New column `discount_code` | Logged as `schema_drift` (`added_columns: ["discount_code"]`) without failing |
| `batch_02.csv` | Customer tier upgrade (`C-001`: standard → enterprise) | Closes prior SCD Type 2 row and inserts new current version |
| `batch_02.csv` | Late-arriving update to `ORD-1003` (`completed` → `refunded`) | Upserts Silver & Gold `fact_orders` idempotently |

## Repository Structure

```text
medallion-lakehouse-data-quality/
├── .github/workflows/ci.yml        # Automated CI running tests + pipeline smoke check
├── dags/medallion_lakehouse_dag.py # Apache Airflow orchestration DAG template
├── data/batches/                   # Realistic multi-batch CSV datasets with edge cases
├── docs/cloud_mapping.md           # Snowflake & Databricks Delta Lake equivalents
├── lakehouse/
│   ├── cli.py                      # CLI entrypoint (`run`, `status`)
│   ├── config.py                   # Pipeline contract & quality thresholds
│   ├── pipeline.py                 # Bronze → Silver → Gold execution engine
│   ├── quality.py                  # Data quality gate evaluator & report writers
│   └── schema.sql                  # DDL for Bronze, Silver, Quarantine, and Gold layers
├── tests/test_pipeline.py          # Unit & end-to-end integration tests
├── LICENSE
└── pyproject.toml
```

## Production Deployment & Governance

- **Container:** [`Dockerfile`](Dockerfile) — slim Python 3.12 image running as a non-root user.
- **Azure IaC Blueprint:** [`infra/terraform/main.tf`](infra/terraform/main.tf) — ADLS Gen2 hierarchical-namespace storage with TLS 1.2, disabled public network access, and `bronze` / `silver` / `gold` / `quarantine` zones.
- **Governance:** [`SECURITY.md`](SECURITY.md) · [`CONTRIBUTING.md`](CONTRIBUTING.md)

## Author

**Taha Shaik** — Data Engineer & AI Agents Builder  
[LinkedIn](https://www.linkedin.com/in/shaiktaha) · [GitHub](https://github.com/ShaikTaha1)

## Optional DuckDB vs SQLite Comparison

Run `python benchmarks/duckdb_compare.py` (requires optional `duckdb`). Measured locally with `DuckDB 2.0.1` and `SQLite 3.45.3`:

| Rows | SQLite ingest (WAL) | SQLite `GROUP BY` | DuckDB `executemany` | DuckDB `GROUP BY` |
|---:|---:|---:|---:|---:|
| 1,000 | 2.32 ms | 0.49 ms | 281.44 ms | 7.51 ms |
| 10,000 | 11.85 ms | 5.16 ms | 2,125.47 ms | **1.58 ms** |
| 25,000 | 29.86 ms | 13.04 ms | 7,969.45 ms | **3.35 ms** |

Key takeaway: row-by-row `executemany` favors SQLite, whereas columnar `GROUP BY` aggregation is **3.3–3.9× faster** in DuckDB at 10k–25k rows (production DuckDB pipelines bulk-load via Parquet/Arrow rather than `executemany`).

## Local Docker Compose Stack

Copy `.env.example` to `.env` (never commit `.env`), then start the local Postgres 16 database and pipeline runner:

```bash
cp .env.example .env
docker compose up --build
```

Outputs are written to `./out/lakehouse.db` and `./out/reports/` (`dq_report.json` and `run_summary.md`).
