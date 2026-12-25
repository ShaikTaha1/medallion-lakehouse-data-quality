# Cloud Lakehouse Portability Mapping

Every pattern in the local SQLite runner maps directly to production **Azure / Databricks** and **Snowflake** primitives:

| Pipeline Pattern | Local SQLite Reference | Databricks (Azure ADLS + Delta Lake) | Snowflake |
| --- | --- | --- | --- |
| Idempotent raw load | `ingested_batches` SHA-256 registry + `bronze_orders` | Auto Loader (`cloudFiles`) with schema location checkpointing | `COPY INTO` with load metadata history / Snowpipe |
| Schema evolution & drift | Header diff logged in `ingested_batches` | `cloudFiles.schemaEvolutionMode = addNewColumns` + rescued data column | `ENABLE_SCHEMA_EVOLUTION = TRUE` + `INFER_SCHEMA` |
| Dead-letter quarantine | `quarantine_orders` with `reason_code` | Lakeflow Declarative Pipelines (DLT) `@dlt.expect_or_drop` + quarantine table | `VALIDATION_MODE` / reject table via `RESULT_SCAN` |
| Deduplicated Silver upsert | `silver_orders` keyed by `order_id` | Delta `MERGE INTO silver_orders USING ...` ordered by `updated_at` | `MERGE INTO silver_orders` or `DYNAMIC TABLE` with `QUALIFY ROW_NUMBER()` |
| SCD Type 2 customer dimension | `dim_customer` (`effective_from`, `effective_to`, `is_current`) | `APPLY CHANGES INTO ... STORED AS SCD TYPE 2` | `STREAM` + `TASK` executing `MERGE INTO` or dbt snapshot |
| Automated DQ gates | `lakehouse/quality.py` → `dq_report.json` | Great Expectations / DLT expectations / Unity Catalog data quality | Snowflake Data Metric Functions (DMFs) / dbt tests |
| Orchestration | `dags/medallion_lakehouse_dag.py` | Databricks Workflows / Apache Airflow | Airflow / Snowflake Tasks |
