# ADR-001: Idempotent Medallion Pipeline & Deterministic Silver Rebuild

- **Status:** Accepted
- **Owner:** Taha Shaik
- **Scope:** `medallion-lakehouse-data-quality`

## Context

Batch order feeds arrive incrementally from upstream commerce systems with four recurring failure classes:

1. **Duplicate file replays** after network retries or scheduler backfills.
2. **Late-arriving row updates** (e.g., `completed` transitioning to `refunded` in a subsequent batch).
3. **Malformed records** (missing keys, negative amounts, invalid status domains).
4. **Additive schema drift** (new optional columns such as `discount_code` introduced without coordinated release).

The reference engine must run deterministically with zero external infrastructure while preserving exact parity with cloud lakehouse primitives (Databricks Delta Lake and Snowflake).

## Decision

1. **Immutable Bronze + SHA-256 Ingestion Ledger:** Every input file is hashed prior to ingestion and recorded in `ingested_batches(file_sha256 UNIQUE)`. Re-running the same file is a no-op with zero duplicate Bronze rows.
2. **Quarantine Instead of Fail-Open or Crash-All:** Malformed records are routed to `quarantine_orders` with structured `reason_code` and verbatim JSON payload. Upstream spikes trigger a `WARN` gate once `quarantine_rows / bronze_rows > 0.40`.
3. **Deterministic Silver & SCD Type 2 Rebuild (Reference Scope):** `process_silver_and_quarantine()` recomputes Silver and `dim_customer` chronologically from valid Bronze events keyed by `(updated_at, bronze_id)`. This guarantees out-of-order replays converge to identical Gold state.
4. **Strict Conservation Invariant:** Every run asserts `bronze_rows == silver_rows + quarantine_rows + superseded_rows` and `pending == 0`.

## Alternatives Considered

| Alternative | Why Deferred / Rejected |
| --- | --- |
| Append-only Silver without dedup | Breaks PK uniqueness and double-counts replayed revenue in Gold marts. |
| Fail entire batch on single bad row | Causes pager fatigue and stalls downstream SLA reporting for isolated upstream bugs. |
| In-place incremental `MERGE` only in SQLite | Harder to verify out-of-order SCD2 backfills without distributed watermarks; mapped explicitly to Delta `APPLY CHANGES INTO` / Snowflake `MERGE` in `docs/cloud_mapping.md`. |

## Trade-Offs & Scale Limits

- **Strength:** Zero silent data loss, deterministic recovery, exact audit lineage from Gold back to `bronze_id`.
- **Known Limitation:** Recomputing Silver/Gold from full Bronze history is `O(N)` per run. It is fast for tens of thousands of rows in local SQLite (see measured numbers in `README.md`), but beyond ~5–10M rows production deployments must partition incrementally by `event_date` with Delta `MERGE` / Snowflake Dynamic Tables and object-storage compaction.

## Failure Modes & Operational Recovery

- **Corrupted/replayed file:** Skipped via `file_sha256` uniqueness check.
- **Schema drift (new column):** Allowed and recorded in `ingested_batches.added_columns_json`.
- **Upstream quality regression (>40% bad rows):** Emits `WARN`; `--fail-on-warn` returns exit code `2` to halt downstream publishing.
- **Late update arriving out of order:** Older event is marked `superseded` (`disposition = 'superseded'`), never overwriting newer `updated_at` state.
