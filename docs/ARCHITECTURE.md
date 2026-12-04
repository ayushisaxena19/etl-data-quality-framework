# Architecture

## Layers

| Layer | Tables | Rule |
|---|---|---|
| **Landing** | `data/landing/<date>/*.csv` | Immutable files as delivered |
| **Bronze** | `bronze.<source>` (all `VARCHAR`) + `_batch_date`, `_source_file`, `_run_id`, `_ingested_at` | Contract-validated, nothing else changed. Rerun = delete + reload that batch only |
| **Silver** | `dim_customer` (SCD2), `dim_merchant`, `fx_rates`, `settlements`, `transaction_events`, `transactions`, `quarantine_transactions` | Typed (`TRY_CAST`), de-duplicated, validated. Every transaction is either in `transactions` or `quarantine_transactions` |
| **Gold** | `fact_transactions`, `agg_daily_merchant`, `settlement_recon` | Business-ready, point-in-time correct, reconciled |
| **Meta** | `batch_log`, `ingestion_audit`, `schema_drift_log`, `dq_results` | Operational metadata and DQ history |

## Batch lifecycle

```
run_batch(D)
 ├─ watermark check: D <= last_success + 1, else BatchGapError
 ├─ batch_log(D) = RUNNING
 ├─ ingest: for each contract → validate header → log drift → delete bronze(D) → load → audit rows
 ├─ silver + gold: deterministic rebuild from bronze
 ├─ DQ suite: 29 rules → meta.dq_results
 │     error-level failure → batch_log(D) = FAILED_DQ, raise DataQualityGateError
 └─ batch_log(D) = SUCCESS
```

### Why rebuild silver/gold instead of incremental MERGE?

Bronze keeps the full replayable history, so a deterministic rebuild handles CDC replays, late-arriving events
and backfills correctly by construction. Idempotency is then trivially true, and it is **tested** with
order-independent table fingerprints. At large volumes the next step is partition-level `MERGE`
(rebuild only the `txn_date` partitions touched by the batch). The DQ rules and tests would not change.

## Key SQL techniques

| Problem | Technique | File |
|---|---|---|
| SCD2 from CDC | `LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at)` | `10_silver_dim_customer.sql` |
| Same-timestamp CDC events | `QUALIFY ROW_NUMBER()` with operation priority | `10_silver_dim_customer.sql` |
| Latest lifecycle state | `ROW_NUMBER()` by event time + lifecycle rank | `12_silver_transactions.sql` |
| Customer attributes at txn time | range join `txn_ts >= valid_from AND txn_ts < valid_to` | `20_gold.sql` |
| FX fallback | `ASOF JOIN ... ON t.txn_date >= fx.rate_date` | `20_gold.sql` |
| Settlement recon | `FULL OUTER JOIN` + tolerance-based classification | `20_gold.sql` |
| Partition fingerprint | `COUNT`, `SUM`, `BIT_XOR(hash(key, measure))` per partition | `quality/reconciliation.py` |
| SCD2 integrity | `LEAD(valid_from)` to find overlaps / gaps / multiple current rows | `quality/checks.py` |

## Severity policy

| Severity | Effect | Used for |
|---|---|---|
| `error` | Batch marked `FAILED_DQ`; CI goes red | Anything that makes gold numbers wrong: lost rows, duplicates, wrong FX, broken SCD2, schema break |
| `warning` | Logged, shown in scorecard, pipeline continues | Known upstream issues with a safe fallback: missing FX rate, schema drift, volume anomaly, settlement breaks (sent to ops queue) |

## Running on a cloud warehouse

| Component here | BigQuery (GCP) | Redshift + Glue (AWS) | Azure Databricks + ADF |
|---|---|---|---|
| `DuckDBWarehouse` | `google-cloud-bigquery` client | `redshift_connector` | `databricks-sql-connector` |
| landing folder | GCS bucket | S3 prefix | ADLS container |
| `read_csv` ingestion | `LOAD DATA` / external table | `COPY` from S3 / Glue job | Auto Loader / ADF copy activity |
| `ASOF JOIN` | window + `QUALIFY` | window + `ROW_NUMBER` | Spark `asof` / window |
| `hash()` / `BIT_XOR` | `FARM_FINGERPRINT` / `BIT_XOR` | `FNV_HASH` / custom | `xxhash64` / `bit_xor` |
| orchestration | Cloud Composer | Step Functions / MWAA | ADF pipeline / Workflows |
| CI quality gate | Cloud Build / GitHub Actions | CodePipeline / Jenkins | Azure DevOps |

Note: BigQuery, Redshift and Snowflake **do not enforce** primary-key or unique constraints, so the
uniqueness, referential-integrity and SCD2 rules here are the only protection against duplicates in those platforms.
