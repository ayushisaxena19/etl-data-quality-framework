# Payments Data Quality Platform

[![CI](https://github.com/ayushisaxena19/payments-dq-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/ayushisaxena19/payments-dq-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-blue)
![Tests](https://img.shields.io/badge/tests-70%20passing-brightgreen)
![Coverage](https://img.shields.io/badge/coverage-87%25-brightgreen)
![SQL](https://img.shields.io/badge/SQL-DuckDB-FFF000)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A batch ETL pipeline for **cross-border card payments** (bronze → silver → gold) with a data quality
layer built in: data contracts, CDC with **SCD Type 2** history, point-in-time joins, FX conversion with fallback,
**ledger-vs-card-network settlement reconciliation**, schema-drift and volume-anomaly detection, idempotent
reruns, and a **fault-injection test suite** that proves the DQ rules catch real defects.

![DQ scorecard](docs/images/dq_scorecard.png)

---

## The problem

A payments company receives five daily feeds from five different teams. Each feed has its own failure modes:

| Feed | Owner | What goes wrong in real life |
|---|---|---|
| `customers_cdc` | core banking | replayed CDC messages, same-day insert + update, account closures |
| `transactions` | card switch | replayed events, lifecycle updates (auth → capture → refund), **late-arriving** events, negative amounts, unknown currencies, orphan keys, **new columns appearing** |
| `fx_rates` | treasury | a currency's rate simply **missing** for a day |
| `settlements` | card network | amounts that differ from the ledger, records we never authorised, records it never sent, re-sent records |
| `merchants` | onboarding | only delivered when it changes |

Finance needs gold tables they can trust, and operations needs a list of settlement breaks every morning.
This project makes the pipeline **prove** it got both right.

## How correctness is proven: ground-truth testing

The data generator injects **known** defects and writes them to `data/expected/injected_defects.json`.
The integration tests then assert **exact set equality** between what the pipeline detected and what was injected:

```python
def test_quarantine_matches_injected_defects_exactly(wh, ground_truth):
    actual = dict(wh.query("SELECT txn_id, reject_reason FROM silver.quarantine_transactions"))
    assert actual == ground_truth["quarantine"]  # no misses AND no false positives
```

Then **fault injection** corrupts a healthy warehouse in 15 realistic ways (a one-cent change, an FX
look-ahead, a wrong SCD2 version, a dropped partition, a breaking schema change…) and asserts the
right rule turns red. A guard test fails if someone adds an error-level rule without a fault case for it.

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Landing (daily files)"]
        A1[customers_cdc] --- A2[transactions] --- A3[fx_rates] --- A4[settlements] --- A5[merchants]
    end
    subgraph Bronze
        B[raw tables + batch metadata<br/>contract-validated, drift logged]
    end
    subgraph Silver
        S1[dim_customer SCD2] --- S2[transactions<br/>dedup + lifecycle] --- S3[quarantine] --- S4[fx_rates / settlements]
    end
    subgraph Gold
        G1[fact_transactions<br/>point-in-time + ASOF FX] --- G2[agg_daily_merchant] --- G3[settlement_recon]
    end
    Landing -->|contracts| Bronze --> Silver --> Gold
    Gold --> DQ{{DQ engine<br/>29 rules · 3 layers}}
    DQ --> M[(meta.dq_results)] --> R[HTML scorecard<br/>CI job summary]
    DQ -->|error-level fail| X[batch = FAILED_DQ]
```

More detail: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## What's inside

**Pipeline** (`src/dqp/pipeline.py`, `src/dqp/sql/`)
- Contract validation at ingestion: a missing required column rejects the batch; extra columns are logged as drift.
- File-level audit: rows in the file = rows loaded, recorded per batch and source.
- **SCD Type 2** customer dimension from a CDC feed (`LEAD` windows, delete handling, same-timestamp tie-breaking).
- Transaction lifecycle collapse: latest event wins, with a lifecycle-rank tie-breaker.
- **Point-in-time join**: each transaction gets the customer's risk tier *as it was at authorisation time*.
- **ASOF join for FX**: a missing rate falls back to the last known rate. The fallback is flagged and age-limited.
- **Settlement reconciliation** (full outer join): `MATCHED`, `AMOUNT_MISMATCH`, `MISSING_IN_SETTLEMENT`, `MISSING_IN_LEDGER`, `CURRENCY_MISMATCH`, with an amount tolerance.
- **Idempotent reruns + watermark control**: reprocessing a batch changes nothing, and skipping a batch is refused.

**DQ engine** (`src/dqp/quality/`, `config/dq_rules/*.yaml`)
- 15 check types: `not_null`, `unique`, `accepted_values`, `value_range`, `regex_match`, `expression`,
  `referential_integrity`, `custom_sql`, `row_count_min`, `scd2_integrity`, `schema_match`, `freshness`,
  `volume_anomaly`, `aggregate_match`, `partition_checksum`.
- Every check is SQL that counts bad rows, so nothing is pulled into Python and it scales to warehouse size.
- **Partition checksums** (`COUNT` + `SUM` + `BIT_XOR(hash(...))` per day) find *which* day is broken without moving rows.
- Batch-scoped rules (`where: batch_date = '{batch_date}'`), percentage tolerances, and `error`/`warning` severities.
- Rules are tagged with DQ dimensions (completeness, uniqueness, validity, consistency, accuracy, timeliness).
- Results are saved to `meta.dq_results` for trend analysis and rendered as an HTML scorecard and a CI job summary.

**Engineering**
- 70 tests (29 unit, 25 integration, 16 fault-injection), 87% coverage, deterministic data.
- GitHub Actions: lint, then a unit-test matrix (Python 3.10–3.12), then integration, fault-injection and an end-to-end run with the quality gate. Nightly schedule, reports uploaded as artifacts.
- Ruff, pre-commit, Dockerfile, Makefile, Dependabot, `pyproject.toml` with a `dqp` CLI.

## Quick start

```bash
git clone https://github.com/ayushisaxena19/payments-dq-platform.git
cd payments-dq-platform
python -m venv .venv && .venv\Scripts\activate        # macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"

dqp generate            # 7 days of landing files + ground truth
dqp run --fresh         # run all batches with the quality gate; writes reports/dq_scorecard.html
pytest                  # 70 tests
pytest -m fault_injection -v
```

Or with Docker: `make docker`.

Sample run output:

```
=== Batch 2026-11-04 ===
[WARN] FX rates delivered for every known currency: bad_rows=1
=== Batch 2026-11-05 ===
WARNING Schema drift in transactions: unexpected column 'device_id' (dropped)
=== Batch 2026-11-06 ===
[WARN] transaction volume within normal range: rows=786 trailing_mean=2238 deviation=-64.9% z=-70.7
DQ summary for 2026-11-07: 29 rules, 0 failed, 0 warnings
```

## Bugs the framework caught while I built it

- **Same-timestamp CDC events.** The `scd2_integrity` rule failed on the first run: the generator could insert *and*
  update a customer at the same timestamp, creating a zero-length version. Fixed upstream, and the transform now
  tie-breaks on operation type so it is robust to it anyway.
- **A freshness rule with no teeth.** Fault injection showed that deleting a whole day of gold data still passed,
  because the rule allowed 1 day of lag. Tightened to 0.
- **Non-deterministic aggregates.** The idempotency test found that parallel floating-point `SUM`s differed in the
  last bits between reruns. KPI aggregates are now rounded.

## Project layout

```
config/            contracts.yaml · settings.yaml · dq_rules/{bronze,silver,gold}.yaml
data_generator/    synthetic feeds + injected-defect ground truth
src/dqp/           pipeline · contracts · warehouse · report · cli
src/dqp/sql/       bronze/meta DDL, silver and gold transforms
src/dqp/quality/   checks · reconciliation · anomaly · runner
tests/             unit/ · integration/ · fault_injection/
docs/              ARCHITECTURE.md · INTERVIEW_GUIDE.md
```

## Moving to the cloud

The pipeline and checks only use the small `Warehouse` interface and close-to-ANSI SQL. See
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#running-on-a-cloud-warehouse) for how each piece maps to
BigQuery, Redshift / Glue and Azure Databricks / ADF.

## Roadmap

- [ ] Partition-level `MERGE` instead of full silver/gold rebuilds for very large volumes
- [ ] Aged-break tracking for settlement exceptions (T+1 / T+3 SLAs)
- [ ] BigQuery connector run against the free BigQuery sandbox
- [ ] PySpark version of the silver layer for Databricks

## Author

**Ayushi Saxena**, GitHub [@ayushisaxena19](https://github.com/ayushisaxena19)

## License

[MIT](LICENSE)
