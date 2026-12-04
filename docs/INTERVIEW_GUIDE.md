# Interview Guide

How to walk an interviewer through this project, and the questions it prepares you for.
Practise saying the answers out loud. Every answer should point to a file you can open.

## 2-minute walkthrough

1. **Problem:** five daily payment feeds from five teams, each with its own failure modes. Finance needs trusted
   gold tables, and operations needs settlement breaks every morning.
2. **Pipeline:** bronze → silver → gold in SQL, with contracts at ingestion, SCD2 customers from CDC, point-in-time
   joins, FX with fallback, and settlement reconciliation.
3. **Quality:** 29 YAML rules across three layers, 15 check types, all pushed down as SQL. Error vs warning
   severity gates the batch. Results are stored and trended.
4. **Proof:** ground-truth tests assert exact equality with injected defects; 15 fault-injection cases prove the rules
   catch real corruption; idempotency is tested with table fingerprints.
5. **Story:** the bugs the framework caught while I built it (see the README).

## Questions and where the answer lives

| Question | Short answer | Where |
|---|---|---|
| How do you reconcile 500M rows? | Per-partition fingerprints (count, sum, XOR of row hashes) computed in the warehouse; drill into keys only for mismatched partitions | `quality/reconciliation.py` |
| How do you test SCD2? | Overlaps, gaps, more than one current row, inverted windows, version count = number of CDC changes, deleted keys have no current row | `checks.scd2_integrity`, integration tests |
| Late-arriving data? | Keep `first_batch_date` vs `txn_date`; point-in-time joins use event time, not load time; test that late rows match the right SCD2 version | `12_silver_transactions.sql`, `test_late_arrivals_*` |
| What if an FX rate is missing? | ASOF fallback to the last rate, a warning rule on completeness, an age limit of 3 days, and an error if a rate comes from the future | `20_gold.sql`, `gold.yaml` |
| How do you know your tests work? | Fault injection: corrupt the data on purpose and assert the rule fails; a guard test requires every error rule to have a fault case | `tests/fault_injection/` |
| Is the pipeline idempotent? | Bronze delete + reload per batch; deterministic rebuilds; tested by fingerprinting every table before and after a rerun | `test_operational.py` |
| What blocks a release? | Error-level rules mark the batch `FAILED_DQ` and fail CI; warnings go to the scorecard and the ops queue | `runner.py`, `ARCHITECTURE.md` |
| Schema changes upstream? | Contract: missing required column means the batch is rejected; extra column is logged as drift and dropped; `schema_match` protects the published gold schema | `contracts.py`, `gold.yaml` |
| A partial file arrives and passes every rule. Now what? | Volume anomaly check against a trailing mean | `quality/anomaly.py` |
| Why not Great Expectations? | Same ideas (expectations, checkpoints, data docs). I built it to understand the internals; in a team I'd evaluate GE, Soda or dbt tests | n/a |
| How would this run on Azure / AWS / GCP? | Mapping table | `ARCHITECTURE.md` |

## Practice exercises (do these before interviews)

1. Add a rule: refunded amount per merchant per day never exceeds captured amount. Add a fault case for it.
2. Add `CURRENCY_MISMATCH` to the generator and to the ground truth, then make the test pass.
3. Implement aged settlement breaks: `MISSING_IN_LEDGER` only after 1 day, `PENDING` before that.
4. Change silver transactions to a partition-level `MERGE` and keep all 70 tests green.
5. Run `dqp generate --days 30 --txns-per-day 50000` and time the pipeline. Where is the bottleneck?
