"""
Fault injection ("mutation testing for data").

Passing tests only prove something if they FAIL when the data is wrong. Each case
below corrupts a copy of a healthy warehouse in one specific, realistic way and
asserts that the named DQ rule (and only rules we expect) turns red.
"""

from datetime import date

import pytest

from dqp.quality.runner import context, load_rules, run_rule

pytestmark = pytest.mark.fault_injection

FAULTS = [
    pytest.param(
        "INSERT INTO gold.fact_transactions SELECT * FROM gold.fact_transactions LIMIT 3",
        "fact unique on txn_id",
        id="duplicate-fact-rows",
    ),
    pytest.param(
        "DELETE FROM gold.fact_transactions WHERE txn_id IN "
        "(SELECT txn_id FROM gold.fact_transactions WHERE txn_date = DATE '2026-11-03' LIMIT 5)",
        "silver to gold partition checksum by txn_date",
        id="rows-dropped-in-one-partition",
    ),
    pytest.param(
        "UPDATE gold.fact_transactions SET amount = amount + 0.01 WHERE txn_id = "
        "(SELECT MIN(txn_id) FROM gold.fact_transactions)",
        "silver to gold partition checksum by txn_date",
        id="single-cent-change",
    ),
    pytest.param(
        "UPDATE gold.fact_transactions SET fx_rate = fx_rate * 1.1 WHERE currency = 'EUR'",
        "amount_usd equals amount times fx_rate",
        id="wrong-fx-rate",
    ),
    pytest.param(
        "UPDATE gold.fact_transactions SET fx_rate_date = txn_date + 1 WHERE currency = 'GBP'",
        "FX rate never taken from the future",
        id="fx-lookahead-bias",
    ),
    pytest.param(
        "UPDATE gold.fact_transactions SET risk_tier_at_txn = 'HIGH' WHERE risk_tier_at_txn = 'LOW' "
        "AND txn_id IN (SELECT txn_id FROM gold.fact_transactions LIMIT 10)",
        "point-in-time customer attributes are correct",
        id="scd2-lookup-uses-wrong-version",
    ),
    pytest.param(
        "UPDATE gold.fact_transactions SET customer_sk = 'deadbeef' WHERE txn_id = "
        "(SELECT MIN(txn_id) FROM gold.fact_transactions)",
        "fact customer_sk exists in dimension",
        id="orphan-surrogate-key",
    ),
    pytest.param(
        "UPDATE silver.dim_customer SET valid_to = valid_to + INTERVAL 1 DAY "
        "WHERE NOT is_current AND customer_id = "
        "(SELECT MIN(customer_id) FROM silver.dim_customer WHERE NOT is_current)",
        "customer SCD2 history is consistent",
        id="scd2-overlapping-versions",
    ),
    pytest.param(
        "UPDATE silver.dim_customer SET is_current = TRUE WHERE NOT is_current",
        "customer SCD2 history is consistent",
        id="scd2-multiple-current",
    ),
    pytest.param(
        "DELETE FROM silver.quarantine_transactions WHERE reject_reason = 'UNKNOWN_CUSTOMER'",
        "every transaction is either loaded or quarantined",
        id="quarantined-rows-lost",
    ),
    pytest.param(
        "UPDATE gold.agg_daily_merchant SET captured_usd = captured_usd + 1 WHERE merchant_id = 'M0001'",
        "merchant KPIs reconcile to fact",
        id="kpi-drift",
    ),
    pytest.param(
        "UPDATE gold.settlement_recon SET recon_status = 'CURRENCY_MISMATCH' WHERE txn_id = "
        "(SELECT MIN(txn_id) FROM gold.settlement_recon)",
        "no currency mismatches with card network",
        id="currency-mismatch",
    ),
    pytest.param(
        "ALTER TABLE gold.fact_transactions DROP COLUMN mcc",
        "fact schema matches the published contract",
        id="breaking-schema-change",
    ),
    pytest.param(
        "DELETE FROM gold.fact_transactions WHERE txn_date = DATE '2026-11-07'",
        "gold data is fresh for the batch",
        id="stale-gold",
    ),
    pytest.param(
        "UPDATE meta.ingestion_audit SET loaded_rows = loaded_rows - 1 "
        "WHERE batch_date = DATE '2026-11-07' AND source = 'transactions'",
        "file rows equal loaded rows (all sources)",
        id="truncated-file-load",
    ),
]


@pytest.fixture(scope="module")
def rules():
    return {r["name"]: r for r in load_rules()}


@pytest.mark.parametrize("fault_sql, expected_rule", FAULTS)
def test_fault_is_detected(wh_copy, rules, fault_sql, expected_rule):
    wh, settings = wh_copy
    ctx = context(settings, date(2026, 11, 7))
    assert run_rule(wh, rules[expected_rule], ctx).passed, "rule must pass on healthy data first"

    wh.execute(fault_sql)

    result = run_rule(wh, rules[expected_rule], ctx)
    assert not result.passed, f"fault not detected by '{expected_rule}': {result.details}"


def test_every_error_rule_is_covered_by_a_fault_or_documented(rules):
    """Keeps the fault catalogue honest as new rules are added."""
    covered = {p.values[1] for p in FAULTS}
    not_covered_by_design = {  # covered by unit tests / integration tests instead
        "silver transactions unique on txn_id",
        "customer surrogate key unique",
        "risk tier values are valid",
        "FX rates positive",
        "one FX rate per day and currency",
        "transaction status values are known",
        "CDC operation codes are known",
        "quarantine rate for batch below 5 percent",
        "fact keys and conversions populated",
    }
    errors = {n for n, r in rules.items() if r.get("severity", "error") == "error"}
    assert errors - covered - not_covered_by_design == set()
