"""
Integration tests: run all 7 daily batches, then compare what the pipeline
detected with the ground truth the generator recorded. Exact set equality,
not "at least one": a missed defect and a false positive are both failures.
"""

from collections import Counter

import pytest

pytestmark = pytest.mark.integration


def ids(wh, sql):
    return {r[0] for r in wh.query(sql)}


# ----------------------------------------------------------------------------- orchestration
def test_all_batches_succeeded(wh, ground_truth):
    rows = wh.query("SELECT CAST(batch_date AS VARCHAR), status FROM meta.batch_log ORDER BY 1")
    assert rows == [(b, "SUCCESS") for b in ground_truth["batches"]]


def test_file_level_reconciliation(wh):
    """Every row in every landed file is in bronze: no truncated loads."""
    assert wh.scalar("SELECT COUNT(*) FROM meta.ingestion_audit WHERE file_rows <> loaded_rows") == 0
    assert wh.scalar("SELECT COUNT(DISTINCT batch_date) FROM meta.ingestion_audit") == 7


# ----------------------------------------------------------------------------- silver
def test_quarantine_matches_injected_defects_exactly(wh, ground_truth):
    actual = dict(wh.query("SELECT txn_id, reject_reason FROM silver.quarantine_transactions"))
    assert actual == ground_truth["quarantine"]


def test_no_transaction_lost_or_double_counted(wh):
    events = wh.scalar("SELECT COUNT(DISTINCT txn_id) FROM bronze.transactions")
    loaded = wh.scalar("SELECT COUNT(*) FROM silver.transactions")
    quarantined = wh.scalar("SELECT COUNT(*) FROM silver.quarantine_transactions")
    assert events == loaded + quarantined
    assert ids(wh, "SELECT txn_id FROM silver.transactions").isdisjoint(
        ids(wh, "SELECT txn_id FROM silver.quarantine_transactions")
    )


def test_replayed_events_removed(wh, ground_truth):
    raw = wh.scalar("SELECT COUNT(*) FROM bronze.transactions")
    dedup = wh.scalar("SELECT COUNT(*) FROM silver.transaction_events")
    assert raw - dedup == len(ground_truth["duplicate_events"])


def test_latest_lifecycle_status_wins(wh):
    """A txn with AUTHORIZED -> CAPTURED -> REFUNDED events must end as REFUNDED."""
    bad = wh.scalar("""
        SELECT COUNT(*) FROM silver.transactions t
        WHERE t.status <> (SELECT e.status FROM silver.transaction_events e
                           WHERE e.txn_id = t.txn_id ORDER BY e.event_ts DESC,
                           CASE e.status WHEN 'REFUNDED' THEN 4 WHEN 'CAPTURED' THEN 3
                                         WHEN 'DECLINED' THEN 2 ELSE 1 END DESC LIMIT 1)
    """)
    assert bad == 0
    assert wh.scalar("SELECT COUNT(*) FROM silver.transactions WHERE status = 'REFUNDED' AND event_count = 3") > 0


# ----------------------------------------------------------------------------- SCD2
def test_scd2_version_count(wh, ground_truth):
    assert wh.scalar("SELECT COUNT(*) FROM silver.dim_customer") == ground_truth["scd2_versions"]


def test_deleted_customers_have_no_current_version(wh, ground_truth):
    deleted = set(ground_truth["deleted_customers"])
    current = ids(wh, "SELECT customer_id FROM silver.dim_customer WHERE is_current")
    assert deleted and deleted.isdisjoint(current)
    assert ids(wh, "SELECT DISTINCT customer_id FROM silver.dim_customer") >= deleted  # history kept


def test_updated_customers_have_history(wh, ground_truth):
    versions = dict(wh.query("SELECT customer_id, COUNT(*) FROM silver.dim_customer GROUP BY 1"))
    expected = Counter(ground_truth["scd2_updated_customers"])
    for cid, n_updates in expected.items():
        assert versions[cid] == 1 + n_updates, cid


def test_late_arrivals_use_customer_version_valid_at_txn_time(wh, ground_truth):
    late = ground_truth["late_arriving"]
    rows = wh.query_dicts(f"""
        SELECT f.txn_id, f.txn_ts, c.valid_from, c.valid_to, f.is_late_arrival
        FROM gold.fact_transactions f JOIN silver.dim_customer c USING (customer_sk)
        WHERE f.txn_id IN ({",".join(f"'{t}'" for t in late)})
    """)
    assert len(rows) == len(late)
    assert all(r["is_late_arrival"] and r["valid_from"] <= r["txn_ts"] < r["valid_to"] for r in rows)


# ----------------------------------------------------------------------------- gold / FX
def test_fx_fallback_used_only_for_the_missing_rate(wh, ground_truth):
    gap = ground_truth["fx_gap"]
    fallbacks = wh.query(
        "SELECT DISTINCT CAST(txn_date AS VARCHAR), currency, CAST(fx_rate_date AS VARCHAR) "
        "FROM gold.fact_transactions WHERE fx_rate_date <> txn_date"
    )
    assert len(fallbacks) == 1
    txn_date, ccy, rate_date = fallbacks[0]
    assert (txn_date, ccy) == (gap["date"], gap["currency"]) and rate_date < txn_date


def test_amount_usd_independently_recomputed(wh):
    total_fact = wh.scalar("SELECT SUM(amount_usd) FROM gold.fact_transactions")
    total_recalc = wh.scalar("""
        SELECT SUM(ROUND(CAST(t.amount AS DOUBLE) * (
            SELECT fx.rate_to_usd FROM silver.fx_rates fx
            WHERE fx.currency = t.currency AND fx.rate_date <= t.txn_date
            ORDER BY fx.rate_date DESC LIMIT 1), 2))
        FROM silver.transactions t
    """)
    assert abs(total_fact - total_recalc) < 0.01


# ----------------------------------------------------------------------------- settlement recon
@pytest.mark.parametrize("status", ["AMOUNT_MISMATCH", "MISSING_IN_SETTLEMENT", "MISSING_IN_LEDGER"])
def test_settlement_breaks_match_ground_truth(wh, ground_truth, status):
    actual = ids(wh, f"SELECT txn_id FROM gold.settlement_recon WHERE recon_status = '{status}'")
    assert actual == set(ground_truth["recon"][status])


def test_rounding_differences_within_tolerance_are_matched(wh, ground_truth):
    within = set(ground_truth["recon"]["WITHIN_TOLERANCE"])
    statuses = ids(
        wh,
        f"SELECT DISTINCT recon_status FROM gold.settlement_recon WHERE txn_id IN "
        f"({','.join(repr(t) for t in within)})",
    )
    assert statuses == {"MATCHED"}


def test_late_arrivals_are_matched_once_they_land(wh, ground_truth):
    late = ground_truth["late_arriving"]
    statuses = ids(
        wh,
        f"SELECT DISTINCT recon_status FROM gold.settlement_recon WHERE txn_id IN ({','.join(repr(t) for t in late)})",
    )
    assert statuses == {"MATCHED"}


# ----------------------------------------------------------------------------- monitoring signals
def test_volume_anomaly_flags_only_the_partial_file_day(wh, ground_truth):
    flagged = ids(
        wh,
        "SELECT CAST(batch_date AS VARCHAR) FROM meta.dq_results "
        "WHERE check_type = 'volume_anomaly' AND status <> 'PASS'",
    )
    assert flagged == set(ground_truth["volume_anomaly_dates"])


def test_schema_drift_logged(wh, ground_truth):
    drift = wh.query_dicts(
        "SELECT CAST(batch_date AS VARCHAR) AS batch_date, source, column_name AS column FROM meta.schema_drift_log"
    )
    assert drift == ground_truth["schema_drift"]


def test_every_batch_has_full_dq_results(wh):
    per_batch = wh.query("SELECT batch_date, COUNT(*) FROM meta.dq_results GROUP BY 1")
    assert len(per_batch) == 7 and len({n for _, n in per_batch}) == 1
    assert wh.scalar("SELECT COUNT(*) FROM meta.dq_results WHERE status = 'FAIL'") == 0
