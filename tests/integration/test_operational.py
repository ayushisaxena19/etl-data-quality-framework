"""Operational guarantees: idempotent reruns, watermark control, quality gate, reporting."""

from datetime import date

import pytest

from dqp.pipeline import BatchGapError, run_batch
from dqp.quality.runner import DataQualityGateError
from dqp.report import write_reports

pytestmark = pytest.mark.integration

TABLES = [
    "silver.dim_customer",
    "silver.transactions",
    "silver.quarantine_transactions",
    "gold.fact_transactions",
    "gold.agg_daily_merchant",
    "gold.settlement_recon",
]


def fingerprint(wh):
    """Row count + order-independent hash of every row, per table."""
    return {t: wh.query(f"SELECT COUNT(*), BIT_XOR(hash(x)) FROM {t} x")[0] for t in TABLES}


def test_rerunning_a_past_batch_is_idempotent(wh_copy):
    wh, settings = wh_copy
    before = fingerprint(wh)
    run_batch(wh, settings, date(2026, 11, 3))
    assert fingerprint(wh) == before
    assert wh.scalar("SELECT COUNT(*) FROM bronze.transactions WHERE _batch_date = DATE '2026-11-03'") > 0


def test_running_same_batch_twice_does_not_duplicate_bronze(wh_copy):
    wh, settings = wh_copy
    before = wh.scalar("SELECT COUNT(*) FROM bronze.transactions")
    run_batch(wh, settings, date(2026, 11, 7))
    run_batch(wh, settings, date(2026, 11, 7))
    assert wh.scalar("SELECT COUNT(*) FROM bronze.transactions") == before


def test_watermark_blocks_skipped_batches(wh_copy, tmp_path):
    wh, settings = wh_copy
    (settings.landing_dir / "2026-11-09").mkdir(exist_ok=True)
    try:
        with pytest.raises(BatchGapError, match="2026-11-07"):
            run_batch(wh, settings, date(2026, 11, 9))
    finally:
        (settings.landing_dir / "2026-11-09").rmdir()


def test_quality_gate_marks_batch_failed(wh_copy, monkeypatch):
    wh, settings = wh_copy
    import dqp.pipeline as pipeline

    def corrupt_then_check(w, s, batch, run_id, rules=None):
        w.execute("UPDATE gold.fact_transactions SET amount_usd = amount_usd * 2 WHERE txn_date = DATE '2026-11-07'")
        from dqp.quality.runner import run_quality_suite

        return run_quality_suite(w, s, batch, run_id)

    monkeypatch.setattr(pipeline, "run_quality_suite", corrupt_then_check)
    with pytest.raises(DataQualityGateError, match="amount_usd equals amount times fx_rate"):
        run_batch(wh, settings, date(2026, 11, 7))
    assert wh.scalar("SELECT status FROM meta.batch_log WHERE batch_date = DATE '2026-11-07'") == "FAILED_DQ"


def test_reports_are_generated(wh_copy):
    wh, settings = wh_copy
    html, md = write_reports(wh, settings.reports_dir)
    text = html.read_text()
    assert "Payments Data Quality Scorecard" in text and "MISSING_IN_LEDGER" in text
    assert "| completeness |" in md.read_text()
