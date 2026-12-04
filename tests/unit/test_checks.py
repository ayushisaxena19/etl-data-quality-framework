"""Unit tests: each check is run against a tiny table with KNOWN defects."""

import pytest

from dqp.quality import checks
from dqp.quality.anomaly import volume_anomaly
from dqp.quality.reconciliation import key_diff, partition_checksum
from dqp.warehouse import DuckDBWarehouse

pytestmark = pytest.mark.unit


@pytest.fixture
def wh():
    w = DuckDBWarehouse()
    w.execute("""
        CREATE TABLE t AS SELECT * FROM (VALUES
            (1, 'a@x.com', 10.0, 'NEW',  DATE '2026-01-01'),
            (2, NULL,      -5.0, 'NEW',  DATE '2026-01-01'),
            (2, 'bad',     20.0, 'ODD',  DATE '2026-01-02'),
            (3, 'c@y.org', 30.0, 'DONE', DATE '2026-01-02')
        ) v(id, email, amount, status, d)
    """)
    w.execute("CREATE TABLE parent AS SELECT * FROM (VALUES (1), (3)) v(id)")
    yield w
    w.close()


def test_not_null(wh):
    r = checks.not_null(wh, "t", "email")
    assert (r.passed, r.failed_rows, r.total_rows) == (False, 1, 4)


def test_unique_counts_extra_rows(wh):
    r = checks.unique(wh, "t", "id")
    assert not r.passed and r.failed_rows == 1


def test_unique_composite_key(wh):
    assert checks.unique(wh, "t", ["id", "amount"]).passed


def test_accepted_values(wh):
    assert checks.accepted_values(wh, "t", "status", ["NEW", "DONE"]).failed_rows == 1


def test_value_range(wh):
    assert checks.value_range(wh, "t", "amount", min_value=0).failed_rows == 1
    assert checks.value_range(wh, "t", "amount", min_value=-10, max_value=100).passed


def test_regex_ignores_nulls(wh):
    assert checks.regex_match(wh, "t", "email", "[a-z]+@[a-z]+[.][a-z]+").failed_rows == 1


def test_expression_treats_null_as_failure(wh):
    assert checks.expression(wh, "t", "email LIKE '%@%'").failed_rows == 2


def test_where_filter_and_tolerance(wh):
    r = checks.not_null(wh, "t", "email", where="d = DATE '2026-01-01'", max_failure_pct=50)
    assert r.passed and r.total_rows == 2 and r.failure_pct == 50.0


def test_referential_integrity(wh):
    assert checks.referential_integrity(wh, "t", "id", "parent", "id").failed_rows == 2


def test_scd2_detects_overlap_gap_and_multiple_current(wh):
    wh.execute("""
        CREATE TABLE dim AS SELECT * FROM (VALUES
            (1, TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-05', FALSE),
            (1, TIMESTAMP '2026-01-04', TIMESTAMP '9999-12-31', TRUE),   -- overlaps previous
            (2, TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-02', TRUE),   -- current but not last
            (2, TIMESTAMP '2026-01-03', TIMESTAMP '9999-12-31', TRUE)    -- gap + 2 current
        ) v(customer_id, valid_from, valid_to, is_current)
    """)
    r = checks.scd2_integrity(wh, "dim", "customer_id")
    assert not r.passed
    assert "overlaps=1" in r.details and "gaps=1" in r.details and "multi_current=1" in r.details


def test_scd2_clean_history_passes(wh):
    wh.execute("""
        CREATE TABLE dim2 AS SELECT * FROM (VALUES
            (1, TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-05', FALSE),
            (1, TIMESTAMP '2026-01-05', TIMESTAMP '9999-12-31', TRUE)
        ) v(customer_id, valid_from, valid_to, is_current)
    """)
    assert checks.scd2_integrity(wh, "dim2", "customer_id").passed


def test_schema_match(wh):
    ok = checks.schema_match(wh, "main.parent", {"id": "INTEGER"})
    bad = checks.schema_match(wh, "main.parent", {"id": "VARCHAR", "name": "VARCHAR"})
    assert ok.passed and not bad.passed and bad.failed_rows == 2


def test_partition_checksum_pinpoints_broken_partition(wh):
    wh.execute("CREATE TABLE t2 AS SELECT * FROM t")
    wh.execute("UPDATE t2 SET amount = 31.0 WHERE id = 3")  # silent change on 2026-01-02 only
    r = partition_checksum(wh, "t2", "SELECT * FROM t", "SELECT * FROM t2", "d", ["id"], "amount")
    assert not r.passed and "2026-01-02" in r.details and "2026-01-01" not in r.details


def test_partition_checksum_is_order_independent(wh):
    r = partition_checksum(
        wh, "t", "SELECT * FROM t ORDER BY id", "SELECT * FROM t ORDER BY id DESC", "d", ["id"], "amount"
    )
    assert r.passed


def test_key_diff(wh):
    assert key_diff(wh, "SELECT id FROM t", "SELECT id FROM parent") == {
        "missing_in_target": [2],
        "extra_in_target": [],
    }


@pytest.mark.parametrize("today_rows, expected_pass", [(1000, True), (1250, True), (400, False), (1800, False)])
def test_volume_anomaly(wh, today_rows, expected_pass):
    wh.execute("CREATE TABLE vol (b DATE)")
    for day, n in [("2026-01-01", 1000), ("2026-01-02", 980), ("2026-01-03", 1020), ("2026-01-04", today_rows)]:
        wh.execute(f"INSERT INTO vol SELECT DATE '{day}' FROM range({n})")
    r = volume_anomaly(wh, "vol", "b", "2026-01-04", min_history=3, tolerance_pct=30)
    assert r.passed is expected_pass


def test_volume_anomaly_skips_without_history(wh):
    wh.execute("CREATE TABLE vol2 AS SELECT DATE '2026-01-01' AS b FROM range(5)")
    r = volume_anomaly(wh, "vol2", "b", "2026-01-01", min_history=3)
    assert r.passed and "skipped" in r.details
