"""Unit tests for data contracts and the YAML rule runner."""

import pytest

from dqp.contracts import ContractViolation, load_contracts, validate_file
from dqp.quality.runner import _render, load_rules, run_rule
from dqp.warehouse import DuckDBWarehouse

pytestmark = pytest.mark.unit


@pytest.fixture
def contract():
    return load_contracts()["transactions"]


def _csv(tmp_path, header):
    f = tmp_path / "transactions.csv"
    f.write_text(",".join(header) + "\n")
    return f


def test_valid_file_has_no_drift(tmp_path, contract):
    assert not validate_file(contract, _csv(tmp_path, contract.column_names)).has_drift


def test_missing_required_column_rejects_batch(tmp_path, contract):
    cols = [c for c in contract.column_names if c != "amount"]
    with pytest.raises(ContractViolation, match="amount"):
        validate_file(contract, _csv(tmp_path, cols))


def test_extra_column_is_reported_as_drift(tmp_path, contract):
    r = validate_file(contract, _csv(tmp_path, [*contract.column_names, "device_id"]))
    assert r.added_columns == ["device_id"]


def test_missing_optional_column_is_drift_not_failure(tmp_path, contract):
    r = validate_file(contract, _csv(tmp_path, [c for c in contract.column_names if c != "channel"]))
    assert r.missing_optional == ["channel"]


def test_duplicate_header_rejected(tmp_path, contract):
    with pytest.raises(ContractViolation, match="duplicate"):
        validate_file(contract, _csv(tmp_path, [*contract.column_names, "txn_id"]))


def test_all_rule_packs_load_with_unique_names():
    rules = load_rules()
    assert len(rules) >= 25
    assert {r["layer"] for r in rules} == {"bronze", "silver", "gold"}


def test_placeholder_keeps_type():
    ctx = {"batch_date": "2026-11-01", "volume_tolerance_pct": 30}
    assert _render("{volume_tolerance_pct}", ctx) == 30
    assert _render("d = '{batch_date}'", ctx) == "d = '2026-11-01'"


def test_broken_rule_fails_loudly_instead_of_being_skipped():
    wh = DuckDBWarehouse()
    r = run_rule(wh, {"name": "bad", "check": "not_null", "table": "missing_table", "column": "x"}, {})
    assert not r.passed and "ERROR executing rule" in r.details


def test_unknown_check_type_raises():
    with pytest.raises(ValueError, match="Unknown check"):
        run_rule(DuckDBWarehouse(), {"name": "x", "check": "nope", "table": "t"}, {})
