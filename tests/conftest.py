"""
Shared fixtures.

The full 7-day pipeline runs ONCE per test session into a temp DuckDB file.
Tests that mutate data (idempotency, fault injection) get their own copy.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from data_generator.generate import EXPECTED, LANDING, generate
from dqp.config import Settings
from dqp.pipeline import run_range
from dqp.warehouse import DuckDBWarehouse


@pytest.fixture(scope="session")
def ground_truth() -> dict:
    generate(days=7, txns_per_day=1200, seed=7)
    return json.loads((EXPECTED / "injected_defects.json").read_text())


@pytest.fixture(scope="session")
def settings(tmp_path_factory) -> Settings:
    return Settings.load(
        landing_dir=LANDING,
        warehouse_path=tmp_path_factory.mktemp("wh") / "warehouse.duckdb",
        reports_dir=tmp_path_factory.mktemp("reports"),
    )


@pytest.fixture(scope="session")
def built_warehouse(ground_truth, settings) -> Path:
    wh = run_range(settings)
    wh.close()
    return settings.warehouse_path


@pytest.fixture(scope="session")
def wh(built_warehouse):
    con = DuckDBWarehouse(built_warehouse)
    yield con
    con.close()


@pytest.fixture
def wh_copy(built_warehouse, tmp_path, settings):
    """A private, writable copy of the fully built warehouse."""
    path = tmp_path / "copy.duckdb"
    shutil.copy(built_warehouse, path)
    con = DuckDBWarehouse(path)
    yield con, Settings.load(landing_dir=settings.landing_dir, warehouse_path=path, reports_dir=tmp_path)
    con.close()
