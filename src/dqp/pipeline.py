"""
Batch orchestrator for the payments lakehouse.

    landing/<date>/*.csv --ingest--> bronze (append per batch, replace on rerun)
                         --silver--> typed, de-duplicated, validated, SCD2, quarantine
                         --gold-->   point-in-time fact, KPIs, settlement reconciliation
                         --DQ-->     rules + anomaly checks, results persisted to meta.dq_results

Design choices
  * Bronze is the replayable source of truth: a batch rerun deletes and reloads only
    that batch, so reruns are idempotent.
  * Silver and gold are deterministic rebuilds from bronze. That keeps late-arriving
    data, CDC replays and backfills correct without complex incremental merge logic.
    (At large scale you would switch to partition-level MERGE; the tests stay the same.)
  * Watermark control: a batch can't run if the previous batch never succeeded.
"""

from __future__ import annotations

import logging
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

from .config import Settings
from .contracts import Contract, ContractViolation, load_contracts, validate_file
from .quality.runner import DataQualityGateError, run_quality_suite
from .warehouse import DuckDBWarehouse, Warehouse

log = logging.getLogger("dqp.pipeline")
SQL_DIR = Path(__file__).parent / "sql"


class BatchGapError(Exception):
    """Raised when a batch is run before its predecessor succeeded."""


def _sql(name: str, **params) -> str:
    text = (SQL_DIR / name).read_text(encoding="utf-8")
    return text.format(**params) if params else text


def init_warehouse(wh: Warehouse, contracts: dict[str, Contract]) -> None:
    wh.execute(_sql("00_meta.sql"))
    for c in contracts.values():
        cols = ", ".join(f'"{col}" VARCHAR' for col in c.column_names)
        wh.execute(
            f"CREATE TABLE IF NOT EXISTS bronze.{c.source} ("
            f"{cols}, _batch_date DATE, _source_file VARCHAR, _run_id VARCHAR, _ingested_at TIMESTAMP)"
        )


# --------------------------------------------------------------------------- ingestion
def ingest_batch(wh: Warehouse, contracts: dict[str, Contract], landing: Path, batch: date, run_id: str) -> None:
    folder = landing / batch.isoformat()
    if not folder.is_dir():
        raise FileNotFoundError(f"No landing folder for batch {batch}: {folder}")

    for c in contracts.values():
        file = folder / c.file
        if not file.exists():
            if c.optional_file:
                continue
            raise ContractViolation(f"{c.source}: expected file {c.file} not delivered for {batch}")

        result = validate_file(c, file)
        wh.execute("DELETE FROM meta.schema_drift_log WHERE batch_date = ? AND source = ?", [batch, c.source])
        for col in result.added_columns:
            log.warning("Schema drift in %s: unexpected column '%s' (dropped)", c.source, col)
            wh.execute(
                "INSERT INTO meta.schema_drift_log VALUES (?, ?, 'ADDED_COLUMN', ?, now())", [batch, c.source, col]
            )
        for col in result.missing_optional:
            wh.execute(
                "INSERT INTO meta.schema_drift_log VALUES (?, ?, 'MISSING_OPTIONAL_COLUMN', ?, now())",
                [batch, c.source, col],
            )

        select_cols = ", ".join(f'"{col}"' if col in result.header else f'NULL AS "{col}"' for col in c.column_names)
        path = file.as_posix()
        wh.execute(f"DELETE FROM bronze.{c.source} WHERE _batch_date = ?", [batch])
        wh.execute(
            f"INSERT INTO bronze.{c.source} SELECT {select_cols}, ?, ?, ?, now() "
            f"FROM read_csv('{path}', header = true, all_varchar = true)",
            [batch, c.file, run_id],
        )
        file_rows = sum(1 for _ in file.open(encoding="utf-8")) - 1
        loaded = wh.scalar(f"SELECT COUNT(*) FROM bronze.{c.source} WHERE _batch_date = ?", [batch])
        wh.execute("DELETE FROM meta.ingestion_audit WHERE batch_date = ? AND source = ?", [batch, c.source])
        wh.execute(
            "INSERT INTO meta.ingestion_audit VALUES (?, ?, ?, ?, ?, ?, now())",
            [batch, c.source, c.file, file_rows, loaded, run_id],
        )
        log.info("Ingested %-14s %6d rows", c.source, loaded)


def build_silver_and_gold(wh: Warehouse, settings: Settings) -> None:
    for name in sorted(p.name for p in SQL_DIR.glob("1*.sql")):
        log.info("Running %s", name)
        wh.execute(_sql(name))
    log.info("Running 20_gold.sql")
    wh.execute(_sql("20_gold.sql", amount_tolerance=settings.amount_tolerance))


# --------------------------------------------------------------------------- orchestration
def _check_watermark(wh: Warehouse, batch: date, allow_gaps: bool) -> None:
    last_ok = wh.scalar("SELECT MAX(batch_date) FROM meta.batch_log WHERE status = 'SUCCESS'")
    if last_ok is None or batch <= last_ok + timedelta(days=1) or allow_gaps:
        if last_ok is not None and batch <= last_ok:
            log.info("Batch %s already processed: re-running (idempotent reprocess)", batch)
        return
    raise BatchGapError(f"Cannot run {batch}: last successful batch is {last_ok}. Run the missing dates first.")


def run_batch(wh: Warehouse, settings: Settings, batch: date, contracts: dict[str, Contract] | None = None) -> str:
    contracts = contracts or load_contracts()
    init_warehouse(wh, contracts)
    _check_watermark(wh, batch, settings.allow_batch_gaps)

    run_id = f"{batch:%Y%m%d}-{uuid.uuid4().hex[:8]}"
    wh.execute("DELETE FROM meta.batch_log WHERE batch_date = ?", [batch])
    wh.execute("INSERT INTO meta.batch_log VALUES (?, 'RUNNING', ?, now(), NULL, NULL)", [batch, run_id])
    log.info("=== Batch %s (run %s) ===", batch, run_id)
    try:
        ingest_batch(wh, contracts, settings.landing_dir, batch, run_id)
        build_silver_and_gold(wh, settings)
        run_quality_suite(wh, settings, batch, run_id)
    except DataQualityGateError as exc:
        _finish(wh, batch, "FAILED_DQ", str(exc))
        raise
    except Exception as exc:
        _finish(wh, batch, "FAILED", f"{type(exc).__name__}: {exc}")
        raise
    _finish(wh, batch, "SUCCESS", None)
    return run_id


def _finish(wh: Warehouse, batch: date, status: str, error: str | None) -> None:
    wh.execute(
        "UPDATE meta.batch_log SET status = ?, finished_at = ?, error_message = ? WHERE batch_date = ?",
        [status, datetime.now(), error, batch],
    )


def available_batches(landing: Path) -> list[date]:
    return sorted(date.fromisoformat(p.name) for p in landing.iterdir() if p.is_dir())


def run_range(settings: Settings, start: date | None = None, end: date | None = None) -> DuckDBWarehouse:
    wh = DuckDBWarehouse(settings.warehouse_path)
    for batch in available_batches(settings.landing_dir):
        if (start and batch < start) or (end and batch > end):
            continue
        run_batch(wh, settings, batch)
    return wh
