"""
Rule runner: loads YAML rule packs, executes them, persists every result to
meta.dq_results (so quality can be trended over time), and enforces the quality gate.
"""

from __future__ import annotations

import inspect
import logging
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from ..config import CONFIG_DIR, Settings
from ..warehouse import Warehouse
from . import anomaly, reconciliation  # noqa: F401  (registers their checks)
from .checks import CHECKS, CheckResult

log = logging.getLogger("dqp.quality")
RULES_DIR = CONFIG_DIR / "dq_rules"
LAYER_ORDER = {"bronze": 0, "silver": 1, "gold": 2}
_PLACEHOLDER = re.compile(r"^\{(\w+)\}$")


class DataQualityGateError(Exception):
    """Raised when at least one error-severity rule fails."""


def load_rules(rules_dir: Path = RULES_DIR) -> list[dict[str, Any]]:
    rules = []
    files = sorted(rules_dir.glob("*.yaml"), key=lambda p: LAYER_ORDER.get(p.stem, 99))
    for f in files:
        pack = yaml.safe_load(f.read_text())
        for r in pack["rules"]:
            rules.append({"layer": pack["layer"], **r})
    names = [r["name"] for r in rules]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        raise ValueError(f"Duplicate rule names: {dupes}")
    return rules


def _render(value: Any, ctx: dict[str, Any]) -> Any:
    """Substitute {placeholders}. A value that is only a placeholder keeps the context value's type."""
    if isinstance(value, str):
        m = _PLACEHOLDER.match(value.strip())
        if m and m.group(1) in ctx:
            return ctx[m.group(1)]
        return value.format(**ctx) if "{" in value else value
    if isinstance(value, list):
        return [_render(v, ctx) for v in value]
    if isinstance(value, dict):
        return {k: _render(v, ctx) for k, v in value.items()}
    return value


def run_rule(wh: Warehouse, rule: dict[str, Any], ctx: dict[str, Any]) -> CheckResult:
    rule = _render(dict(rule), ctx)
    layer = rule.pop("layer", "")
    severity = rule.pop("severity", "error")
    dimension = rule.pop("dimension", "validity")
    rule.pop("description", None)
    check = rule.pop("check")
    if check not in CHECKS:
        raise ValueError(f"Unknown check '{check}'. Available: {sorted(CHECKS)}")
    fn = CHECKS[check]
    if "batch_date" in inspect.signature(fn).parameters and "batch_date" not in rule:
        rule["batch_date"] = ctx["batch_date"]
    try:
        result = fn(wh, **rule)
    except Exception as exc:  # a broken rule must be visible, never silently skipped
        result = CheckResult(
            rule.get("name", check), check, rule.get("table", "-"), False, 1, 0, f"ERROR executing rule: {exc}"
        )
    result.severity, result.dimension, result.layer = severity, dimension, layer
    return result


def context(settings: Settings, batch: date) -> dict[str, Any]:
    return {
        "batch_date": batch.isoformat(),
        "amount_tolerance": settings.amount_tolerance,
        "volume_tolerance_pct": settings.volume_tolerance_pct,
        "volume_min_history": settings.volume_min_history,
    }


def run_quality_suite(
    wh: Warehouse, settings: Settings, batch: date, run_id: str, rules: list[dict] | None = None
) -> list[CheckResult]:
    ctx = context(settings, batch)
    results = [run_rule(wh, r, ctx) for r in (rules or load_rules())]
    persist(wh, results, run_id, batch)
    for r in results:
        (log.info if r.passed else log.warning)("%s", r)
    errors = [r for r in results if r.status == "FAIL"]
    log.info(
        "DQ summary for %s: %d rules, %d failed, %d warnings",
        batch,
        len(results),
        len(errors),
        sum(r.status == "WARN" for r in results),
    )
    if errors and settings.fail_on_dq_error:
        raise DataQualityGateError(f"{len(errors)} DQ rule(s) failed: " + "; ".join(r.name for r in errors))
    return results


def persist(wh: Warehouse, results: list[CheckResult], run_id: str, batch: date) -> None:
    now = datetime.now()
    for r in results:
        wh.execute(
            "INSERT INTO meta.dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                run_id,
                batch,
                r.layer,
                r.name,
                r.check_type,
                r.dimension,
                r.table,
                r.severity,
                r.status,
                r.failed_rows,
                r.total_rows,
                r.failure_pct,
                r.details,
                now,
            ],
        )
