"""Settings loader. Values come from config/settings.yaml and can be overridden by env vars."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = ROOT / "config"


@dataclass(frozen=True)
class Settings:
    landing_dir: Path
    warehouse_path: Path
    reports_dir: Path
    allow_batch_gaps: bool
    fail_on_dq_error: bool
    amount_tolerance: float
    volume_min_history: int
    volume_tolerance_pct: float

    @classmethod
    def load(cls, path: Path | None = None, **overrides) -> Settings:
        raw = yaml.safe_load((path or CONFIG_DIR / "settings.yaml").read_text())
        values = {
            "landing_dir": ROOT / os.getenv("DQP_LANDING_DIR", raw["paths"]["landing"]),
            "warehouse_path": ROOT / os.getenv("DQP_WAREHOUSE", raw["paths"]["warehouse"]),
            "reports_dir": ROOT / os.getenv("DQP_REPORTS_DIR", raw["paths"]["reports"]),
            "allow_batch_gaps": raw["pipeline"]["allow_batch_gaps"],
            "fail_on_dq_error": raw["pipeline"]["fail_on_dq_error"],
            "amount_tolerance": raw["reconciliation"]["amount_tolerance"],
            "volume_min_history": raw["anomaly"]["volume_min_history"],
            "volume_tolerance_pct": raw["anomaly"]["volume_tolerance_pct"],
        }
        values.update(overrides)
        return cls(**values)
