"""Data contract validation and schema-drift detection at ingestion time."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .config import CONFIG_DIR


class ContractViolation(Exception):
    """Raised when a source file breaks its contract (e.g. a required column is missing)."""


@dataclass
class Contract:
    source: str
    file: str
    owner: str
    columns: dict[str, dict]
    optional_file: bool = False

    @property
    def column_names(self) -> list[str]:
        return list(self.columns)

    @property
    def required(self) -> set[str]:
        return {c for c, spec in self.columns.items() if spec.get("required", False)}


@dataclass
class ValidationResult:
    source: str
    file: Path
    header: list[str]
    added_columns: list[str] = field(default_factory=list)
    missing_optional: list[str] = field(default_factory=list)

    @property
    def has_drift(self) -> bool:
        return bool(self.added_columns or self.missing_optional)


def load_contracts(path: Path | None = None) -> dict[str, Contract]:
    raw = yaml.safe_load((path or CONFIG_DIR / "contracts.yaml").read_text())
    return {name: Contract(source=name, **spec) for name, spec in raw["sources"].items()}


def read_header(file: Path) -> list[str]:
    with file.open(newline="", encoding="utf-8") as fh:
        return [h.strip() for h in next(csv.reader(fh), [])]


def validate_file(contract: Contract, file: Path) -> ValidationResult:
    header = read_header(file)
    if not header:
        raise ContractViolation(f"{contract.source}: {file.name} is empty")
    if len(header) != len(set(header)):
        raise ContractViolation(f"{contract.source}: duplicate column names in {file.name}")
    missing_required = sorted(contract.required - set(header))
    if missing_required:
        raise ContractViolation(
            f"{contract.source}: required column(s) {missing_required} missing in {file.name} "
            f"(contract owner: {contract.owner})"
        )
    return ValidationResult(
        source=contract.source,
        file=file,
        header=header,
        added_columns=[c for c in header if c not in contract.columns],
        missing_optional=sorted(set(contract.columns) - set(header)),
    )
