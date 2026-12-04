"""
Warehouse abstraction.

Everything (pipeline + DQ engine) talks to the database through this small
interface, so the same code can target DuckDB locally and a cloud warehouse in
production. See docs/ARCHITECTURE.md for the BigQuery / Redshift / Databricks mapping.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import duckdb


class Warehouse(ABC):
    @abstractmethod
    def execute(self, sql: str, params: list | None = None) -> None: ...

    @abstractmethod
    def query(self, sql: str, params: list | None = None) -> list[tuple[Any, ...]]: ...

    @abstractmethod
    def query_dicts(self, sql: str, params: list | None = None) -> list[dict[str, Any]]: ...

    def scalar(self, sql: str, params: list | None = None) -> Any:
        rows = self.query(sql, params)
        return rows[0][0] if rows else None

    def table_exists(self, fq_name: str) -> bool:
        schema, table = fq_name.split(".")
        return bool(
            self.scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                [schema, table],
            )
        )


class DuckDBWarehouse(Warehouse):
    def __init__(self, path: str | Path = ":memory:"):
        self.path = str(path)
        self.con = duckdb.connect(self.path)

    def execute(self, sql: str, params: list | None = None) -> None:
        self.con.execute(sql, params or [])

    def query(self, sql: str, params: list | None = None) -> list[tuple[Any, ...]]:
        return self.con.execute(sql, params or []).fetchall()

    def query_dicts(self, sql: str, params: list | None = None) -> list[dict[str, Any]]:
        cur = self.con.execute(sql, params or [])
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def close(self) -> None:
        self.con.close()
