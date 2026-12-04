"""
Reusable check library.

Core pattern: every check is SQL that COUNTS BAD ROWS and TOTAL ROWS. The database
does the work (no data pulled into Python), so the same checks scale from this demo
to billions of rows on BigQuery / Redshift / Databricks.

Every check supports:
  where            optional filter, e.g. "batch_date = '{batch_date}'" (incremental checks)
  max_failure_pct  tolerance: pass if bad_rows / total_rows * 100 <= this value (default 0)
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from ..warehouse import Warehouse


@dataclass
class CheckResult:
    name: str
    check_type: str
    table: str
    passed: bool
    failed_rows: int = 0
    total_rows: int = 0
    details: str = ""
    severity: str = "error"
    dimension: str = "validity"
    layer: str = ""
    sql: str = field(default="", repr=False)

    @property
    def status(self) -> str:
        if self.passed:
            return "PASS"
        return "WARN" if self.severity == "warning" else "FAIL"

    @property
    def failure_pct(self) -> float:
        return round(100.0 * self.failed_rows / self.total_rows, 4) if self.total_rows else 0.0

    def __str__(self) -> str:
        return f"[{self.status}] {self.name}: {self.details}"


CHECKS: dict[str, Callable[..., CheckResult]] = {}


def register(name: str):
    def deco(fn):
        CHECKS[name] = fn
        return fn

    return deco


def _where(where: str | None, extra: str | None = None) -> str:
    parts = [p for p in (where, extra) if p]
    return " WHERE " + " AND ".join(f"({p})" for p in parts) if parts else ""


def _bad_rows_check(
    wh: Warehouse,
    check_type: str,
    table: str,
    bad_condition: str,
    name: str | None = None,
    where: str | None = None,
    max_failure_pct: float = 0.0,
    **_,
) -> CheckResult:
    sql = f"SELECT COUNT(*) FILTER (WHERE {bad_condition}), COUNT(*) FROM {table}{_where(where)}"
    bad, total = wh.query(sql)[0]
    pct = 100.0 * bad / total if total else 0.0
    return CheckResult(
        name=name or f"{check_type} on {table}",
        check_type=check_type,
        table=table,
        passed=pct <= max_failure_pct,
        failed_rows=bad,
        total_rows=total,
        details=f"bad_rows={bad}/{total} ({pct:.2f}%, allowed {max_failure_pct}%)",
        sql=sql,
    )


# ------------------------------------------------------------------ column-level checks
@register("not_null")
def not_null(wh, table, column, **kw):
    return _bad_rows_check(wh, "not_null", table, f"{column} IS NULL", **kw)


@register("accepted_values")
def accepted_values(wh, table, column, values, **kw):
    in_list = ", ".join(f"'{v}'" for v in values)
    return _bad_rows_check(wh, "accepted_values", table, f"{column} IS NULL OR {column} NOT IN ({in_list})", **kw)


@register("value_range")
def value_range(wh, table, column, min_value=None, max_value=None, **kw):
    conds = [f"{column} IS NULL"]
    if min_value is not None:
        conds.append(f"{column} < {min_value}")
    if max_value is not None:
        conds.append(f"{column} > {max_value}")
    return _bad_rows_check(wh, "value_range", table, " OR ".join(conds), **kw)


@register("regex_match")
def regex_match(wh, table, column, pattern, **kw):
    return _bad_rows_check(
        wh, "regex_match", table, f"{column} IS NOT NULL AND NOT regexp_full_match({column}, '{pattern}')", **kw
    )


@register("expression")
def expression(wh, table, expression, **kw):
    """Business rule that must hold for every row, e.g. 'net_amount <= gross_amount'."""
    return _bad_rows_check(wh, "expression", table, f"NOT COALESCE(({expression}), FALSE)", **kw)


# ------------------------------------------------------------------ table-level checks
@register("unique")
def unique(wh, table, columns, name=None, where=None, max_failure_pct=0.0, **_):
    cols = ", ".join([columns] if isinstance(columns, str) else columns)
    sql = (
        f"SELECT COALESCE(SUM(cnt) FILTER (WHERE cnt > 1) - COUNT(*) FILTER (WHERE cnt > 1), 0), "
        f"COALESCE(SUM(cnt), 0) FROM (SELECT {cols}, COUNT(*) AS cnt FROM {table}{_where(where)} GROUP BY {cols})"
    )
    bad, total = wh.query(sql)[0]
    pct = 100.0 * bad / total if total else 0.0
    return CheckResult(
        name or f"unique({cols}) on {table}",
        "unique",
        table,
        pct <= max_failure_pct,
        int(bad),
        int(total),
        f"duplicate_rows={bad}/{total}",
        sql=sql,
    )


@register("referential_integrity")
def referential_integrity(wh, table, column, ref_table, ref_column, **kw):
    cond = f"{column} IS NOT NULL AND {column} NOT IN (SELECT {ref_column} FROM {ref_table})"
    return _bad_rows_check(wh, "referential_integrity", table, cond, **kw)


@register("row_count_min")
def row_count_min(wh, table, min_rows, name=None, where=None, **_):
    sql = f"SELECT COUNT(*) FROM {table}{_where(where)}"
    n = wh.scalar(sql)
    return CheckResult(
        name or f"{table} has >= {min_rows} rows",
        "row_count_min",
        table,
        n >= min_rows,
        0 if n >= min_rows else 1,
        n,
        f"rows={n}, min={min_rows}",
        sql=sql,
    )


@register("custom_sql")
def custom_sql(wh, table, sql, name=None, max_failure_pct=0.0, total_sql=None, **_):
    """`sql` returns the number of bad rows. Optional `total_sql` returns the denominator."""
    bad = int(wh.scalar(sql) or 0)
    total = int(wh.scalar(total_sql)) if total_sql else 0
    pct = 100.0 * bad / total if total else (0.0 if bad == 0 else 100.0)
    return CheckResult(
        name or f"custom check on {table}",
        "custom_sql",
        table,
        pct <= max_failure_pct,
        bad,
        total,
        f"bad_rows={bad}" + (f"/{total} ({pct:.2f}%, allowed {max_failure_pct}%)" if total_sql else ""),
        sql=sql,
    )


@register("scd2_integrity")
def scd2_integrity(
    wh, table, key, valid_from="valid_from", valid_to="valid_to", is_current="is_current", name=None, **_
):
    """Overlapping versions, gaps, >1 current row, or inverted validity windows."""
    sql = f"""
        WITH v AS (
            SELECT {key} AS k, {valid_from} AS vf, {valid_to} AS vt, {is_current} AS cur,
                   LEAD({valid_from}) OVER (PARTITION BY {key} ORDER BY {valid_from}) AS next_vf
            FROM {table}
        )
        SELECT
            COUNT(*) FILTER (WHERE vf >= vt)                                   AS inverted,
            COUNT(*) FILTER (WHERE next_vf IS NOT NULL AND next_vf < vt)       AS overlaps,
            COUNT(*) FILTER (WHERE next_vf IS NOT NULL AND next_vf > vt)       AS gaps,
            (SELECT COUNT(*) FROM (SELECT k FROM v WHERE cur GROUP BY k HAVING COUNT(*) > 1)) AS multi_current,
            COUNT(*) FILTER (WHERE cur AND next_vf IS NOT NULL)                AS current_not_last,
            COUNT(*)
        FROM v
    """
    inverted, overlaps, gaps, multi, not_last, total = wh.query(sql)[0]
    bad = inverted + overlaps + gaps + multi + not_last
    return CheckResult(
        name or f"SCD2 integrity on {table}",
        "scd2_integrity",
        table,
        bad == 0,
        bad,
        total,
        f"inverted={inverted} overlaps={overlaps} gaps={gaps} multi_current={multi} current_not_last={not_last}",
        sql=sql,
    )


@register("schema_match")
def schema_match(wh, table, columns: dict[str, str], name=None, **_):
    """Target table must have exactly these columns with these types (catches silent DDL changes)."""
    schema, tbl = table.split(".")
    actual = dict(
        wh.query(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            [schema, tbl],
        )
    )
    missing = sorted(set(columns) - set(actual))
    extra = sorted(set(actual) - set(columns))
    wrong = sorted(c for c in set(columns) & set(actual) if actual[c].upper() != str(columns[c]).upper())
    bad = len(missing) + len(extra) + len(wrong)
    return CheckResult(
        name or f"schema of {table}",
        "schema_match",
        table,
        bad == 0,
        bad,
        len(columns),
        f"missing={missing} extra={extra} wrong_type={[(c, actual[c]) for c in wrong]}",
    )


@register("freshness")
def freshness(wh, table, column, max_lag_days, batch_date, name=None, **_):
    sql = f"SELECT DATE '{batch_date}' - CAST(MAX({column}) AS DATE) FROM {table}"
    lag = wh.scalar(sql)
    ok = lag is not None and lag <= max_lag_days
    return CheckResult(
        name or f"{table}.{column} freshness",
        "freshness",
        table,
        ok,
        0 if ok else 1,
        1,
        f"lag_days={lag}, max={max_lag_days}",
        sql=sql,
    )
