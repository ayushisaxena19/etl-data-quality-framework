"""
Source-to-target reconciliation.

Three levels, cheapest first:
  1. aggregate_match      counts / sums on both sides
  2. partition_checksum   per-partition COUNT + SUM + order-independent hash (BIT_XOR of row hashes).
                          Tells you WHICH partition (e.g. which day) is broken without moving rows.
  3. key_diff             exact keys missing / extra, only for partitions that failed level 2.

This is how you reconcile hundreds of millions of rows: compare small fingerprints
per partition, then drill down only where fingerprints differ.
"""

from __future__ import annotations

from .checks import CheckResult, register


@register("aggregate_match")
def aggregate_match(wh, table, source_sql, target_sql, tolerance=0.0, name=None, **_):
    src = float(wh.scalar(source_sql) or 0)
    tgt = float(wh.scalar(target_sql) or 0)
    diff = abs(src - tgt)
    return CheckResult(
        name or "aggregate reconciliation",
        "aggregate_match",
        table,
        diff <= tolerance,
        0 if diff <= tolerance else 1,
        1,
        f"source={src:,.2f} target={tgt:,.2f} diff={diff:,.4f} tol={tolerance}",
    )


def partition_fingerprints(wh, sql: str, partition_col: str, key_cols: list[str], measure: str) -> dict:
    keys = ", ".join(key_cols)
    q = f"""
        SELECT {partition_col} AS p, COUNT(*) AS n, ROUND(SUM({measure}), 2) AS total,
               BIT_XOR(hash({keys}, {measure})) AS fp
        FROM ({sql}) GROUP BY 1
    """
    return {row[0]: row[1:] for row in wh.query(q)}


@register("partition_checksum")
def partition_checksum(wh, table, source_sql, target_sql, partition_col, key_cols, measure, name=None, **_):
    src = partition_fingerprints(wh, source_sql, partition_col, key_cols, measure)
    tgt = partition_fingerprints(wh, target_sql, partition_col, key_cols, measure)
    bad = sorted(str(p) for p in set(src) | set(tgt) if src.get(p) != tgt.get(p))
    return CheckResult(
        name or "partition checksum reconciliation",
        "partition_checksum",
        table,
        not bad,
        len(bad),
        len(set(src) | set(tgt)),
        f"mismatched_partitions={bad or 'none'} of {len(set(src) | set(tgt))}",
    )


def key_diff(wh, source_keys_sql: str, target_keys_sql: str) -> dict[str, list]:
    missing = [r[0] for r in wh.query(f"({source_keys_sql}) EXCEPT ({target_keys_sql}) ORDER BY 1")]
    extra = [r[0] for r in wh.query(f"({target_keys_sql}) EXCEPT ({source_keys_sql}) ORDER BY 1")]
    return {"missing_in_target": missing, "extra_in_target": extra}
