"""
Statistical checks that catch problems no fixed rule can: a partial upstream file
still passes every NOT NULL / UNIQUE rule, but its VOLUME is wrong.
"""

from __future__ import annotations

import statistics

from .checks import CheckResult, register


@register("volume_anomaly")
def volume_anomaly(wh, table, batch_column, batch_date, min_history=3, tolerance_pct=30.0, lookback=14, name=None, **_):
    """Compare this batch's row count with the trailing mean of previous batches."""
    rows = wh.query(
        f"SELECT {batch_column}, COUNT(*) FROM {table} "
        f"WHERE {batch_column} <= DATE '{batch_date}' GROUP BY 1 ORDER BY 1 DESC LIMIT {lookback + 1}"
    )
    counts = {str(b): n for b, n in rows}
    current = counts.pop(str(batch_date), 0)
    history = list(counts.values())
    label = name or f"volume anomaly on {table}"
    if len(history) < min_history:
        return CheckResult(
            label,
            "volume_anomaly",
            table,
            True,
            0,
            current,
            f"skipped: {len(history)} batches of history < {min_history}",
        )
    mean = statistics.mean(history)
    stdev = statistics.pstdev(history) or 1.0
    deviation = 100.0 * (current - mean) / mean
    z = (current - mean) / stdev
    ok = abs(deviation) <= tolerance_pct
    return CheckResult(
        label,
        "volume_anomaly",
        table,
        ok,
        0 if ok else 1,
        current,
        f"rows={current} trailing_mean={mean:.0f} deviation={deviation:+.1f}% z={z:+.1f} (tolerance ±{tolerance_pct}%)",
    )
