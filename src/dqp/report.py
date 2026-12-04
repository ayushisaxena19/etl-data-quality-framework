"""Builds a self-contained HTML data quality scorecard and a Markdown summary (for CI job summaries)."""

from __future__ import annotations

import html
from datetime import datetime
from pathlib import Path

from .warehouse import Warehouse

DIMENSIONS = ["completeness", "uniqueness", "validity", "consistency", "accuracy", "timeliness"]


def _latest_results(wh: Warehouse) -> list[dict]:
    return wh.query_dicts("""
        SELECT r.* FROM meta.dq_results r
        JOIN meta.batch_log b ON b.run_id = r.run_id
        ORDER BY r.batch_date, r.layer, r.rule_name
    """)


def collect(wh: Warehouse) -> dict:
    results = _latest_results(wh)
    batches = wh.query_dicts("SELECT * FROM meta.batch_log ORDER BY batch_date")
    latest = batches[-1]["batch_date"] if batches else None
    latest_results = [r for r in results if r["batch_date"] == latest]
    score = lambda rs: round(100 * sum(r["status"] == "PASS" for r in rs) / len(rs), 1) if rs else 0.0  # noqa: E731
    return {
        "batches": batches,
        "latest": latest,
        "latest_results": latest_results,
        "overall_score": score(latest_results),
        "by_dimension": {d: score([r for r in latest_results if r["dimension"] == d]) for d in DIMENSIONS},
        "trend": [
            {
                "batch_date": b["batch_date"],
                "score": score([r for r in results if r["batch_date"] == b["batch_date"]]),
                "warn": sum(r["status"] == "WARN" for r in results if r["batch_date"] == b["batch_date"]),
                "fail": sum(r["status"] == "FAIL" for r in results if r["batch_date"] == b["batch_date"]),
            }
            for b in batches
        ],
        "volume": wh.query("SELECT _batch_date, COUNT(*) FROM bronze.transactions GROUP BY 1 ORDER BY 1"),
        "recon": wh.query("SELECT recon_status, COUNT(*) FROM gold.settlement_recon GROUP BY 1 ORDER BY 2 DESC"),
        "quarantine": wh.query(
            "SELECT reject_reason, COUNT(*) FROM silver.quarantine_transactions GROUP BY 1 ORDER BY 2 DESC"
        ),
        "drift": wh.query_dicts("SELECT * FROM meta.schema_drift_log ORDER BY batch_date"),
        "warnings": [r for r in results if r["status"] != "PASS"],
    }


def _bar_chart(rows: list[tuple], width: int = 1000, height: int = 190) -> str:
    """Inline SVG bar chart; batches far below the median volume are highlighted."""
    if not rows:
        return ""
    values = sorted(n for _, n in rows)
    peak, median = max(values) or 1, values[len(values) // 2]
    bw, top, bottom = width / len(rows), 24, 22
    bars = []
    for i, (label, n) in enumerate(rows):
        h = (height - top - bottom) * n / peak
        x, y = i * bw + 10, height - bottom - h
        cls = "bar low" if n < 0.7 * median else "bar"
        bars.append(
            f'<rect x="{x:.0f}" y="{y:.0f}" width="{bw - 20:.0f}" height="{h:.0f}" rx="3" class="{cls}"/>'
            f'<text x="{x + (bw - 20) / 2:.0f}" y="{y - 6:.0f}">{n:,}</text>'
            f'<text x="{x + (bw - 20) / 2:.0f}" y="{height - 5}">{str(label)[5:]}</text>'
        )
    return f'<svg viewBox="0 0 {width} {height}" class="chart">{"".join(bars)}</svg>'


def render_html(data: dict) -> str:
    esc = html.escape
    pill = {"PASS": "ok", "WARN": "warn", "FAIL": "bad", "SUCCESS": "ok", "FAILED_DQ": "bad", "FAILED": "bad"}
    dims = "".join(
        f'<div class="tile"><div class="k">{d.title()}</div><div class="n">{s:.0f}%</div></div>'
        for d, s in data["by_dimension"].items()
    )
    rules = "".join(
        f"<tr><td>{esc(r['layer'])}</td><td>{esc(r['rule_name'])}</td><td>{esc(r['dimension'])}</td>"
        f'<td><span class="p {pill[r["status"]]}">{r["status"]}</span></td><td class="d">{esc(r["details"])}</td></tr>'
        for r in data["latest_results"]
    )
    trend = "".join(
        f"<tr><td>{t['batch_date']}</td><td>{t['score']}%</td><td>{t['warn']}</td><td>{t['fail']}</td>"
        f'<td><span class="p {pill.get(b["status"], "warn")}">{b["status"]}</span></td></tr>'
        for t, b in zip(data["trend"], data["batches"], strict=True)
    )
    issues = (
        "".join(
            f"<tr><td>{r['batch_date']}</td><td>{esc(r['rule_name'])}</td>"
            f'<td><span class="p {pill[r["status"]]}">{r["status"]}</span></td><td class="d">{esc(r["details"])}</td></tr>'
            for r in data["warnings"]
        )
        or '<tr><td colspan="4">No issues</td></tr>'
    )
    small = lambda rows: "".join(f"<tr><td>{esc(str(a))}</td><td>{b:,}</td></tr>" for a, b in rows)  # noqa: E731
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<title>Payments DQ Scorecard</title><meta name="viewport" content="width=device-width,initial-scale=1">
<style>
body{{font:14px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;margin:0;background:#f6f7f9;color:#1d2433}}
main{{max-width:1100px;margin:auto;padding:28px}} h1{{margin:0 0 4px;font-size:24px}} h2{{font-size:16px;margin:28px 0 10px}}
.sub{{color:#667085}} .grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}}
.tile,.card{{background:#fff;border:1px solid #e4e7ec;border-radius:10px;padding:14px}}
.k{{color:#667085;font-size:12px;text-transform:uppercase;letter-spacing:.04em}} .n{{font-size:26px;font-weight:600}}
.hero{{display:flex;gap:24px;align-items:center}} .score{{font-size:48px;font-weight:700;color:#1f7a4d}}
table{{width:100%;border-collapse:collapse;background:#fff;border:1px solid #e4e7ec;border-radius:10px;overflow:hidden}}
th,td{{text-align:left;padding:8px 10px;border-bottom:1px solid #f0f2f5;vertical-align:top}} th{{background:#fafbfc;font-size:12px;color:#667085}}
.d{{color:#475467;font-family:ui-monospace,Consolas,monospace;font-size:12px}}
.p{{padding:2px 8px;border-radius:99px;font-size:12px;font-weight:600}} .ok{{background:#e3f4ea;color:#1f7a4d}}
.warn{{background:#fdf1dc;color:#8a5a00}} .bad{{background:#fde4e2;color:#b42318}}
.two{{display:grid;grid-template-columns:1fr 1fr;gap:16px}} .chart .bar{{fill:#3e6fd8}} .chart .low{{fill:#d9534f}}
.chart text{{font-size:13px;text-anchor:middle;fill:#475467}}
</style></head><body><main>
<h1>Payments Data Quality Scorecard</h1>
<div class="sub">Latest batch {data["latest"]} · generated {datetime.now():%Y-%m-%d %H:%M}</div>
<h2>Latest batch score</h2>
<div class="card hero"><div class="score">{data["overall_score"]:.0f}%</div>
<div class="sub">rules passing for batch {data["latest"]}. Warnings are known, accepted issues and do not block the pipeline.</div></div>
<h2>Score by DQ dimension</h2><div class="grid">{dims}</div>
<h2>Daily transaction event volume (bronze)</h2><div class="card">{_bar_chart(data["volume"])}</div>
<div class="two"><div><h2>Settlement reconciliation</h2><table><tr><th>Status</th><th>Count</th></tr>{small(data["recon"])}</table></div>
<div><h2>Quarantined transactions</h2><table><tr><th>Reason</th><th>Count</th></tr>{small(data["quarantine"])}</table></div></div>
<h2>Batch history</h2><table><tr><th>Batch</th><th>Score</th><th>Warnings</th><th>Failures</th><th>Status</th></tr>{trend}</table>
<h2>Issues across all batches</h2><table><tr><th>Batch</th><th>Rule</th><th>Status</th><th>Details</th></tr>{issues}</table>
<h2>Rules, latest batch</h2><table><tr><th>Layer</th><th>Rule</th><th>Dimension</th><th>Status</th><th>Details</th></tr>{rules}</table>
</main></body></html>"""


def render_markdown(data: dict) -> str:
    lines = [
        f"## Data Quality Scorecard: batch {data['latest']}",
        f"**Score:** {data['overall_score']:.0f}% of rules passing",
        "",
        "| Dimension | Score |",
        "|---|---|",
        *[f"| {d} | {s:.0f}% |" for d, s in data["by_dimension"].items()],
        "",
        "| Batch | Score | Warnings | Failures |",
        "|---|---|---|---|",
        *[f"| {t['batch_date']} | {t['score']}% | {t['warn']} | {t['fail']} |" for t in data["trend"]],
        "",
        "**Settlement reconciliation:** " + ", ".join(f"{s}: {n}" for s, n in data["recon"]),
    ]
    return "\n".join(lines)


def write_reports(wh: Warehouse, out_dir: Path) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    data = collect(wh)
    html_path, md_path = out_dir / "dq_scorecard.html", out_dir / "dq_summary.md"
    html_path.write_text(render_html(data), encoding="utf-8")
    md_path.write_text(render_markdown(data), encoding="utf-8")
    return html_path, md_path
