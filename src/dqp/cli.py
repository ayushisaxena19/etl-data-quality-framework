"""
Command line interface.

    python -m dqp generate                  # create landing files + ground truth
    python -m dqp run                       # process every available batch in order
    python -m dqp run --batch 2026-11-03    # (re)process a single batch
    python -m dqp report                    # write reports/dq_scorecard.html + dq_summary.md
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

from .config import Settings
from .pipeline import run_batch, run_range
from .report import write_reports
from .warehouse import DuckDBWarehouse


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dqp", description="Payments data quality platform")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="generate synthetic landing data")
    g.add_argument("--days", type=int, default=7)
    g.add_argument("--txns-per-day", type=int, default=1200)

    r = sub.add_parser("run", help="run the pipeline + DQ suite")
    r.add_argument("--batch", type=date.fromisoformat, help="single batch date (YYYY-MM-DD)")
    r.add_argument("--fresh", action="store_true", help="drop the warehouse first")

    sub.add_parser("report", help="build HTML/Markdown DQ reports")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    settings = Settings.load()

    if args.cmd == "generate":
        from data_generator.generate import generate

        generate(args.days, args.txns_per_day)
        return 0

    if args.cmd == "run":
        if args.fresh and settings.warehouse_path.exists():
            settings.warehouse_path.unlink()
        settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            if args.batch:
                wh = DuckDBWarehouse(settings.warehouse_path)
                run_batch(wh, settings, args.batch)
            else:
                wh = run_range(settings)
        except Exception as exc:
            logging.getLogger("dqp").error("Pipeline failed: %s", exc)
            return 1
        write_reports(wh, settings.reports_dir)
        return 0

    if args.cmd == "report":
        html_path, md_path = write_reports(DuckDBWarehouse(settings.warehouse_path), settings.reports_dir)
        print(f"Wrote {html_path} and {md_path}")
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
