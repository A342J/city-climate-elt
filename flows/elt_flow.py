"""Prefect orchestration for the City Climate ELT pipeline.

Run once:          python flows/elt_flow.py --days 7
Schedule (daily):  python flows/elt_flow.py --serve   (runs every day at 02:00 UTC)

If Prefect is not installed, the same flow runs as plain Python, so the pipeline
logic never depends on the orchestrator.
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import extract as ex, load as ld, quality as qc, report as rp, transform as tf  # noqa: E402

try:
    from prefect import flow, task
except ImportError:  # pragma: no cover - fallback without the orchestrator
    def task(*dargs, **dkwargs):
        def wrap(fn):
            return fn
        return wrap if not (dargs and callable(dargs[0])) else dargs[0]

    def flow(*dargs, **dkwargs):
        def wrap(fn):
            return fn
        return wrap if not (dargs and callable(dargs[0])) else dargs[0]


@task(retries=2, retry_delay_seconds=30, name="extract")
def extract_task(start: date, end: date, offline: bool):
    return ex.extract(start, end, offline=offline)


@task(name="load")
def load_task(files):
    return ld.load(files)


@task(name="raw-quality-checks")
def quality_task():
    return qc.run_checks()


@task(name="dbt-build")
def dbt_task():
    tf.run_dbt("seed")
    tf.run_dbt("build")


@task(name="report")
def report_task():
    return rp.build_report()


@flow(name="city-climate-elt", log_prints=True)
def city_climate_elt(days: int = 7, offline: bool = False, end: date | None = None):
    # The weather archive API lags by a few days, so the window ends 5 days ago by default.
    end = end or (date.today() - timedelta(days=5))
    start = end - timedelta(days=days - 1)
    files = extract_task(start, end, offline)
    counts = load_task(files)
    quality_task()
    dbt_task()
    report_path = report_task()
    print(f"Done: {counts} rows loaded for {start}..{end}; report at {report_path}")
    return report_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="City Climate ELT pipeline")
    parser.add_argument("--days", type=int, default=7, help="number of days to load")
    parser.add_argument("--offline", action="store_true", help="use generated sample data (no internet)")
    parser.add_argument("--serve", action="store_true", help="serve as a Prefect deployment, daily at 02:00 UTC")
    args = parser.parse_args()
    if args.serve:
        city_climate_elt.serve(name="daily", cron="0 2 * * *",
                               parameters={"days": 3, "offline": args.offline})
    else:
        city_climate_elt(days=args.days, offline=args.offline)
