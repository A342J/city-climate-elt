"""Post-load data quality checks on the raw layer (dbt tests cover the modelled layers)."""
from __future__ import annotations

import logging

import duckdb

from pipeline import config

log = logging.getLogger(__name__)

CHECKS = {
    "weather rows exist": "select count(*) > 0 from raw.weather_hourly",
    "air quality rows exist": "select count(*) > 0 from raw.air_quality_hourly",
    "no duplicate weather keys": """
        select count(*) = 0 from (select city_id, observed_at from raw.weather_hourly
                                  group by 1, 2 having count(*) > 1)""",
    "no duplicate air quality keys": """
        select count(*) = 0 from (select city_id, observed_at from raw.air_quality_hourly
                                  group by 1, 2 having count(*) > 1)""",
    "temperature within physical range": """
        select count(*) = 0 from raw.weather_hourly
        where temperature_2m not between -60 and 60""",
    "null rate under 5 percent (pm2_5)": """
        select coalesce(avg(case when pm2_5 is null then 1 else 0 end), 0) < 0.05
        from raw.air_quality_hourly""",
}


def run_checks(warehouse=config.WAREHOUSE) -> dict[str, bool]:
    con = duckdb.connect(str(warehouse), read_only=True)
    results = {name: bool(con.execute(sql).fetchone()[0]) for name, sql in CHECKS.items()}
    con.close()
    for name, ok in results.items():
        log.info("[%s] %s", "PASS" if ok else "FAIL", name)
    failed = [n for n, ok in results.items() if not ok]
    if failed:
        raise ValueError(f"Data quality checks failed: {failed}")
    return results
