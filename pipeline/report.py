"""Builds a static HTML report from the dbt marts (a lightweight BI layer)."""
from __future__ import annotations

import html
import logging
from datetime import datetime, timezone

import duckdb

from pipeline import config

log = logging.getLogger(__name__)


def _table(con, sql: str) -> str:
    cur = con.execute(sql)
    headers = [d[0] for d in cur.description]
    rows = cur.fetchall()
    head = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in r) + "</tr>" for r in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def build_report(warehouse=config.WAREHOUSE) -> str:
    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse), read_only=True)
    city_summary = _table(con, """
        select city_name, country_code,
               round(avg(avg_temp_c), 1)  as avg_temp_c,
               round(sum(total_precip_mm), 1) as total_precip_mm,
               round(avg(avg_pm2_5), 1)   as avg_pm2_5,
               max(max_us_aqi)            as worst_aqi,
               sum(case when aqi_category in ('Unhealthy','Very unhealthy','Hazardous') then 1 else 0 end)
                                          as unhealthy_days
        from marts.fct_city_daily group by 1, 2 order by avg_pm2_5 desc""")
    latest = _table(con, """
        select observed_date, city_name, avg_temp_c, avg_pm2_5, max_us_aqi, aqi_category,
               data_completeness_pct
        from marts.fct_city_daily
        where observed_date = (select max(observed_date) from marts.fct_city_daily)
        order by max_us_aqi desc""")
    con.close()
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    page = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>City Climate Report</title>
<style>body{{font-family:Arial,sans-serif;margin:32px;color:#1b1b1b}}h1{{margin-bottom:4px}}
table{{border-collapse:collapse;margin:12px 0 28px;font-size:14px}}th,td{{border:1px solid #ccc;padding:6px 10px;text-align:right}}
th{{background:#eef3f9}}td:first-child,th:first-child{{text-align:left}}.muted{{color:#666}}</style></head><body>
<h1>City Climate and Air Quality Report</h1><p class="muted">Generated {generated} from marts.fct_city_daily</p>
<h2>City summary for the period</h2>{city_summary}<h2>Latest day</h2>{latest}</body></html>"""
    out = config.REPORT_DIR / "city_climate_report.html"
    out.write_text(page, encoding="utf-8")
    log.info("Report written to %s", out)
    return str(out)
