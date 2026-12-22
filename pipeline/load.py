"""Load step: move raw JSON files into the DuckDB warehouse (schema `raw`).

Loads are incremental and idempotent: for each city and time window, the old rows are
deleted and the new ones inserted in one transaction. Running the same load twice
never creates duplicates.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import duckdb
import pandas as pd

from pipeline import config

log = logging.getLogger(__name__)

DDL = {
    "weather": """
        create table if not exists raw.weather_hourly (
            city_id integer, observed_at timestamp,
            temperature_2m double, relative_humidity_2m double,
            precipitation double, wind_speed_10m double,
            _source varchar, _extracted_at timestamp, _loaded_at timestamp)""",
    "air_quality": """
        create table if not exists raw.air_quality_hourly (
            city_id integer, observed_at timestamp,
            pm10 double, pm2_5 double, nitrogen_dioxide double, us_aqi double,
            _source varchar, _extracted_at timestamp, _loaded_at timestamp)""",
}
TABLE = {"weather": "raw.weather_hourly", "air_quality": "raw.air_quality_hourly"}


def _to_frame(payload: dict) -> pd.DataFrame:
    meta = payload["_meta"]
    df = pd.DataFrame(payload["hourly"]).rename(columns={"time": "observed_at"})
    df["observed_at"] = pd.to_datetime(df["observed_at"])
    df.insert(0, "city_id", meta["city_id"])
    df["_source"] = meta["source"]
    df["_extracted_at"] = pd.to_datetime(meta["extracted_at"]).tz_localize(None)
    return df


def load(files: list[Path], warehouse: Path = config.WAREHOUSE) -> dict[str, int]:
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(warehouse))
    con.execute("create schema if not exists raw")
    for ddl in DDL.values():
        con.execute(ddl)
    counts = {"weather": 0, "air_quality": 0}
    for path in files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        dataset = payload["_meta"]["dataset"]
        df = _to_frame(payload)
        table = TABLE[dataset]
        con.execute("begin transaction")
        try:
            con.execute(
                f"delete from {table} where city_id = ? and observed_at between ? and ?",
                [int(df["city_id"].iloc[0]), df["observed_at"].min(), df["observed_at"].max()],
            )
            con.register("batch", df)
            cols = ", ".join(c for c in df.columns)
            con.execute(f"insert into {table} ({cols}, _loaded_at) select {cols}, now() from batch")
            con.unregister("batch")
            con.execute("commit")
        except Exception:
            con.execute("rollback")
            raise
        counts[dataset] += len(df)
    con.close()
    log.info("Loaded rows: %s", counts)
    return counts
