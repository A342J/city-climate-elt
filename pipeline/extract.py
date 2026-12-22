"""Extract step: pull hourly weather and air-quality data from the free Open-Meteo APIs.

Each API response is saved unchanged as JSON in data/raw/ (the landing zone), so a
load can be re-run or audited without calling the API again.

Offline mode writes realistic sample data in the same JSON shape. It is used in CI
and when there is no internet access.
"""
from __future__ import annotations

import csv
import json
import logging
import math
import random
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from pipeline import config

log = logging.getLogger(__name__)


def load_cities() -> list[dict]:
    with open(config.SEED_CITIES, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _get_with_retry(url: str, params: dict) -> dict:
    """GET with exponential backoff; raises after the last failed attempt."""
    last_error: Exception | None = None
    for attempt in range(1, config.HTTP_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=config.HTTP_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            last_error = exc
            wait = 2 ** attempt
            log.warning("Attempt %s/%s failed for %s (%s); retrying in %ss",
                        attempt, config.HTTP_RETRIES, url, exc, wait)
            time.sleep(wait)
    raise RuntimeError(f"API call failed after {config.HTTP_RETRIES} attempts: {url}") from last_error


def _sample_payload(dataset: str, city: dict, start: date, end: date) -> dict:
    """Deterministic, realistic-looking sample data in the Open-Meteo response shape."""
    rng = random.Random(f"{dataset}-{city['city_id']}-{start}-{end}")
    lat = float(city["latitude"])
    base_temp = 30 - abs(lat) * 0.45
    times, cols = [], {}
    variables = config.WEATHER_VARS if dataset == "weather" else config.AIR_QUALITY_VARS
    for v in variables:
        cols[v] = []
    ts = datetime.combine(start, datetime.min.time())
    while ts.date() <= end:
        times.append(ts.strftime("%Y-%m-%dT%H:%M"))
        daily_wave = math.sin((ts.hour - 9) / 24 * 2 * math.pi)
        if dataset == "weather":
            cols["temperature_2m"].append(round(base_temp + 5 * daily_wave + rng.uniform(-1.5, 1.5), 1))
            cols["relative_humidity_2m"].append(int(min(100, max(10, 65 - 15 * daily_wave + rng.uniform(-8, 8)))))
            cols["precipitation"].append(round(max(0.0, rng.gauss(0, 0.6)), 1) if rng.random() < 0.15 else 0.0)
            cols["wind_speed_10m"].append(round(max(0.0, 10 + rng.gauss(0, 4)), 1))
        else:
            pollution = 70 if city["country_code"] == "IN" else 18
            pm25 = max(1.0, pollution * (1 - 0.3 * daily_wave) + rng.gauss(0, pollution * 0.15))
            cols["pm2_5"].append(round(pm25, 1))
            cols["pm10"].append(round(pm25 * rng.uniform(1.4, 1.9), 1))
            cols["nitrogen_dioxide"].append(round(max(1.0, pollution * 0.4 + rng.gauss(0, 5)), 1))
            cols["us_aqi"].append(int(min(500, pm25 * 2.1 + 20)))
        # Simulate occasional gaps, as real sensor APIs have them.
        if rng.random() < 0.01:
            for v in variables:
                cols[v][-1] = None
        ts += timedelta(hours=1)
    return {"latitude": lat, "longitude": float(city["longitude"]), "timezone": "GMT",
            "hourly": {"time": times, **cols}}


def extract(start: date, end: date, offline: bool = False) -> list[Path]:
    """Fetch both datasets for every city and save raw JSON. Returns the files written."""
    run_dir = config.RAW_DIR / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for city in load_cities():
        for dataset, url, variables in (
            ("weather", config.WEATHER_URL, config.WEATHER_VARS),
            ("air_quality", config.AIR_QUALITY_URL, config.AIR_QUALITY_VARS),
        ):
            if offline:
                payload = _sample_payload(dataset, city, start, end)
            else:
                payload = _get_with_retry(url, {
                    "latitude": city["latitude"], "longitude": city["longitude"],
                    "start_date": start.isoformat(), "end_date": end.isoformat(),
                    "hourly": ",".join(variables), "timezone": "UTC",
                })
            payload["_meta"] = {"city_id": int(city["city_id"]), "dataset": dataset,
                                "start": start.isoformat(), "end": end.isoformat(),
                                "extracted_at": datetime.now(timezone.utc).isoformat(),
                                "source": "sample" if offline else url}
            path = run_dir / f"{dataset}_city{city['city_id']}_{start}_{end}.json"
            path.write_text(json.dumps(payload), encoding="utf-8")
            written.append(path)
            log.info("Extracted %s for %s (%s hours)", dataset, city["city_name"],
                     len(payload["hourly"]["time"]))
    return written
