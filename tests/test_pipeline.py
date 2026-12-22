"""Unit tests for the extract and load steps (run with: pytest -q)."""
from datetime import date

import duckdb

from pipeline import extract, load


def test_sample_payload_shape():
    city = {"city_id": "1", "latitude": "12.97", "longitude": "77.59", "country_code": "IN"}
    payload = extract._sample_payload("weather", city, date(2026, 1, 1), date(2026, 1, 2))
    hourly = payload["hourly"]
    assert len(hourly["time"]) == 48
    for var in ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]:
        assert len(hourly[var]) == 48


def test_load_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(extract.config, "RAW_DIR", tmp_path / "raw")
    warehouse = tmp_path / "test.duckdb"
    files = extract.extract(date(2026, 1, 1), date(2026, 1, 1), offline=True)

    load.load(files, warehouse=warehouse)
    load.load(files, warehouse=warehouse)  # loading the same files again must not duplicate rows

    con = duckdb.connect(str(warehouse), read_only=True)
    n_cities = len(extract.load_cities())
    assert con.execute("select count(*) from raw.weather_hourly").fetchone()[0] == 24 * n_cities
    assert con.execute("""select count(*) from (select city_id, observed_at from raw.weather_hourly
                          group by 1, 2 having count(*) > 1)""").fetchone()[0] == 0
    con.close()
