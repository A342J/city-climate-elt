"""Central configuration for the City Climate ELT pipeline."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"           # landing zone for raw API responses (JSON)
WAREHOUSE = DATA_DIR / "warehouse.duckdb"
REPORT_DIR = ROOT / "reports"
DBT_DIR = ROOT / "dbt_project"
SEED_CITIES = DBT_DIR / "seeds" / "cities.csv"

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
AIR_QUALITY_VARS = ["pm10", "pm2_5", "nitrogen_dioxide", "us_aqi"]

HTTP_TIMEOUT = 30
HTTP_RETRIES = 3
