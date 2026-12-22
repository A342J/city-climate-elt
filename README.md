# City Climate ELT Pipeline

An end-to-end **ELT data pipeline** that ingests hourly weather and air-quality data for 8 global cities from the free [Open-Meteo](https://open-meteo.com/) APIs. It loads the data incrementally into a **DuckDB** warehouse, models and tests it with **dbt**, orchestrates every step with **Prefect**, and publishes an analytics report.

It is built the way a production pipeline is: a raw landing zone, idempotent incremental loads, layered dbt models (staging → intermediate → marts), automated data-quality tests, retries, logging, a daily schedule and CI.

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo Weather API] --> E[Extract<br/>Python + retries]
    B[Open-Meteo Air Quality API] --> E
    E --> R[(Raw landing zone<br/>JSON files)]
    R --> L[Load<br/>incremental, idempotent]
    L --> W[(DuckDB warehouse<br/>schema: raw)]
    W --> Q[Raw data-quality checks]
    Q --> D[dbt build<br/>staging → intermediate → marts<br/>+ 27 tests]
    D --> M[(marts.fct_city_daily<br/>marts.dim_city)]
    M --> H[HTML report / any BI tool]
    P[Prefect flow<br/>daily 02:00 UTC] -.orchestrates.-> E & L & Q & D & H
```

## Data model

| Layer | Model | Grain | Purpose |
|---|---|---|---|
| raw | `raw.weather_hourly`, `raw.air_quality_hourly` | city × hour | Data as received, plus load metadata |
| reference | `cities` (dbt seed) | city | City attributes |
| staging | `stg_weather_hourly`, `stg_air_quality_hourly` | city × hour | Typed, renamed, de-duplicated |
| intermediate | `int_city_hourly` | city × hour | Weather joined to air quality (full outer join) |
| marts | `dim_city` | city | Conformed city dimension |
| marts | `fct_city_daily` | city × day | Daily metrics, AQI category, data completeness % |

## Data quality

- **Raw checks** (`pipeline/quality.py`): row counts, duplicate keys, physical value ranges, null-rate threshold. The run fails before modelling if any check fails.
- **dbt tests (27)**: `unique`, `not_null`, `relationships`, `accepted_values`, two custom generic tests (`value_between`, `unique_combination`) and a singular business-rule test (`min_temp <= max_temp`).
- **Source freshness**: warns after 2 days, errors after 7.
- **Unit tests** (`pytest`): API payload shape and load idempotency (loading the same data twice creates no duplicates).

## Run it

```bash
pip install -r requirements.txt
make run-offline     # generated sample data, no internet needed
make run             # live data from the Open-Meteo APIs
make test            # unit tests
make serve           # Prefect deployment, runs daily at 02:00 UTC
make docs            # dbt docs + lineage graph
```

The output is `data/warehouse.duckdb` (query it with any SQL client) and `reports/city_climate_report.html`.

## Tech stack

Python · SQL · dbt (dbt-duckdb) · DuckDB · Prefect · pandas · pytest · GitHub Actions

## Moving to the cloud

The dbt models use standard SQL and dbt macros (`dbt.hash`, `dbt.concat`), so they can move to **Snowflake**, BigQuery or Redshift by changing `profiles.yml` to the matching adapter (for example `dbt-snowflake`). The extract and load step is the part that a managed connector such as Fivetran or Airbyte would replace.
