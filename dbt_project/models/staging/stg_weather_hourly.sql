-- Cleans and types the raw weather feed: one row per city per hour.
with source as (
    select * from {{ source('raw', 'weather_hourly') }}
),

deduplicated as (
    -- Keep the most recent load if the same city-hour arrived more than once.
    select *,
           row_number() over (partition by city_id, observed_at order by _loaded_at desc) as rn
    from source
)

select
    city_id,
    observed_at,
    cast(observed_at as date)            as observed_date,
    round(temperature_2m, 1)             as temperature_c,
    round(relative_humidity_2m, 0)       as relative_humidity_pct,
    coalesce(precipitation, 0)           as precipitation_mm,
    round(wind_speed_10m, 1)             as wind_speed_kmh,
    _loaded_at                           as loaded_at
from deduplicated
where rn = 1
