-- Joins weather and air quality on (city, hour) and adds the city attributes.
-- A full outer join keeps hours where only one of the two feeds has data.
with weather as (
    select * from {{ ref('stg_weather_hourly') }}
),

air as (
    select * from {{ ref('stg_air_quality_hourly') }}
),

joined as (
    select
        coalesce(w.city_id, a.city_id)             as city_id,
        coalesce(w.observed_at, a.observed_at)     as observed_at,
        coalesce(w.observed_date, a.observed_date) as observed_date,
        w.temperature_c,
        w.relative_humidity_pct,
        w.precipitation_mm,
        w.wind_speed_kmh,
        a.pm10_ugm3,
        a.pm2_5_ugm3,
        a.no2_ugm3,
        a.us_aqi
    from weather w
    full outer join air a
        on w.city_id = a.city_id
       and w.observed_at = a.observed_at
)

select
    j.*,
    c.city_name,
    c.country_code,
    c.region
from joined j
left join {{ ref('cities') }} c using (city_id)
