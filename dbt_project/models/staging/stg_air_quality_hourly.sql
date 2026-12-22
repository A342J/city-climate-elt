-- Cleans and types the raw air-quality feed: one row per city per hour.
with source as (
    select * from {{ source('raw', 'air_quality_hourly') }}
),

deduplicated as (
    select *,
           row_number() over (partition by city_id, observed_at order by _loaded_at desc) as rn
    from source
)

select
    city_id,
    observed_at,
    cast(observed_at as date)   as observed_date,
    pm10                        as pm10_ugm3,
    pm2_5                       as pm2_5_ugm3,
    nitrogen_dioxide            as no2_ugm3,
    cast(us_aqi as integer)     as us_aqi,
    _loaded_at                  as loaded_at
from deduplicated
where rn = 1
