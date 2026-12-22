-- Daily fact table: one row per city per day, ready for BI dashboards.
-- Grain: city_id + observed_date.
with hourly as (
    select * from {{ ref('int_city_hourly') }}
),

daily as (
    select
        city_id,
        city_name,
        country_code,
        region,
        observed_date,
        round(avg(temperature_c), 1)        as avg_temp_c,
        round(min(temperature_c), 1)        as min_temp_c,
        round(max(temperature_c), 1)        as max_temp_c,
        round(sum(precipitation_mm), 1)     as total_precip_mm,
        round(avg(wind_speed_kmh), 1)       as avg_wind_kmh,
        round(avg(pm2_5_ugm3), 1)           as avg_pm2_5,
        round(avg(pm10_ugm3), 1)            as avg_pm10,
        max(us_aqi)                         as max_us_aqi,
        count(*)                            as hours_recorded,
        count(temperature_c)                as hours_with_weather,
        count(pm2_5_ugm3)                   as hours_with_air_quality
    from hourly
    group by 1, 2, 3, 4, 5
)

select
    {{ dbt.hash(dbt.concat(["cast(city_id as varchar)", "'-'", "cast(observed_date as varchar)"])) }} as city_day_key,
    *,
    case
        when max_us_aqi is null then 'Unknown'
        when max_us_aqi <= 50  then 'Good'
        when max_us_aqi <= 100 then 'Moderate'
        when max_us_aqi <= 150 then 'Unhealthy for sensitive groups'
        when max_us_aqi <= 200 then 'Unhealthy'
        when max_us_aqi <= 300 then 'Very unhealthy'
        else 'Hazardous'
    end                                                       as aqi_category,
    round(100.0 * least(hours_with_weather, hours_with_air_quality) / 24, 1) as data_completeness_pct
from daily
