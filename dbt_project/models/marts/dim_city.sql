-- City dimension (conformed, one row per city).
select
    city_id,
    city_name,
    country_code,
    region,
    latitude,
    longitude,
    population_millions
from {{ ref('cities') }}
