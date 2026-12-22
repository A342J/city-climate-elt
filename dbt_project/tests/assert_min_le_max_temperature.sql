-- Singular test: the daily minimum temperature can never exceed the daily maximum.
select *
from {{ ref('fct_city_daily') }}
where min_temp_c > max_temp_c
