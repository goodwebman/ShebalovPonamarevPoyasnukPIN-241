-- Уточняющая группировка: сезон × тип дня × час суток (4 × 3 × 24 = 288 групп).
select
    season,
    day_type,
    rental_hour,
    count(distinct rental_date) as dates,
    {{ demand_metrics() }},
    count(*) filter (where is_functioning_hour)
        < {{ var('small_group_min_hours', 10) }} as is_small_group
from {{ ref('hourly_rentals') }}
group by season, day_type, rental_hour
order by {{ season_order() }}, {{ day_type_order() }}, rental_hour
