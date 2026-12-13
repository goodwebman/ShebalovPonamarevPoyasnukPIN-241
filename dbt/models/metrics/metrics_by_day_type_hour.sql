-- Основная группировка: тип дня × час суток за весь период (3 × 24 = 72 группы).
-- Доля группы рассчитывается через оконную функцию; NULLIF защищает от нулевого знаменателя.
with grouped as (
    select
        day_type,
        rental_hour,
        count(distinct rental_date) as dates,
        {{ demand_metrics() }}
    from {{ ref('hourly_rentals') }}
    group by day_type, rental_hour
),

with_denominator as (
    select
        *,
        sum(total_rentals) over () as period_total_rentals
    from grouped
)

select
    *,
    100.0 * total_rentals / nullif(period_total_rentals, 0) as share_of_period_rentals_pct,
    functioning_hours < {{ var('small_group_min_hours', 10) }} as is_small_group
from with_denominator
order by {{ day_type_order() }}, rental_hour
