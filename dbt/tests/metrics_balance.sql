with overall as (
    select
        hours,
        functioning_hours,
        non_functioning_hours,
        demand_values,
        total_rentals
    from {{ ref('metrics_overall') }}
),
main_agg as (
    select
        count(*) as groups_count,
        sum(hours) as hours,
        sum(functioning_hours) as functioning_hours,
        sum(non_functioning_hours) as non_functioning_hours,
        sum(total_rentals) as total_rentals
    from {{ ref('metrics_by_day_type_hour') }}
),
refined_agg as (
    select
        count(*) as groups_count,
        sum(hours) as hours,
        sum(functioning_hours) as functioning_hours,
        sum(non_functioning_hours) as non_functioning_hours,
        sum(total_rentals) as total_rentals
    from {{ ref('metrics_by_season_day_type_hour') }}
),
dist_agg as (
    select
        count(*) as row_count,
        sum(rented_bike_count) as total_rentals
    from {{ ref('functioning_hour_rentals') }}
)
select *
from overall, main_agg, refined_agg, dist_agg
where main_agg.groups_count <> 72
   or refined_agg.groups_count <> 288
   or main_agg.hours <> overall.hours
   or main_agg.functioning_hours <> overall.functioning_hours
   or main_agg.non_functioning_hours <> overall.non_functioning_hours
   or main_agg.total_rentals <> overall.total_rentals
   or refined_agg.hours <> overall.hours
   or refined_agg.functioning_hours <> overall.functioning_hours
   or refined_agg.non_functioning_hours <> overall.non_functioning_hours
   or refined_agg.total_rentals <> overall.total_rentals
   or dist_agg.row_count <> overall.functioning_hours
   or dist_agg.total_rentals <> overall.total_rentals
