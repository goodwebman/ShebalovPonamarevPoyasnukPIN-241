select *
from {{ ref('staging') }}
where rental_date is null
   or rental_hour is null
   or rented_bike_count is null
   or season is null
   or is_holiday is null
   or is_functioning_hour is null
   or rental_date < date '{{ var("period_start") }}'
   or rental_date >= date '{{ var("period_end") }}'
   or rental_hour not between 0 and 23
   or rented_bike_count < 0
   or season not in ('Winter', 'Spring', 'Summer', 'Autumn')
   or (not is_functioning_hour and rented_bike_count <> 0)
