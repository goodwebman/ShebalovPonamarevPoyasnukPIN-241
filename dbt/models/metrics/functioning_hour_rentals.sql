-- Отдельные значения числа аренд за каждый час работы проката для распределения ЛР № 7.
-- Нерабочие часы исключены: их ноль означает остановку проката, а не спрос.
select
    rental_date,
    rental_hour,
    season,
    day_type,
    rented_bike_count
from {{ ref('hourly_rentals') }}
where is_functioning_hour
order by rental_date, rental_hour
