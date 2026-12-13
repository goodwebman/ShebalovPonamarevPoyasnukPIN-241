-- Витрина ЛР № 4: одна строка - один час наблюдения системы проката в одну дату снимка,
-- и часы работы, и часы остановки. Ключ - rental_date × rental_hour, JOIN и фильтров нет.
select
    rental_date,
    rental_hour,
    cast(isodow(rental_date) as integer) as rental_isodow,
    -- Праздник имеет приоритет: четыре праздничные даты снимка выпали на выходные.
    case
        when is_holiday then 'holiday'
        when isodow(rental_date) in (6, 7) then 'weekend'
        else 'workday'
    end as day_type,
    season,
    is_holiday,
    is_functioning_hour,
    rented_bike_count
from {{ ref('staging') }}
order by rental_date, rental_hour
