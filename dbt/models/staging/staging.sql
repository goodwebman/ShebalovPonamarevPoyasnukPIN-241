-- Строки без критических нарушений с явной нормализацией имён и типов (ЛР № 3, шаг 4).
-- Нерабочие часы не отбрасываются: это состояние сервиса, а не нарушение качества.
select
    parsed_date as rental_date,
    parsed_hour as rental_hour,
    parsed_count as rented_bike_count,
    cast(trim("Temperature(°C)") as double) as temperature_c,
    cast(trim("Humidity(%)") as integer) as humidity_pct,
    cast(trim("Wind speed (m/s)") as double) as wind_speed_ms,
    cast(trim("Visibility (10m)") as integer) as visibility_10m,
    cast(trim("Dew point temperature(°C)") as double) as dew_point_temperature_c,
    cast(trim("Solar Radiation (MJ/m2)") as double) as solar_radiation_mj_m2,
    cast(trim("Rainfall(mm)") as double) as rainfall_mm,
    cast(trim("Snowfall (cm)") as double) as snowfall_cm,
    "Seasons" as season,
    "Holiday" = 'Holiday' as is_holiday,
    "Functioning Day" = 'Yes' as is_functioning_hour,
    violated_humidity_in_physical_range as quality_humidity_in_physical_range_violated
from {{ ref('checked_rows') }}
where not is_quarantined
order by rental_date, rental_hour
