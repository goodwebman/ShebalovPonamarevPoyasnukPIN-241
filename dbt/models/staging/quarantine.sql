-- Одна строка на исключённую запись: все 14 исходных полей в строковом виде
-- и перечень всех нарушенных критических правил (ЛР № 3, шаг 4).
select
    "Date",
    "Rented Bike Count",
    "Hour",
    "Temperature(°C)",
    "Humidity(%)",
    "Wind speed (m/s)",
    "Visibility (10m)",
    "Dew point temperature(°C)",
    "Solar Radiation (MJ/m2)",
    "Rainfall(mm)",
    "Snowfall (cm)",
    "Seasons",
    "Holiday",
    "Functioning Day",
    concat_ws(';',
        case when violated_required_fields_present then 'required_fields_present' end,
        case when violated_date_valid_in_period then 'date_valid_in_period' end,
        case when violated_hour_in_range then 'hour_in_range' end,
        case when violated_rented_count_non_negative_integer
             then 'rented_count_non_negative_integer' end,
        case when violated_categories_valid then 'categories_valid' end,
        case when violated_date_hour_unique then 'date_hour_unique' end,
        case when violated_non_functioning_hour_has_zero_rentals
             then 'non_functioning_hour_has_zero_rentals' end
    ) as quality_rule_ids,
    concat_ws('; ',
        case when violated_required_fields_present
             then 'Не заполнено обязательное поле' end,
        case when violated_date_valid_in_period
             then 'Дата не разбирается или вне периода' end,
        case when violated_hour_in_range
             then 'Час не является целым числом от 0 до 23' end,
        case when violated_rented_count_non_negative_integer
             then 'Число аренд не является целым неотрицательным числом' end,
        case when violated_categories_valid
             then 'Значение категории вне справочника' end,
        case when violated_date_hour_unique
             then 'Пара дата × час повторяется' end,
        case when violated_non_functioning_hour_has_zero_rentals
             then 'Аренды в час, когда прокат не работал' end
    ) as quarantine_reason
from {{ ref('checked_rows') }}
where is_quarantined
order by parsed_date nulls last, parsed_hour nulls last, "Date", "Hour"
