{{ config(materialized='ephemeral') }}

-- Разбор исходных строк и признаки нарушения правил качества ЛР № 3
-- (ноутбук profile_quality.ipynb, представления parsed_raw и checked_data).
-- Целое значение принимается, только если строка состоит из цифр:
-- TRY_CAST('7.5' AS INTEGER) округлил бы значение до 8.
with parsed as (
    select
        *,
        try_strptime(trim("Date"), '%d/%m/%Y')::date as parsed_date,
        case when regexp_full_match(trim("Hour"), '[0-9]+')
             then try_cast(trim("Hour") as integer) end as parsed_hour,
        case when regexp_full_match(trim("Rented Bike Count"), '[0-9]+')
             then try_cast(trim("Rented Bike Count") as integer) end as parsed_count,
        try_cast(trim("Humidity(%)") as double) as parsed_humidity
    from {{ source('raw', 'seoul_bike_data') }}
),

keyed as (
    select *, count(*) over (partition by parsed_date, parsed_hour) as key_rows
    from parsed
),

checked as (
    select
        *,
        -- Критические правила, действие quarantine.
        coalesce(
            nullif(trim("Date"), '') is null
            or nullif(trim("Hour"), '') is null
            or nullif(trim("Rented Bike Count"), '') is null
            or nullif(trim("Functioning Day"), '') is null
            or nullif(trim("Seasons"), '') is null
            or nullif(trim("Holiday"), '') is null,
            false
        ) as violated_required_fields_present,
        coalesce(
            nullif(trim("Date"), '') is not null
            and (
                parsed_date is null
                or parsed_date < date '{{ var("period_start") }}'
                or parsed_date >= date '{{ var("period_end") }}'
            ),
            false
        ) as violated_date_valid_in_period,
        coalesce(
            nullif(trim("Hour"), '') is not null and (parsed_hour is null or parsed_hour > 23),
            false
        ) as violated_hour_in_range,
        coalesce(
            nullif(trim("Rented Bike Count"), '') is not null and parsed_count is null,
            false
        ) as violated_rented_count_non_negative_integer,
        coalesce(
            nullif(trim("Seasons"), '') is not null
            and nullif(trim("Holiday"), '') is not null
            and nullif(trim("Functioning Day"), '') is not null
            and (
                "Seasons" not in ('Winter', 'Spring', 'Summer', 'Autumn')
                or "Holiday" not in ('Holiday', 'No Holiday')
                or "Functioning Day" not in ('Yes', 'No')
            ),
            false
        ) as violated_categories_valid,
        coalesce(
            parsed_date is not null and parsed_hour between 0 and 23 and key_rows > 1,
            false
        ) as violated_date_hour_unique,
        coalesce(
            "Functioning Day" = 'No' and parsed_count is not null and parsed_count <> 0,
            false
        ) as violated_non_functioning_hour_has_zero_rentals,
        -- Правило с действием flag: строка остаётся в staging с признаком.
        coalesce(
            parsed_humidity is not null and (parsed_humidity < 1 or parsed_humidity > 100),
            false
        ) as violated_humidity_in_physical_range
    from keyed
)

-- Строка попадает в карантин, если нарушает хотя бы одно критическое правило.
select
    *,
    violated_required_fields_present
    or violated_date_valid_in_period
    or violated_hour_in_range
    or violated_rented_count_non_negative_integer
    or violated_categories_valid
    or violated_date_hour_unique
    or violated_non_functioning_hour_has_zero_rentals as is_quarantined
from checked
