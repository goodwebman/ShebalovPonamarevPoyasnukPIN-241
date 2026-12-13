with counts as (
    select
        (select count(*) from {{ ref('staging') }}) as staging_rows,
        (select count(*) from {{ ref('hourly_rentals') }}) as mart_rows
),
duplicate_keys as (
    select count(*) as dup_groups
    from (
        select rental_date, rental_hour
        from {{ ref('hourly_rentals') }}
        group by rental_date, rental_hour
        having count(*) > 1
    )
)
select *
from counts, duplicate_keys
where staging_rows <> mart_rows or dup_groups > 0
