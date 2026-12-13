{#
  Общее определение метрик ЛР № 5 (ячейка metrics-sql ноутбука calculate_metrics.ipynb).
  Среднее и медиана - только по часам работы проката; сумма аренд - по всем часам группы:
  в нерабочие часы аренд ноль.
#}
{% macro demand_metrics() %}
    count(*) as hours,
    count(*) filter (where is_functioning_hour) as functioning_hours,
    count(*) filter (where not is_functioning_hour) as non_functioning_hours,
    count(rented_bike_count) filter (where is_functioning_hour) as demand_values,
    avg(rented_bike_count) filter (where is_functioning_hour) as avg_rentals_per_hour,
    median(rented_bike_count) filter (where is_functioning_hour) as median_rentals_per_hour,
    sum(rented_bike_count) as total_rentals
{% endmacro %}

{# Порядок типов дня и сезонов в результатах, как в ноутбуке. #}
{% macro day_type_order() %}
    case day_type when 'workday' then 1 when 'weekend' then 2 else 3 end
{% endmacro %}

{% macro season_order() %}
    case season when 'Winter' then 1 when 'Spring' then 2 when 'Summer' then 3 else 4 end
{% endmacro %}
