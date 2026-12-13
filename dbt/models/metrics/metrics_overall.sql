-- Общий итог по всей витрине hourly_rentals (ЛР № 5, раздел 2).
select
    {{ demand_metrics() }}
from {{ ref('hourly_rentals') }}
