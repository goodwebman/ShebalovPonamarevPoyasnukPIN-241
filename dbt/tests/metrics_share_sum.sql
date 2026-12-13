select
    sum(share_of_period_rentals_pct) as total_share
from {{ ref('metrics_by_day_type_hour') }}
having abs(sum(share_of_period_rentals_pct) - 100.0) > 1e-9
