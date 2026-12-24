select *
from {{ ref('quarantine') }}
where nullif(quality_rule_ids, '') is null
   or nullif(quarantine_reason, '') is null
