-- a restart or a recompute can send an hour again: the last one sent wins
select hour, region, n_aircraft, minutes_heard, minutes_heard < 60 as partial, rules_version
from {{ source('staged', 'signal_military_air') }}
where rules_version = {{ var('military_rules_version') }}
qualify row_number() over (partition by hour, region order by ingested_at desc, src_partition, src_offset desc) = 1
