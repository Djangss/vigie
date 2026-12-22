-- a restart can send a result twice and a recompute sends all of them again: the last one sent wins
select hour, cell, region, n_aircraft, n_bad, n_lost_gps, minutes_heard, minutes_heard < 55 as partial,
    greatest(n_bad - 1, 0) / nullif(n_aircraft, 0)::double as score,
    case
        when n_aircraft < 5 then 'insufficient'
        when n_bad >= 2 and (n_bad - 1) * 100 >= 25 * n_aircraft then 'high'
        when n_bad >= 2 and (n_bad - 1) * 100 >= 10 * n_aircraft then 'elevated'
        else 'normal'
    end as level,
    rules_version
from {{ source('staged', 'signal_gps_jamming') }}
where rules_version = {{ var('jamming_rules_version') }}
qualify row_number() over (partition by hour, cell order by ingested_at desc, src_partition, src_offset desc) = 1
