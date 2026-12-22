-- every event carries the whole gap, so the final one is enough; a restart or a recompute can send an event again: the last one sent wins
select mmsi, gap_start, gap_end, case event when 'opened' then 'open' else event end as status,
    date_diff('minute', gap_start, gap_end) as duration_min,
    region, start_lat, start_lon, start_sog, start_cog, end_lat, end_lon, end_region, distance_nm, implied_speed_kn, end_uncertain,
    confidence, reason, habitual_rate, n_neighbours, n_co_silent, rules_version
from {{ source('staged', 'signal_ais_gap') }}
where rules_version = {{ var('darkgap_rules_version') }}
qualify row_number() over (partition by mmsi, gap_start order by event = 'opened', ingested_at desc, src_partition, src_offset desc) = 1
