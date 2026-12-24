-- every event carries the whole observation; a restart or a recompute can send an event again: the last one sent wins
select mmsi_1, mmsi_2, start_time, end_time, case event when 'opened' then 'open' else event end as status,
    date_diff('minute', start_time, end_time) as duration_min,
    region, ship_type_1, ship_type_2, lat, lon, box_km, min_distance_m, mean_distance_m, hours_since_moving, n_fixes,
    wpi_number, port_km, end_uncertain, confidence, reason, vessel_days_heard, rules_version
from {{ source('staged', 'signal_rendezvous') }}
where rules_version = {{ var('rendezvous_rules_version') }}
qualify row_number() over (partition by mmsi_1, mmsi_2, start_time order by event = 'opened', ingested_at desc, src_partition, src_offset desc) = 1
