-- overlapping point circles (and the mil feed) return the same state several times per poll: one row per
-- (hex, event_time), the mil feed's copy first so the label survives
select hex, event_time, feed, lat, lon, alt_baro_ft, on_ground, gs, track, squawk, nic, nac_p, sil, gva, gps_ok_before,
    region, ingest_hour
from {{ source('staged', 'adsb_state') }}
where hex is not null and event_time is not null
qualify row_number() over (partition by hex, event_time order by feed = 'mil' desc, ingested_at, src_partition, src_offset) = 1
