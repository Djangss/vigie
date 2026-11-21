select mmsi, event_time, lat, lon, sog, cog, true_heading, nav_status, region, ingest_hour
from {{ source('staged', 'ais_position') }}
where mmsi is not null and event_time is not null
qualify row_number() over (partition by mmsi, event_time order by ingested_at, src_partition, src_offset) = 1
