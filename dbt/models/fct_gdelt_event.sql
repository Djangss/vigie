-- one row per event id (unique test): a republished event keeps its first event_time
select global_event_id, event_time, event_code, event_root_code, quad_class, goldstein, num_mentions, avg_tone,
    actor1_country, actor2_country, lat, lon, region, source_url
from {{ source('staged', 'gdelt_event') }}
where global_event_id is not null and event_time is not null
qualify row_number() over (partition by global_event_id order by event_time, ingested_at, src_partition, src_offset) = 1
