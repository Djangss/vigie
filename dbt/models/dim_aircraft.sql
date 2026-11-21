-- identity only: flight (callsign) is not identity. military=false is staged's default for "no dbFlags",
-- so it counts as unknown: an aircraft with no registration, type or description has no version.
-- No owner/operator column: adsb_state never stages ownOp.
with a as (
    select hex, event_time, ingested_at, src_partition, src_offset,
        registration, type_code, description, nullif(military, false) as military
    from {{ source('staged', 'adsb_state') }}
),
s as ({{ scd2('a', 'hex', ['registration', 'type_code', 'description', 'military']) }})
select sk as aircraft_sk, hex, registration, type_code, description, coalesce(military, false) as military,
    valid_from, valid_to, valid_to is null as is_current
from s
