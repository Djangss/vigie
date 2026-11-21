-- latest snapshot only; a vessel with neither imo nor mmsi is dropped (nothing to join on)
select imo, mmsi, caption, flag, risk, datasets, snapshot_date
from {{ source('reference', 'sanctioned_vessel') }}
where (imo is not null or mmsi is not null) and snapshot_date = (select max(snapshot_date) from {{ source('reference', 'sanctioned_vessel') }})
