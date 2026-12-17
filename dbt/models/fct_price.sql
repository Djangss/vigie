-- every snapshot holds the full series, so the latest one is the whole truth (revisions included)
select series_id, obs_date, value
from {{ source('reference', 'price_series') }}
where snapshot_date = (select max(snapshot_date) from {{ source('reference', 'price_series') }})
