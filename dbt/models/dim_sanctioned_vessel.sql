-- OpenSanctions maritime, latest snapshot, vessels only (organisations that carry an IMO are excluded).
-- Listed is not sanctioned: risk also holds detention and warning topics, so is_sanctioned is the sanction flag.
select imo, mmsi, caption, flag, entity_type, risk, datasets,
    coalesce(regexp_matches(risk, '(^|;)sanction'), false) as is_sanctioned,
    snapshot_date
from {{ source('reference', 'sanctioned_vessel') }}
where entity_type = 'VESSEL' and (imo is not null or mmsi is not null)
  and snapshot_date = (select max(snapshot_date) from {{ source('reference', 'sanctioned_vessel') }})
