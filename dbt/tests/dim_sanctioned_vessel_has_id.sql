select * from {{ ref('dim_sanctioned_vessel') }} where imo is null and mmsi is null
