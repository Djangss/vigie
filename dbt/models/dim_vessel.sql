-- identity only: destination, draught and ETA are voyage fields
with s as ({{ scd2(source('staged', 'ais_static'), 'mmsi',
                   ['imo', 'name', 'call_sign', 'ship_type', 'dim_a', 'dim_b', 'dim_c', 'dim_d']) }})
select sk as vessel_sk, mmsi, imo, name, call_sign, ship_type, dim_a, dim_b, dim_c, dim_d,
    valid_from, valid_to, valid_to is null as is_current
from s
