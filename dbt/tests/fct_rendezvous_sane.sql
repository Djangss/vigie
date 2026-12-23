-- two hours within 500 m, pair in MMSI order: src/vigie/signals/rendezvous.py
select * from {{ ref('fct_rendezvous') }}
where mmsi_1 >= mmsi_2 or end_time < start_time + interval 2 hour or (status = 'closed') <> (end_time is not null)
    or mean_distance_m > 500 or min_distance_m > mean_distance_m
