select mmsi_1, mmsi_2, start_time from {{ ref('fct_rendezvous') }} group by 1, 2, 3 having count(*) > 1
