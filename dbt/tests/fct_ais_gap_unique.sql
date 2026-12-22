select mmsi, gap_start from {{ ref('fct_ais_gap') }} group by 1, 2 having count(*) > 1
