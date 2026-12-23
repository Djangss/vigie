select mmsi, start_time from {{ ref('fct_loitering') }} group by 1, 2 having count(*) > 1
