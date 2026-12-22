select * from {{ ref('fct_gps_jamming') }} where n_bad > n_aircraft or n_aircraft + n_lost_gps < 5 or minutes_heard not between 1 and 60
