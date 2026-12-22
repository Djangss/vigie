select hour, cell from {{ ref('fct_gps_jamming') }} group by 1, 2 having count(*) > 1
