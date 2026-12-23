select hour, region from {{ ref('fct_military_activity') }} group by 1, 2 having count(*) > 1
