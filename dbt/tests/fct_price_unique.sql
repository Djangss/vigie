select series_id, obs_date from {{ ref('fct_price') }} group by 1, 2 having count(*) > 1
