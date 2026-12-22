select * from {{ ref('fct_ais_gap') }} where gap_end < gap_start + interval 2 hour or (status = 'closed') <> (gap_end is not null)
