-- 118, not 120: a gap opens on the stream clock, and the returning position may be up to 2 min older (MAX_AGE)
select * from {{ ref('fct_ais_gap') }} where gap_end < gap_start + interval 118 minute or (status = 'closed') <> (gap_end is not null)
