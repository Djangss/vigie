-- no gap may come from a hole in our own feed. Warns only: a loss in the archiver makes a source_gap row that the live service never saw
{{ config(severity='warn') }}
select g.mmsi, g.gap_start, s.gap_start as outage_start, s.gap_end as outage_end
from {{ ref('fct_ais_gap') }} g join {{ source('staged', 'source_gap') }} s
    on s.topic = 'raw.ais' and s.gap_start < g.gap_start + interval 2 hour and s.gap_end >= g.gap_start
