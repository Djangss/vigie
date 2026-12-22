-- the same rules over the same input must give the same result. Warns only: a cold start (--fresh) followed by a recompute differs
{{ config(severity='warn') }}
select mmsi, gap_start, event, rules_version from {{ source('staged', 'signal_ais_gap') }}
group by 1, 2, 3, 4 having count(distinct (gap_end, end_uncertain, confidence, reason, n_neighbours, n_co_silent)) > 1
