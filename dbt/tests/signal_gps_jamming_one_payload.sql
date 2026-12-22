-- the same rules over the same input must give the same result. Warns only: a cold start (--fresh) followed by a recompute differs
{{ config(severity='warn') }}
select hour, cell, rules_version from {{ source('staged', 'signal_gps_jamming') }}
group by 1, 2, 3 having count(distinct (n_aircraft, n_bad, n_lost_gps, minutes_heard)) > 1
