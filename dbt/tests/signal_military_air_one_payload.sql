-- the same rules over the same input must give the same result. Warns only: a cold start (--fresh) followed by a recompute differs
{{ config(severity='warn') }}
select hour, region, rules_version from {{ source('staged', 'signal_military_air') }}
group by 1, 2, 3 having count(distinct (n_aircraft, minutes_heard)) > 1
