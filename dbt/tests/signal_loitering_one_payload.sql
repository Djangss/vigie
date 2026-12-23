-- the same rules over the same input must give the same result. Warns only: a cold start (--fresh) followed by a recompute differs
{{ config(severity='warn') }}
select mmsi, start_time, event, rules_version from {{ source('staged', 'signal_loitering') }}
group by 1, 2, 3, 4 having count(distinct (end_time, lat, lon, n_fixes, confidence, end_uncertain)) > 1
