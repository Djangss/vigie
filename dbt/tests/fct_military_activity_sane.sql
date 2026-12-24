-- every heard hour has one row for each region: a missing region would read as an outage
select hour from {{ ref('fct_military_activity') }}
group by hour having min(n_aircraft) < 0 or min(minutes_heard) < 5 or max(minutes_heard) > 60
    or count(*) <> (select count(*) from {{ ref('dim_region') }})
