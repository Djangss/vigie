-- six hours, more than 2 km: src/vigie/signals/loitering.py. No rule on port_km: the centre can move closer to a port after the opening
select * from {{ ref('fct_loitering') }}
where end_time < start_time + interval 6 hour or (status = 'closed') <> (end_time is not null) or box_km < 2
