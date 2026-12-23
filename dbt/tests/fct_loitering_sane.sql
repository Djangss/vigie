-- six hours, more than 2 km, not next to a port: src/vigie/signals/loitering.py
select * from {{ ref('fct_loitering') }}
where end_time < start_time + interval 6 hour or (status = 'closed') <> (end_time is not null) or box_km < 2 or port_km <= 10
