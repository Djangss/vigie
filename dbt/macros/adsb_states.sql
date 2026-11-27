{# live ADS-B outside the history window, adsb.lol history inside it: one source per ingest hour.
   Window rows are [start_hour, end_hour); extend the seed to backfill more gaps. #}
{% macro adsb_states() %}
    select *, 'live' as source from {{ source('staged', 'adsb_state') }} s
    where not exists (select 1 from {{ ref('adsb_history_window') }} w where s.ingest_hour >= w.start_hour and s.ingest_hour < w.end_hour)
    union all
    select *, 'history' as source from {{ source('staged', 'adsb_history') }} s
    where exists (select 1 from {{ ref('adsb_history_window') }} w where s.ingest_hour >= w.start_hour and s.ingest_hour < w.end_hour)
{% endmacro %}
