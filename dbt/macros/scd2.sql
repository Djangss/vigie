{#
  SCD2 identity rebuilt from the full staged history (no snapshot state).
  Per key, ordered by event_time:
  - rows with every identity attribute NULL are ignored; one row per (key, event_time), the last ingested;
  - each attribute carries forward its last known value, so a report that fills a NULL (AIS StaticDataReport
    part A has only the name, part B only call sign, type and dimensions) does not open a version;
  - a version opens when a known attribute changes; it shows the values known at its last row;
  - valid_from = first event_time of the version, valid_to = next version's valid_from, sk = md5(key || valid_from).
#}
{% macro scd2(relation, key, attrs) %}
with r as (
    select * from {{ relation }}
    where {{ key }} is not null and event_time is not null
      and not ({% for a in attrs %}{{ a }} is null{% if not loop.last %} and {% endif %}{% endfor %})
    qualify row_number() over (partition by {{ key }}, event_time order by ingested_at desc, src_partition desc, src_offset desc) = 1
),
f as (
    select {{ key }}, event_time,
        {% for a in attrs %}last_value({{ a }} ignore nulls) over w as {{ a }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from r
    window w as (partition by {{ key }} order by event_time rows between unbounded preceding and current row)
),
c as (
    select *,
        case when lag(event_time) over k is null
            {% for a in attrs %}or (lag({{ a }}) over k is not null and {{ a }} is distinct from lag({{ a }}) over k)
            {% endfor %}then 1 else 0 end as opens
    from f
    window k as (partition by {{ key }} order by event_time)
),
v as (
    select *, sum(opens) over (partition by {{ key }} order by event_time rows between unbounded preceding and current row) as version
    from c
),
g as (
    select {{ key }}, min(event_time) as valid_from,
        {% for a in attrs %}arg_max({{ a }}, event_time) as {{ a }}{% if not loop.last %},{% endif %}
        {% endfor %}
    from v
    group by {{ key }}, version
)
select md5({{ key }}::varchar || valid_from::varchar) as sk, *,
    lead(valid_from) over (partition by {{ key }} order by valid_from) as valid_to
from g
{% endmacro %}
