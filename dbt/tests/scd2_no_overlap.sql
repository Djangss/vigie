-- fails on any key whose versions overlap in time, or that has not exactly one current version
{% for model, key, sk in [('dim_vessel', 'mmsi', 'vessel_sk'), ('dim_aircraft', 'hex', 'aircraft_sk')] %}
select '{{ model }}' as model, a.{{ key }}::varchar as key, 'overlap' as problem
from {{ ref(model) }} a
join {{ ref(model) }} b
  on a.{{ key }} = b.{{ key }} and a.{{ sk }} <> b.{{ sk }}
 and a.valid_from <= b.valid_from and (a.valid_to is null or a.valid_to > b.valid_from)
union all
select '{{ model }}', {{ key }}::varchar, 'current_count'
from {{ ref(model) }}
group by {{ key }}
having count(*) filter (where is_current) <> 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
