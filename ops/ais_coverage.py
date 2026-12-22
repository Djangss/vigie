"""How often commercial vessels fall silent in each H3 cell, from the modeled layer: the evidence behind dark-gap confidence.

Usage: uv run --group lake python -m ops.ais_coverage MODELED.duckdb config/ais_coverage.csv
MODELED.duckdb: a local copy of fct_vessel_position (region, mmsi, event_time, lat, lon, sog) and dim_vessel.
A new file changes results: bump DarkGap.rules_version and recompute. Counts per cell only, no vessel leaves here."""

import sys

import duckdb

from vigie.signals import darkgap as d

START, END = "2026-11-17", "2026-12-17"  # START included, END excluded
MIN_VESSEL_DAYS = 20

HOUR = f"INTERVAL {d.CO_MIN // d.MINUTE} MINUTE"
MASS = f"INTERVAL {d.MASS_WINDOW // d.MINUTE} MINUTE"

SQL = f"""
COPY (
WITH heard AS (
  SELECT region, event_time AS down, lead(event_time) OVER (PARTITION BY region ORDER BY event_time) AS up FROM fct_vessel_position
), outage AS (
  SELECT * FROM heard WHERE up - down >= INTERVAL {d.OUTAGE // d.MINUTE} MINUTE
), commercial AS (
  SELECT mmsi FROM dim_vessel WHERE mmsi BETWEEN 201000000 AND 775999999
  GROUP BY mmsi HAVING arg_max(ship_type, valid_from) BETWEEN 60 AND 89
), fix AS (
  SELECT mmsi, region, event_time, sog, h3_h3_to_string(h3_latlng_to_cell(lat, lon, {d.H3_RES})) AS cell,
    lead(event_time) OVER (PARTITION BY mmsi ORDER BY event_time) AS next_time,
    count(*) OVER (PARTITION BY mmsi ORDER BY event_time RANGE BETWEEN INTERVAL {d.FIX_WINDOW // d.MINUTE} MINUTE PRECEDING AND CURRENT ROW) AS n_hour
  FROM fct_vessel_position SEMI JOIN commercial USING (mmsi)
), instant AS (  -- the mass-silence rule of the signal, every 10 minutes
  SELECT unnest(generate_series(TIMESTAMPTZ '{START} 00:00:00+00', TIMESTAMPTZ '{END} 00:00:00+00', INTERVAL 10 MINUTE)) AS e
), lost AS (
  SELECT region, e, count(DISTINCT mmsi) AS n FROM instant JOIN fix ON event_time >= e - {MASS} AND event_time < e
    AND (next_time IS NULL OR next_time >= e + {HOUR}) GROUP BY ALL
), alive AS (
  SELECT region, e, count(DISTINCT mmsi) AS n FROM instant JOIN fix ON event_time >= e AND event_time < e + {HOUR} GROUP BY ALL
), fault AS (  -- a silence that starts in [since, until) is the feed's
  SELECT region, down - {HOUR} AS since, up AS until FROM outage  -- a later outage does not explain it
  UNION ALL
  SELECT region, e - {MASS} AS since, e AS until FROM lost LEFT JOIN alive a USING (region, e)
  WHERE lost.n >= {d.MASS_MIN} AND lost.n >= {d.MASS_SHARE} * (lost.n + coalesce(a.n, 0))
), moving AS (
  SELECT *, next_time IS NULL OR next_time - event_time >= INTERVAL {d.CO_MIN // d.MINUTE} MINUTE AS silent FROM fix
  WHERE sog BETWEEN {d.SOG_MIN} AND {d.SOG_MAX} AND n_hour >= {d.MIN_FIXES}
    AND event_time >= TIMESTAMPTZ '{START} 00:00:00+00' AND event_time < TIMESTAMPTZ '{END} 00:00:00+00'
)
SELECT cell, count(DISTINCT (mmsi, date_trunc('day', event_time AT TIME ZONE 'UTC'))) AS vessel_days,
  count(*) FILTER (silent AND NOT EXISTS (SELECT 1 FROM fault f WHERE f.region = m.region
    AND m.event_time >= f.since AND m.event_time < f.until)) AS gaps
FROM moving m GROUP BY cell HAVING vessel_days >= {MIN_VESSEL_DAYS} ORDER BY cell
) TO '{{out}}' (HEADER)
"""


def main(db: str, out: str) -> None:
    con = duckdb.connect(db, read_only=True)
    con.execute("INSTALL h3 FROM community; LOAD h3")
    con.execute(SQL.format(out=out))


if __name__ == "__main__":
    main(*sys.argv[1:])
