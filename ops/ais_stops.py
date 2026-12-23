"""Where cargo ships, tankers and passenger ships come to rest, per H3 cell: the map that keeps ordinary anchorages out of
the loitering and rendezvous signals, and says how well each area was observed.

Usage: uv run --group lake python -m ops.ais_stops MODELED.duckdb config/ais_stops.csv [START END]
MODELED.duckdb: a local copy of fct_vessel_position (region, mmsi, event_time, lat, lon, sog) and dim_vessel.
A new file changes results: bump the rules_version of Loitering and Rendezvous and recompute. Counts per cell only, no vessel leaves here."""

import sys

import duckdb

from vigie.signals import places as p
from vigie.signals import slow as s

START, END = "2026-11-17", "2026-12-24"  # START included, END excluded
BOX_KM = 1  # at rest or at anchor. Drifting vessels move more, and must not mask the areas they drift in
STOP = "INTERVAL 1 HOUR"

SQL = f"""
COPY (
WITH commercial AS (
  SELECT mmsi FROM dim_vessel WHERE mmsi BETWEEN {s.SHIP_MMSI.start} AND {s.SHIP_MMSI.stop - 1}
  GROUP BY mmsi HAVING arg_max(ship_type, valid_from) BETWEEN 60 AND 89
), fix AS (
  SELECT mmsi, event_time, lat, lon, sog, h3_h3_to_string(h3_latlng_to_cell(lat, lon, {p.STOP_RES})) AS cell,
    lag(event_time) OVER w AS before, lag(sog) OVER w AS sog_before
  FROM fct_vessel_position SEMI JOIN commercial USING (mmsi)
  WHERE event_time >= TIMESTAMPTZ '{{start}} 00:00:00+00' AND event_time < TIMESTAMPTZ '{{end}} 00:00:00+00' AND region <> 'outside'
  WINDOW w AS (PARTITION BY mmsi ORDER BY event_time)
), numbered AS (  -- consecutive slow fixes at most an hour apart share a number
  SELECT *, count(*) FILTER (sog IS NULL OR sog >= {s.SLOW} OR before IS NULL OR sog_before IS NULL OR sog_before >= {s.SLOW}
    OR event_time - before > INTERVAL {s.HOLE // s.MINUTE} MINUTE) OVER (PARTITION BY mmsi ORDER BY event_time ROWS UNBOUNDED PRECEDING) AS n
  FROM fix
), stop AS (
  SELECT mmsi, h3_h3_to_string(h3_latlng_to_cell(avg(lat), avg(lon), {p.STOP_RES})) AS cell FROM numbered WHERE sog < {s.SLOW} GROUP BY mmsi, n
  HAVING max(event_time) - min(event_time) >= {STOP} AND {s.KM_DEG} * sqrt(pow(max(lat) - min(lat), 2)
    + pow((max(lon) - min(lon)) * cos(radians(avg(lat))), 2)) < {BOX_KM}
), stopped AS (
  SELECT cell, count(DISTINCT mmsi) AS vessels_stopped FROM stop GROUP BY cell
), heard AS (
  SELECT cell, count(DISTINCT (mmsi, date_trunc('day', event_time AT TIME ZONE 'UTC'))) AS vessel_days FROM fix GROUP BY cell
)
SELECT cell, coalesce(vessels_stopped, 0) AS vessels_stopped, vessel_days
FROM heard LEFT JOIN stopped USING (cell) ORDER BY cell
) TO '{{out}}' (HEADER)
"""


def main(db: str, out: str, start: str = START, end: str = END) -> None:
    con = duckdb.connect(db, read_only=True)
    con.execute("INSTALL h3 FROM community; LOAD h3")
    con.execute(SQL.format(out=out, start=start, end=end))


if __name__ == "__main__":
    main(*sys.argv[1:])
