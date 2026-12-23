# Vigie P3b: Loitering, Rendezvous Candidates, Military Air Activity: Design and Implementation Plan

**Status:** issue #18, branch `18-loitering-rendezvous-military`. Deployment needs a separate approval.

**Goal:** Three more live signals, queryable in the lakehouse: commercial vessels drifting at sea for hours, pairs of commercial vessels stopped side by side away from ports, and the number of military aircraft in the air per region and hour. Port and anchorage traffic is rejected with `dim_port` and a learned map of habitual stops.

**Architecture:** the P3a path, unchanged: one service per signal on `signals/engine.py`, a `signal.*` topic, the archiver, hourly staging, dbt. Recompute works as before. Each service keeps `mem_limit: 256m`, so the limits on the 12 GB node grow by 768 MB.

**Tech Stack:** no new dependency.

**Spec:** `docs/superpowers/specs/2026-11-16-vigie-design.md` and ADR 0001.

**Out of scope:** agents, any map or UI, private persons and vessels, deployment.

A signal is an observation. No field and no document says why a vessel stopped or why an aircraft flew.

---

## Part 1. Measurements and thresholds

Source: the raw archive, read-only, 37 days from 2026-11-17 to 2026-12-23: 11.4 M fixes of 7,648 commercial vessels, and all military aircraft rows. Maps of stops were learned on 17 November to 9 December, and candidates counted on 10 to 23 December, so the counts are out of sample.

### Input

| Measure | Result | Decision |
|---|---|---|
| Time between two slow fixes of a vessel, p50 / p95 / p99 | Baltic 4 / 30 / 63 min, Black Sea 9 / 51 / 132, East Med 9 / 42 / 75 | More than 60 min without a fix breaks a dwell that is not yet reported. A position is compared with a neighbour's for 30 min at most |
| Position jumps (over 5 km at an implied 60 kn or more) | Baltic 4,579 from 281 vessels, East Med 1,029 from 143, Black Sea 13 | A vessel is ignored for 24 h after a jump |
| Hours between two jumps of one vessel, p50 / p80 / p95 | Baltic 0.2 / 1.5 / 24, East Med 0.5 / 20 / 149 | Same: 24 h covers most of a series |
| What jumps did without that rule | 7 East Med pairs on 13 December, all placed about 153 km away together; "drifts" of 581 and 184 km | Same |
| Commercial vessels heard per day | North of 63°N: about 130, then 285 from 19 December. East Med: about 215, then 540 from 22 December | A cell rarely heard while learning is unknown, not free of stops: the result says so |

### Ports and anchorages

| Measure | Result | Decision |
|---|---|---|
| Slow periods (under 2 kn for 1 h or more) within 10 km of a port of `dim_port` | Baltic 76 %, East Med 75 %, Black Sea 35 % | Reject within 10 km, but it is not enough: the index has one point per port, and yards near Istanbul lie 19 to 24 km from it |
| Pairs within 500 m for 2 h or more, all vessels, 37 days | Baltic 190,627, East Med 14,066, Black Sea 42,538 | Reject before keeping any pair state |
| Same, more than 10 km from a port | 6,111 / 348 / 38,673 | A second filter: cells where at least 3 vessels stopped before, or next to one |
| Size of the box around a vessel at rest | Median 0.01-0.17 km, at anchor p90 0.4 km; drifting vessels move more than 2 km | Only stops with a box under 1 km teach the map, so that drifting areas do not mask themselves |

### Loitering, types 70 to 89, under 2 kn for 6 h or more, 14 held-out days

| Filter, cumulative | Black Sea | Baltic | East Med |
|---|---|---|---|
| None | 1,551 | 6,587 | 1,443 |
| More than 10 km from a port | 1,105 | 1,606 | 281 |
| Box over 2 km | 12 | 55 | 51 |
| No jump | 12 | 49 | 29 |
| Mean speed 0.3 kn or more | 9 | 27 | 27 |
| Not at a habitual stop | 6 | 25 | 21 |
| Of these, in an area heard for 20 vessel-days or more | 4 | 19 | 19 |

### Rendezvous candidates, 500 m or less for 2 h or more, 14 held-out days

| Filter, cumulative | Black Sea | Baltic | East Med |
|---|---|---|---|
| None | 20,294 | 67,949 | 4,603 |
| Both of type 70 to 89 | 18,509 | 10,839 | 4,229 |
| One of them made 3 kn or more in the 6 h before | 1,861 | 5,259 | 1,421 |
| More than 10 km from a port | 1,668 | 483 | 24 |
| No jump | 1,668 | 477 | 5 |
| Pair moved 100 m or more | 191 | 135 | 2 |
| Not at a habitual stop | 1 | 29 | 1 |
| Of these, in an area heard for 20 vessel-days or more | 0 | 10 | 1 |

49 of 84 Baltic pairs moved less than 30 m: they were berthed. The Black Sea survivor (two tankers, 10 h side by side, 13 km of drift) is in an area heard for only 6 vessel-days. Rejecting rarely heard areas would lose the most plausible candidate, so they stay, with `confidence = low`.

### Military aircraft

| Measure | Result | Decision |
|---|---|---|
| `/v2/mil` alone against all feeds | Same hourly average per region | Count from `/v2/mil` only: worldwide, one poll a minute |
| Time between polls | p50 60 s, p99 62 s, max 5 h (an outage) | `minutes_heard` in 5-minute slots, from the worldwide feed |
| Aircraft in the air per region-hour with data, mean / p95 / max | Baltic 7.7 / 23 / 36, Hormuz 5.7 / 20 / 30, East Med 4.5 / 12 / 22, Black Sea 2.3 / 6 / 10, Taiwan 1.1 / 2 / 3 | Counts only, no level: a level would need a longer history |
| Rows without a position | 3.2 M | They cannot be placed. The count is a lower bound |

## Part 2. Rules

**Shared by loitering and rendezvous.** Only MMSIs whose last static message has a ship type from 70 to 89 are stored, in memory or in results. Slow means a reported speed under 2 kn; a fix without speed is ignored.

1. **Loitering** opens after 6 h of slow fixes at most 60 min apart, when the box around them passes 2 km, the mean speed is 0.3 kn or more, and the centre of the box is more than 10 km from a port and not at a habitual stop.
2. **Rendezvous candidate** opens after 2 h in which both vessels are slow, at most 500 m apart and outside ports and habitual stops, when one of them made 3 kn or more in the 6 h before and the pair moved 100 m or more.
3. **Closing.** At the first fix that breaks the rule (faster, too far apart, outside the region). The end is the last fix that met it.
4. **Silence never opens and never closes at once.** An open event waits up to 24 h for the vessel. If it returns slow and could have drifted there (implied speed under 2 kn), the same event continues. `end_uncertain` is true as soon as an open event has a hole of more than 60 min. This covers full and partial outages without detecting them.
5. **Confidence** is `low` with reason `area_rarely_observed` when the cell and its neighbours were heard for fewer than 20 vessel-days while learning, else `normal`.
6. **Military activity:** per hour and region, distinct airborne aircraft with the military flag, seen by `/v2/mil`, position at most 120 s old, privacy flags dropped. A region gets a row with 0 when the feed was heard and nothing flew there. An hour in which the feed was not heard gives no row. No aircraft identifier leaves the service.

Every vessel event carries the whole observation, so the last one is enough.

## Part 3. Tasks

- [x] `ops/wpi_seed.py`: accept the republished header, fill `dim_port.csv`.
- [x] `ops/ais_stops.py` and `config/ais_stops.csv`: per H3 cell (res 6), distinct vessels that stopped and vessel-days heard.
- [x] `signals/ais.py`: AIS parsing taken out of `darkgap.py`. Its tests must pass unchanged.
- [x] `signals/places.py`: port distance, habitual stop, vessel-days heard.
- [x] `signals/slow.py` (tracks, jumps, late fixes), `loitering.py`, `rendezvous.py`, `military.py`, test first: thresholds, private vessels, jumps, outages (full, partial), event continuing after one, replay and restart identical.
- [x] Wiring: roles, topics, heartbeat keys, compose, Dockerfile, staging, Dagster, dbt models and tests.
- [x] Real data: the engine itself over the held-out days, twice, results compared byte for byte; counts before the filters, after ports, after the map; memory and snapshot size.
- [x] `docs/signals-2026-12.md`, `docs/sources.md`, `docs/lake-2026-11.md`.

## Part 4. What changed while building

- The figures in Part 1 are SQL estimates used to choose thresholds. The engine's own figures are in `docs/signals-2026-12.md`. After all filters
  they are close for loitering (50 rows against 52) and lower for rendezvous (18 against 31).
- `POSITION_TYPES` moved to `signals/ais.py`, so one import in `tests/signals/test_darkgap.py` changed. Nothing else did there. On 18 hours of
  real AIS data, the old and the new `darkgap.py` give the same events and the same state.
- Loitering checks the centre of the box and also the last position against ports and habitual stops.
- The shipped stop map hides a place in the Gulf of Bothnia where one vessel met two others in turn. A map that learns from stops alone cannot tell a
  meeting place from an anchorage. This is documented as a limit, not solved.
