# Derived signals (P3a and P3b, December 2026)

Five signals, computed live and stored in the lakehouse: hourly GPS-interference cells from aircraft, gaps in the AIS
transmissions of commercial vessels, loitering, rendezvous candidates, and military air activity. All are observations. None says
who caused something, or why.

Path of a result: `service -> signal.* topic -> archiver -> raw Parquet -> hourly staging -> lake.staged.signal_* -> dbt`.
Design and measurements behind the thresholds: `docs/superpowers/plans/2026-12-22-vigie-p3a-derived-signals.md`
and `docs/superpowers/plans/2026-12-24-vigie-p3b-loitering-rendezvous-military.md`.

## GPS jamming: `fct_gps_jamming`

One row per hour and H3 resolution 4 cell (about 1,770 km²).

| Rule | Value |
|---|---|
| Aircraft that count | Airborne, `type = adsb_icao`, with `nac_p`; PIA and LADD aircraft dropped, as in staging |
| Bad report | `nac_p < 8`, and the same aircraft reported 8 or more in the previous 24 h. Without that, the report is ignored, and an aircraft with no other report is not counted |
| Bad aircraft | At least half of its reports in that cell and hour are bad |
| Row emitted | 5 or more aircraft, counting `n_lost_gps` |
| `score` | `(n_bad - 1) / n_aircraft`, not below 0 |
| `level` | `insufficient` under 5 aircraft; `high` from 25 %; `elevated` from 10 %, both with 2 or more bad aircraft; else `normal` |
| `partial` | The region was silent in at least one 5-minute slot of the hour. `minutes_heard` counts 5 min per slot |
| Late reports | Dropped once the hour is closed, 120 s after its end |

Read `score` together with `n_lost_gps`. An aircraft that loses GPS completely disappears from `n_aircraft` and is only
placed by ground stations. It is counted in `n_lost_gps`, not in the score, so the score underestimates strong interference,
mostly in the Baltic.

### Known false positives and limits

- Aircraft with a faulty receiver that works now and then: the 24 h rule only removes those that never report well.
- Few aircraft in a cell: with 5 to 10 aircraft, two bad ones are enough for `elevated`.
- Each aircraft is polled about every 3 min, so it often has one or two reports in a cell. One bad report can make it bad.
- A cell shows where the aircraft was, not where the interference comes from.
- No signal from 2026-11-16 23:00 to 2026-11-17 12:00: the backfilled history has no `type` field.

### Comparison with gpsjam.org

`ops/gpsjam_compare.py`, 2026-12-19 to 21, with 2026-12-18 as warm-up for the 24 h rule. gpsjam publishes distinct aircraft
per cell and day, so an aircraft counts as bad for the day if it was bad in any hour. Red means more than 10 % with
gpsjam's formula. Only cells with 5 or more aircraft on both sides.

| Region | Day | Cells | Agree | Red here | Red on gpsjam | Red on both |
|---|---|---|---|---|---|---|
| Baltic | 19 / 20 / 21 | 806 / 825 / 794 | 94.5 / 93.5 / 94.6 % | 75 / 69 / 66 | 63 / 69 / 55 | 47 / 42 / 39 |
| East Med | 19 / 20 / 21 | 241 / 235 / 228 | 95.9 / 95.7 / 94.7 % | 8 / 6 / 8 | 12 / 12 / 16 | 5 / 4 / 6 |
| Hormuz | 19 / 20 / 21 | 170 / 172 / 169 | 92.4 / 97.1 / 95.3 % | 13 / 3 / 2 | 16 / 8 / 10 | 8 / 3 / 2 |
| Black Sea | 19 / 20 / 21 | 148 / 150 / 149 | 75.7 / 68.7 / 68.5 % | 72 / 81 / 81 | 44 / 48 / 40 | 40 / 41 / 37 |
| Taiwan Strait | 19 / 20 / 21 | 235 / 231 / 228 | 100 % | 0 | 0 | 0 |

Most cells are red on neither side, which makes agreement look good. "Red on both" is the stricter column.

**Black Sea.** Here 234 cell-days are red, on gpsjam 132, and 118 on both. What the data shows:

- The place is the same, the degree differs. Of the 116 cells red only here, 85 are yellow on gpsjam (2 to 10 %), and 70 touch
  a cell that is red there.
- gpsjam hears more aircraft: 78,900 against 53,700 aircraft per cell-day in total. With our bad count and gpsjam's aircraft count, 234
  red cells become 160 and agreement rises from 71 % to 77 %.
- The rest is not proven. In cells red only here, we count more bad aircraft than gpsjam does (median 11 against 5), so the
  two rules differ. gpsjam does not publish when an aircraft with mixed reports is bad. Here half of the bad aircraft in
  these cells have a single report, so sparse polling is the likely cause.
- Ruled out: the threshold for an aircraft over a whole day (any, half or all reports bad: 71 to 73 %), old ADS-B versions
  (no gain), and positions older than 5 s (from 67 % to 73 % without the 24 h rule: a small part).

**East Med and Hormuz.** gpsjam has more red cells there. It counts about 30 to 40 % more bad aircraft in the same cells,
because it hears more aircraft. A `normal` cell in these regions is weaker evidence than in the Baltic.

## AIS dark gaps: `fct_ais_gap`

One row per silence of 2 h or more of a commercial vessel under way. A gap means that we received nothing. Lost reception is the
most common cause, so read `confidence` and `reason` before anything else.

| Rule | Value |
|---|---|
| Vessels | Ship types 60 to 89 (passenger, cargo, tanker) from their last static message. No other vessel is stored, not even in memory |
| Under way | 3 to 40 kn at the last position, and 5 or more positions in the hour before it |
| Opens | After 120 min of silence. The evidence is fixed at that moment and never updated |
| Closes | At the next position, which may be up to 2 min old, so the shortest gap is 118 min: `gap_end`, end position, `distance_nm`, `implied_speed_kn` |
| Expires | After 7 days without a position: `status = expired`, no end |
| Outage | No position in a region for 5 min: silences that overlap it open no gap, and vessels must qualify again |
| Partial outage | In a 30 min window, 20 or more vessels of a region, and at least 25 % of its fleet, fall silent for an hour: silences that start in the window open no gap |
| `end_uncertain` | One of these two outages happened during the gap, so the vessel may have come back unheard. A partial outage is recognised about an hour after it starts: a gap that closes before that is not flagged |

`confidence` comes from the first condition that applies:

| `reason` | Condition | `confidence` |
|---|---|---|
| `leaving_area` | Expected position after 30 min is outside the region | low |
| `coverage_unknown` | Fewer than 20 vessel-days in this H3 resolution 5 cell during training | low |
| `coverage_edge` | `habitual_rate` 0.15 or more | low |
| `co_silence` | 2 or more vessels nearby fell silent within 30 min of it, and they are at least 25 % of `n_neighbours` | low |
| `coverage_good` | 3 or more neighbours heard, `habitual_rate` under 0.05 | high |
| `coverage_mixed` | 3 or more neighbours heard, `habitual_rate` 0.05 to 0.15 | medium |
| `few_neighbours` | 1 or 2 neighbours and `habitual_rate` under 0.05; otherwise | medium; low |

`habitual_rate` is `(silences of an hour or more + 1) / (vessel-days + 2)` in the cell, from `config/ais_coverage.csv`: 1,023 cells,
trained on 2026-11-17 to 2026-12-16 with `ops/ais_coverage.py`, without the silences that an outage explains.

### Real data, 2026-12-18 to 20

3,503,344 AIS records gave 1,320 gaps, of which 787 closed. Two runs gave identical bytes.

| Day | Baltic high / medium / low | Black Sea | East Med |
|---|---|---|---|
| 18 | 23 / 49 / 524 | 1 / 2 / 96 | 0 / 3 / 42 |
| 19 | 10 / 23 / 215 | 0 / 0 / 16 | 0 / 0 / 12 |
| 20 | 11 / 17 / 242 | 0 / 2 / 18 | 0 / 1 / 13 |

The 18th is the only normal day. It agrees with the held-out measure in the plan (Baltic 27 / 83 / 552 a day), with fewer
`medium`. The 19th and 20th are lower because the feed failed:

- **2026-12-19 08:15 to 12:01, all regions silent.** No gap comes from it.
- **2026-12-19 from 14:05, and 2026-12-20 around 08:00: partial outage.** The feed kept sending, but Baltic vessels fell from about
  3,200 to 1,060, and the East Med and the Black Sea went silent. Without the partial-outage rule, 262 false gaps start in the hour
  from 14:00, all `low`. With it, 2 do.

The 25 % limit comes from 5 weeks of data. The normal share of vessels that fall silent together is 3 to 6 % (median), and 6 %
in the Baltic, 13 % in the East Med and 17 % in the Black Sea at the 99th percentile. The outages reach 40 to 100 %.

The 32 closed `high` gaps cover a median of 57 nm, at an implied speed of 14 kn at most: plausible for a ship that kept sailing.

### Known false positives and limits

- 85 to 90 % of the gaps are `low`. Most are at the edge of receiver coverage. Do not count them as events.
- A single receiver that stops can silence vessels that no neighbour shares. `co_silence` catches it only with 2 or more others.
- A real event that silences a quarter of a region at once, for example strong interference, looks like a partial outage and
  gives no gaps. On 2026-12-18 at 07:09 the rule dropped 61 of 240 Black Sea vessels. We do not know which of the two it was.
- During a long partial outage, vessels that are still heard are judged with fewer neighbours.
- A vessel that switches to a wrong MMSI shows a gap under its own MMSI.
- `confidence` for gaps between 2026-11-17 and 2026-12-16 uses a coverage file trained on the same days.
- `fct_ais_gap_not_an_outage` warns when the first 2 h of a gap overlap an AIS row of `source_gap`. A loss in the archiver can also cause that.

## Loitering: `fct_loitering`

One row per period of 6 h or more in which a cargo ship or tanker drifted away from ports. It describes movement. Waiting for a
berth, for orders or for weather, a repair and work at sea all look the same.

| Rule | Value |
|---|---|
| Vessels | Ship types 70 to 89 (cargo, tanker) from their last static message. No other vessel is stored, not even in memory |
| Slow | Reported speed under 2 kn. A position without a speed is ignored |
| Opens | After 6 h of slow positions at most 60 min apart, when the box around them passes 2 km and the mean speed is 0.3 kn or more |
| Rejected places | The centre of the box or the last position is within 10 km of a port in `dim_port`, or at a habitual stop. After the opening only the position is checked, so the final centre (`port_km`) can be closer to a port |
| Closes | At the first position that is faster, outside the region or at a rejected place. `end_time` is the last slow position |
| Silence | Opens and closes nothing by itself. An open row waits 24 h; the same row continues if the vessel returns slow and could have drifted there. `end_uncertain` is true if any hole was longer than 60 min |
| Jump | A move of more than 5 km at more than 60 kn: the vessel is ignored for 24 h, and an open row closes with `end_uncertain` |

A **habitual stop** is an H3 resolution 6 cell (about 36 km²) where 3 or more cargo, tanker or passenger vessels stayed for an hour or more
within 1 km. The six cells around it count too. The map is `config/ais_stops.csv`, made by `ops/ais_stops.py`.

`confidence` is `low` with the reason `area_rarely_observed` when the place was heard for fewer than 20 vessel-days while the map was made.
There, a missing habitual stop proves nothing. Otherwise it is `normal`, which only means that the map knows the area.

## Rendezvous candidates: `fct_rendezvous`

One row per pair of cargo ships or tankers that stayed close together for 2 h or more, away from ports. It is a candidate: the
positions do not show whether anything was transferred. Vessels, slow speed, rejected places, silence, jumps and `confidence` are as for loitering.

| Rule | Value |
|---|---|
| Together | Both slow, 500 m apart or less. The other vessel's position is at most 30 min old |
| Arrival | One of the two made 3 kn or more in the 6 h before. `hours_since_moving` gives the time |
| Drift | The point between them moved 100 m or more. Berthed pairs do not |
| Closes | When one of them speeds up, leaves the region, enters a rejected place, or is more than 500 m away |

## Military air activity: `fct_military_activity`

One row per hour and region: how many different aircraft with the military flag were in the air. No aircraft identifier is
stored in the signal.

| Rule | Value |
|---|---|
| Aircraft that count | From the worldwide `/v2/mil` feed, airborne, position at most 120 s old, `dbFlags` military bit; PIA and LADD aircraft dropped |
| `n_aircraft` = 0 | The feed was heard and showed no aircraft in the region |
| No row | The feed was not heard in that hour: unknown, not zero |
| `minutes_heard`, `partial` | 5-minute slots in which the worldwide feed was heard. Below 60, the count may be too low |

There is no level such as "elevated". That needs a longer history than five weeks.

## False positives of loitering and rendezvous

Real data, 2026-12-10 to 23, with the signal code itself. The map of habitual stops used here was made only from the days before, so
these figures show how the filters work on days they have not seen. Two runs gave identical bytes.

| Rows | Black Sea | Baltic | East Med | All |
|---|---|---|---|---|
| Loitering, no place filter | 8 | 29 | 27 | 64 |
| Loitering, ports rejected | 7 | 27 | 26 | 60 |
| Loitering, habitual stops rejected too | 5 | 24 | 21 | **50** |
| Rendezvous, no place filter | 333 | 1,132 | 225 | 1,690 |
| Rendezvous, ports rejected | 286 | 148 | 2 | 436 |
| Rendezvous, habitual stops rejected too | 2 | 16 | 0 | **18** |

There is no ground truth, so nothing here is a proven false-positive rate. What the remaining rows look like:

- **Loitering near ports.** 1 of the 50 is less than 15 km from a port, 4 less than 20 km, 12 less than 30 km. Many are probably ships waiting for a
  berth outside the 10 km limit, for example 8 rows in the bay off Mersin. The port filter removes little here because the 2 km box already
  rejects vessels at anchor: with a 10 km limit, 4 rows of 64.
- **Loitering, confidence.** 9 of the 50 are `low`.
- **Rendezvous, Black Sea.** Two consecutive rows off Bulgaria, 2.6 h and 12.3 h, both between tankers, with 3 km and 13 km of drift.
  They look like real meetings of two ships. Both are `low`: the area had been heard for only 5 vessel-days.
- **Rendezvous, Gulf of Bothnia.** 5 rows at one place, 30 km from the nearest listed port: 11 to 18 h side by side at 35 to 50 m on average.
  One vessel is in all five, with two others in turn. These look like real meetings of ships too. All are `low`.
- **Rendezvous, Norwegian coast.** 11 rows at five places, drift under 400 m, the same few vessels in several pairs. They look like coastal
  traffic at small quays or anchorages that the port list does not have, so count them as false. 9 are `low`, 2 are `normal`.
  Most of this coast was first heard around 19 December, when reception reached further north.
- **So the filter on `confidence` is not a filter on quality.** `normal` alone leaves 2 rows in 14 days, both on that coast, and drops the 7
  most plausible. Use `confidence` to know what the map can say about a place, and look at `box_km`, `port_km` and distance to judge a row.

`config/ais_stops.csv` as shipped is made from all days, 2026-11-17 to 2026-12-23: 15,155 cells, 589 of them with 3 or more vessels at rest.
With it, the same 14 days give 48 loitering rows and 2 rendezvous rows. **Do not use those as false-positive figures**: the map has seen these days.

### Known limits

- `dim_port` holds 489 ports in the five regions. Small quays, fish farms and offshore sites are missing.
- The map ages. When reception reaches a new area, ordinary stops there show up as `low` rows until the map is made again, with a new `rules_version`.
- A place where 3 vessels stopped within five weeks is never reported again. A regular transfer area outside a port is therefore
  hidden: the shipped map already hides the place in the Gulf of Bothnia described above. Rejecting anchorages and seeing regular meeting places cannot both work with this rule.
- Two vessels are compared only when both transmit. A vessel that switches off its AIS during a meeting gives a gap, not a candidate.
- Ship types are what the crew typed in. A service vessel registered as cargo counts; a tanker without a type does not.
- Only ships that receivers on shore can hear. In the open Black Sea and the East Med that is a small part of the traffic.
- Taiwan Strait and Hormuz have no AIS feed, so these two signals never cover them.
- **Outages.** The full outage of 2026-12-19 (08:15 to 12:01) starts or ends no row. With only the port filter, 28 pairs span it, and all have `end_uncertain`.
- **Military activity** counts what volunteers receive and what the community database flags. Many military aircraft do not
  transmit, and 0 does not mean an empty sky. A change in receivers looks like a change in activity.

## Running the services

| | `jamming` | `darkgap` |
|---|---|---|
| Peak memory at full replay speed, from an empty state (limit 256 MB) | 90 MB after 2 days of input | 101 MB after 3 days |
| Snapshot, every 60 s | 134 KB, 4 ms | 362 KB, 18 ms |
| Replay speed | about 1.3 million records in under 40 s | about 3.5 million in 65 s |
| Added delay (median / p99 / max on 2026-12-18) | 0 / 0 / 60 s | 0.2 / 1.2 / 118 s |

Measured on an x86 development machine with a real Redpanda broker; the memory figures are from the containers, the other rows from
native processes. Not measured yet: the numbers on the node, and memory with the state of a full recompute (5 weeks), which holds more vessels and open gaps. The delay exists
because a record is used only when all three partitions have a later one. A result arrives after its own rule time on top: the end
of the hour plus 120 s for jamming, 120 min of silence for a gap.

**P3b services**, measured the same way:

| | `loitering` | `rendezvous` | `military` |
|---|---|---|---|
| Peak container memory, live service from an empty state (limit 256 MB) | 83 MB (2 days of AIS) | 81 MB (2 days) | 78 MB (2.5 days of ADS-B) |
| Largest snapshot | 192 KB, 10 ms | 110 KB, 5 ms | under 1 KB |
| Recompute of the whole archive, 46.3 million AIS records | 277 MB, 28 min | 277 MB, 28 min | not run |

The recompute rows are native processes with the two allocator settings below, two at once on the same machine. The service limit for a recompute is 512 MB.
Whole archive with the shipped map: 291 loitering events and 12 rendezvous events. The three services add 768 MB of memory limits.

**Kill test.** On the `vigie` image with the 256 MB limit and no swap, each service was stopped with `docker kill` 6 times during a
replay and restarted (snapshot every 3 s instead of 60, to fit several kills in a short replay). Its results and final state were
identical to an uninterrupted run. A restart sends some results a second time, always with the same content, and dbt keeps one.
The P3b services passed the same test, with 6 kills each (snapshot every 1 s for `military`, whose replay is short). For `rendezvous` the stop map was
replaced by a nearly empty one, to have 74 results to compare instead of a handful.

**Heartbeat.** Each service pushes to Uptime Kuma while it reads input (`KUMA_PUSH_JAMMING`, `KUMA_PUSH_DARKGAP`,
`KUMA_PUSH_LOITERING`, `KUMA_PUSH_RENDEZVOUS`, `KUMA_PUSH_MILITARY`). An outage of
the feed therefore stops the heartbeat of its signal as well as that of its ingester.

## Recompute

`vigie recompute <signal>` rebuilds a signal from the raw archive with the same code as the live service, and leaves a
snapshot from which the live service resumes. Use it for the first start, after a change of `rules_version`, or when the
service refuses to start. A new `dim_port.csv` or `ais_stops.csv` changes results: raise the `rules_version` of loitering and rendezvous.

1. Stop the live service of that signal. It would overwrite the snapshot.
2. Run the recompute, from `deploy/`, once the signal topics exist: `docker compose run --rm --no-deps recompute recompute jamming`
   (or `darkgap`, `loitering`, `rendezvous`, `military`). The service has a limit of 512 MB. It also sets `ARROW_DEFAULT_MEMORY_POOL=system` and `MALLOC_ARENA_MAX=2`:
   without them the allocator keeps freed memory, and the process grows from 216 MB to 540 MB.
3. Start the live service. It continues at the next Kafka record, which must be at most 7 days old.

This procedure was run in containers on 2026-12-22, with a local S3 emulator: `archive` stopped part-way through 2 days of ADS-B and 3 days of
AIS, then `recompute`, then the live service. Results and final state were identical to an uninterrupted live run, with no repeats. Each
recompute peaked at about 205 MB for 1.1 to 1.3 million records, and the live services at 99 MB (jamming) and 94 MB (darkgap) after the
handover.

The recompute stops with an error if the archive misses an offset. On 2026-12-22 it missed none: 25,371,230 ADS-B and
44,390,825 AIS records, exactly the Kafka offsets.
