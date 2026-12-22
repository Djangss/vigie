# Derived signals (P3a, December 2026)

Two signals, computed live and stored in the lakehouse: hourly GPS-interference cells from aircraft, and gaps in the AIS
transmissions of commercial vessels. Both are observations. Neither says who caused something, or why.

Path of a result: `service -> signal.* topic -> archiver -> raw Parquet -> hourly staging -> lake.staged.signal_* -> dbt`.
Design and measurements behind the thresholds: `docs/superpowers/plans/2026-12-22-vigie-p3a-derived-signals.md`.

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

**Kill test.** On the `vigie` image with the 256 MB limit and no swap, each service was stopped with `docker kill` 6 times during a
replay and restarted (snapshot every 3 s instead of 60, to fit several kills in a short replay). Its results and final state were
identical to an uninterrupted run. A restart sends some results a second time, always with the same content, and dbt keeps one.

**Heartbeat.** Each service pushes to Uptime Kuma while it reads input (`KUMA_PUSH_JAMMING`, `KUMA_PUSH_DARKGAP`). An outage of
the feed therefore stops the heartbeat of its signal as well as that of its ingester.

## Recompute

`vigie recompute <signal>` rebuilds a signal from the raw archive with the same code as the live service, and leaves a
snapshot from which the live service resumes. Use it for the first start, after a change of `rules_version`, or when the
service refuses to start.

1. Stop the live service of that signal. It would overwrite the snapshot.
2. Run the recompute, from `deploy/`, once the signal topics exist: `docker compose run --rm --no-deps recompute recompute jamming`
   (or `darkgap`). The service has a limit of 512 MB. It also sets `ARROW_DEFAULT_MEMORY_POOL=system` and `MALLOC_ARENA_MAX=2`:
   without them the allocator keeps freed memory, and the process grows from 216 MB to 540 MB.
3. Start the live service. It continues at the next Kafka record, which must be at most 7 days old.

This procedure was run in containers on 2026-12-22, with a local S3 emulator: `archive` stopped part-way through 2 days of ADS-B and 3 days of
AIS, then `recompute`, then the live service. Results and final state were identical to an uninterrupted live run, with no repeats. Each
recompute peaked at about 205 MB for 1.1 to 1.3 million records, and the live services at 99 MB (jamming) and 94 MB (darkgap) after the
handover.

The recompute stops with an error if the archive misses an offset. On 2026-12-22 it missed none: 25,371,230 ADS-B and
44,390,825 AIS records, exactly the Kafka offsets.
