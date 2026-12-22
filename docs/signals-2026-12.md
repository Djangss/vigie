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
| Bad report | `nac_p < 8`, and the same aircraft reported 8 or more in the previous 24 h |
| Bad aircraft | At least half of its reports in that cell and hour are bad |
| Row emitted | 5 or more aircraft, counting `n_lost_gps` |
| `score` | `(n_bad - 1) / n_aircraft`, not below 0 |
| `level` | `insufficient` under 5 aircraft; `high` from 25 %; `elevated` from 10 %, both with 2 or more bad aircraft; else `normal` |
| `partial` | The region was heard in fewer than 55 minutes of the hour |
| Late reports | Dropped once the hour is closed, 120 s after its end |

Read `score` together with `n_lost_gps`. An aircraft that loses GPS completely disappears from `n_aircraft` and is only
placed by ground stations. It is counted in `n_lost_gps`, not in the score, so the score underestimates strong interference,
mostly in the Baltic.

### Known false positives and limits

- Aircraft with a faulty receiver that works now and then: the 24 h rule only removes those that never report well.
- Few aircraft in a cell: with 5 to 10 aircraft, two bad ones are enough for `elevated`.
- Each aircraft is polled every 120 s, so it often has one or two reports in a cell. One bad report can make it bad.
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

## Recompute

`vigie recompute <signal>` rebuilds a signal from the raw archive with the same code as the live service, and leaves a
snapshot from which the live service resumes. Use it for the first start, after a change of `rules_version`, or when the
service refuses to start.

1. Stop the live service of that signal. It would overwrite the snapshot.
2. Run the recompute in a one-off container. It needs `ARROW_DEFAULT_MEMORY_POOL=system` and `MALLOC_ARENA_MAX=2`: without
   them the allocator keeps freed memory, and the process grows from 216 MB to 540 MB.
3. Start the live service. It continues at the next Kafka record, which must be at most 7 days old.

The recompute stops with an error if the archive misses an offset. On 2026-12-22 it missed none: 25,371,230 ADS-B and
44,390,825 AIS records, exactly the Kafka offsets.
