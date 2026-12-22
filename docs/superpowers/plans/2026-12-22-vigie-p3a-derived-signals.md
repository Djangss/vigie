# Vigie P3a: Derived Signals (GPS Jamming, AIS Dark Gaps) Design and Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** approved 2026-12-22. Issue #15, branch `15-derived-signals`. Deployment needs a separate approval.

**Deviation while building:** all engine times are epoch milliseconds (`int`), not `datetime`. They go straight into JSON snapshots, and comparisons stay exact. `iter_raw` is `iter_raw(fs, bucket, topic, end, start=None)`, and `recompute` also takes the partitions and the end.

**Addition while building:** dark-gap rule 2b, partial outage. From 2026-12-19 14:05 the AIS feed kept sending but lost two thirds of the Baltic vessels. Rule 2 cannot see that, and 262 false gaps started in that hour. See `docs/signals-2026-12.md`. A gap also waits to open while its region has been quiet for a minute, because an outage may be starting.

**Changed after review:** `minutes_heard` counts 5-minute slots, and `partial` means under 60. A polling sweep takes nearly 3 min, so the planned limit of 55 separate minutes flagged most normal hours.

**Kill test:** first run with native processes, because Docker did not start on the development machine, then repeated with `docker kill` on the built image. The container run found that both services crashed at every start: `run_signal` assigned its partitions twice, and the second call raced with aiokafka's coordinator lookup. They are now assigned once.

**Goal:** Compute two signals live and make them queryable in the lakehouse: hourly GPS-jamming cells from ADS-B integrity fields, and gaps in the AIS transmissions of commercial vessels.

**Architecture:**
- Two plain aiokafka services, `jamming` and `darkgap`, each with its own consumer group. Both run one shared engine that puts the input in a single deterministic order, feeds an in-memory state machine, and snapshots state with offsets.
- Results go to new `signal.*` topics. The existing archiver, staging code and dbt carry them to the lake.
- Recompute runs the same engine over the raw Parquet archive.

**Tech Stack:** existing P1/P2 stack. One new dependency: `h3` 4.5.1 (Apache-2.0, aarch64 wheels published).

**Spec:** `docs/superpowers/specs/2026-11-16-vigie-design.md` (G2, G6, anti-goals) and ADR 0001.

**Out of scope:** loitering and rendezvous, military activity, `dim_port`, agents, any map or UI.

---

## Part 1. Measurements and thresholds

Source: the modeled layer from 2026-11-16 to 2026-12-22 (24.5 M aircraft states, 24.0 M vessel positions), and raw files for 2026-12-19 and 20 (ADS-B) and 2026-12-18 to 20 (AIS).

### Ordering and lateness

| Measure | Result | Decision |
|---|---|---|
| ADS-B `ingested_at` − event time, 3 full days | p50 1.8 s, p99 53 s, max 62.9 s | Grace of 120 s |
| AIS, same 3 days | p50 1.1-3.4 s, p99 4-17 s, max 29.5 s | Same grace |
| `ingested_at` going backwards inside a partition, 5 topic-days (4.6 M records) | 0 | Usable as the merge key |
| Offset resets in the whole archive | 0; both topics start at offset 0 | Full recompute is possible |

### Jamming

| Measure | Result | Decision |
|---|---|---|
| Distribution of `nac_p` | Two groups: 0, and 8 or more; few values in 1-7 | Bad means `nac_p < 8` |
| Same comparison with cuts at 5, 7 and 8 | Correlation with gpsjam changes by 0.04 at most | Keep 8; do not tune on the validation source |
| `mlat` rows | 99.8-100 % "bad" | Count only `type = adsb_icao`: an mlat position is computed on the ground |
| Bad aircraft with no good report in the previous 24 h | 15 % of bad rows in the Black Sea, 27 % Baltic, 51 % Taiwan | A bad row counts only after a good one within 24 h |
| Aircraft per cell-hour (all types, one week) | H3 res 4: median 3; cells with 5 or more hold 74 % of aircraft-hours. Res 5: median 1 | Res 4, at least 5 aircraft |

The exact rule proposed here, on 36 hours of raw data:

| Region | Cell-hours with ≥ 5 aircraft | Score ≥ 10 % | Score ≥ 25 % |
|---|---|---|---|
| Black Sea | 2,060 | 318 (15.4 %) | 132 |
| Hormuz | 3,113 | 198 (6.4 %) | 57 |
| East Med | 2,665 | 39 (1.5 %) | 15 |
| Baltic | 4,138 | 57 (1.4 %) | 5 |
| Taiwan (control) | 2,772 | 3 (0.1 %) | 0 |

**Aircraft that lost GPS completely.** An aircraft can stop sending an ADS-B position and remain visible only through mlat, with a `gpsOkBefore` time. It then leaves the counts above. On the same 36 hours:

| Region | Such aircraft (cell-hours) | Flagged ≥ 10 % without them | Flagged if they counted as bad |
|---|---|---|---|
| Baltic | 3,826 | 57 | 307 |
| Black Sea | 362 | 319 | 385 |
| Hormuz | 216 | 197 | 225 |
| East Med | 2 | 39 | 39 |
| Taiwan (control) | 0 | 3 | 3 |

In the Baltic, 224 cell-hours have fewer than 5 scored aircraft but reach 5 with these. The control region stays at 3, so this is not general noise. Mlat needs several receivers in range, so its coverage differs by region. (Red counts differ by one between the two tables: the query kept an arbitrary copy of duplicated reports. The engine keeps the first in release order.)

Rolled up to a day and compared with gpsjam.org's "above 10 %" cells (2026-12-19 / 2026-12-20):

| Region | Cells agreeing | Red here | Red on gpsjam | Red on both |
|---|---|---|---|---|
| Baltic | 94.7 % / 93.5 % | 69 / 69 | 62 / 69 | 44 / 42 |
| East Med | 96.7 % / 95.7 % | 6 / 6 | 12 / 12 | 5 / 4 |
| Black Sea | 77.0 % / 69.3 % | 68 / 80 | 44 / 48 | 39 / 41 |

2026-12-19 had no earlier day to supply the "good report within 24 h", so its morning is under-counted.

Most cells are not red on either side, so the "red on both" column is the stricter test. The Black Sea difference is **not explained yet**. Task 5 must explain it. gpsjam sees about twice as many aircraft per cell there.

### Dark gaps

| Measure | Result | Decision |
|---|---|---|
| Time between fixes of a moving vessel, Baltic | p50 3-4 min, p90 10-16 min, p99 110 min | Open a gap at 120 min; 60 min is normal behaviour |
| Vessels at rest | p99 up to 144 min | Only vessels under way at the last fix |
| Real outage, 2026-12-19 08:15-12:01 (227 min) | 524 false gaps without a guard | The outage rule below is mandatory |
| Raw candidates (≥ 120 min, commercial, active) | 662 a day in the Baltic: far too many to be real | Confidence tiers from local coverage |

Silences cluster at the edges of receiver coverage. So each res-5 cell gets a **habitual gap rate**: gaps of 60 min or more divided by vessel-days, over a training period. Trained on 2026-11-17 to 12-03 and tested on 2026-12-04 to 12-17, the rate holds: 0.1 % of fixes precede a gap in the best cells, 4-7 % in the worst.

Gaps a day of 120 min or more, on the held-out period:

| Confidence | Condition | Baltic | Black Sea | East Med |
|---|---|---|---|---|
| high | rate < 5 %, and ≥ 3 other vessels heard nearby | 27 | 2.0 | 1.2 |
| medium | rate 5-15 % with ≥ 3 nearby, or rate < 5 % with 1-2 nearby | 83 | 4.9 | 4.7 |
| low | everything else | 552 | 105 | 46 |

Fifteen of the 424 top-tier gaps happened together with several others in the same place. That points to one receiver dropping out, so it lowers confidence.

These counts used each vessel's latest known ship type, which the live service cannot know in advance. Task 7 measures them again from the engine.

---

## Part 2. Design

### What the signals claim

- **Jamming cell:** "this share of aircraft here lost GPS accuracy in this hour". It is not proof of jamming, and never names a source.
- **Dark gap confidence:** "how poorly receiver coverage explains this silence". High does **not** mean the vessel switched off its transponder. There is no ground truth for that.

### Deterministic order

1. Each partition is a queue. A record's sort time is the running maximum of `ingested_at` in its partition.
2. Records are released in order of (sort time, partition, offset), and only when every partition has moved past that sort time.
3. The **stream clock** is the sort time of the last released record. All timers use it. Wall-clock time never affects a result.

Live, restarted and replayed runs therefore see the same sequence. A partition that runs ahead by 5,000 records is paused, which bounds memory. If one partition stops completely, the service waits and its heartbeat stops, which raises an alert.

### Late events

- An hour closes when the stream clock reaches its end plus 120 s. A record for a closed hour is dropped and counted in the log.
- For vessels, a fix that is not newer than the vessel's last fix is ignored for the track.
- Both rules depend only on the record order, so a replay drops the same records.

### Snapshot and restart

- Every 60 s: send results, flush, write the snapshot, commit offsets. In that order.
- The snapshot holds the state, the rules version, and per partition the offset of the first **unreleased** record plus its running maximum. It is written to a temporary file, synced, then renamed, on the existing `state` volume (on `/data`).
- On start, the service assigns its partitions and seeks to the snapshot offsets. The snapshot is authoritative; the Kafka commit only shows lag.
- A crash between flush and snapshot sends some results twice. They have the same key and the same payload, and dbt keeps one.
- The service **refuses to start** if the offset is older than Kafka's 7-day retention, if the rules version differs, or if there is no snapshot (unless `--fresh` is given). Each message says to run a recompute.

### How live results reach the lake

`service → signal.gps_jamming / signal.ais_gap → archiver → vigie--raw/signal.*/ → hourly staging → lake.staged.signal_* → dbt`

- This reuses the archiver, `stage_hour`, the blocking checks and the maintenance job. It adds new object prefixes to `vigie--raw` and changes no existing object.
- `signal_*` assets join `stage_job` and the `staged` tuple of `stage_schedule`, so failed hours are retried like the others. Their tables are created at deployment, before the first 02:00 dbt run.
- The `minute_gaps`, `volume_ok` and drift checks stay off for signals, because sparse topics would record false outages in `source_gap`.
- Delay after emission: 20 to 80 min to `lake.staged` (staging runs at :20 for completed hours), and up to a day to the modeled tables (dbt runs at 02:00).

Rejected: writing Parquet or Iceberg directly from the service (a second write path, and concurrent Iceberg commits); computing only in dbt (not live).

### Recompute from raw

`vigie recompute jamming|darkgap` reads the archive from the first object, removes duplicates on (partition, offset), runs the same engine, sends results to the same topic, and writes a snapshot. The live service then resumes at the exact next offset. The first deployment uses the same procedure.

- Any rule change bumps `rules_version`. dbt reads only the current version, so old rows stay but are not shown.
- It runs on vigie-node in a one-off container limited to 512 MB and one CPU, because THOR holds no storage keys. Parsing one day of both feeds took 17 s on THOR; time on the node is not measured.
- 2026-11-16 23:00 to 11-17 12:00 has no jamming signal: the backfilled history has no `type` field.

### Jamming rules (`rules_version` 1)

1. Take ADS-B rows with a position, airborne, `type = adsb_icao`, with a non-null `nac_p`. Apply the same privacy rule as staging: PIA and LADD aircraft, and malformed `dbFlags`, are dropped.
2. Keep one row per (hex, event time).
3. A row with `nac_p < 8` counts only if the same aircraft reported `nac_p ≥ 8` in the previous 24 h, inside a region or not. After that test, keep only rows inside a region.
4. An aircraft is bad in a cell-hour if at least half of its counted rows there are bad.
5. Emit cells where `n_aircraft + n_lost_gps ≥ 5`: `hour, cell, region, n_aircraft, n_bad, n_lost_gps, minutes_heard, rules_version`. No aircraft identifier leaves the service.
6. dbt computes `score = (n_bad − 1) / n_aircraft`, and `level`: `insufficient` when `n_aircraft < 5`; `high` at 25 % and `elevated` at 10 %, both with `n_bad ≥ 2`; otherwise `normal`. `partial = minutes_heard < 55`, where `minutes_heard` counts the minutes of the hour with any ADS-B record in the **region**.

`n_lost_gps` counts airborne mlat aircraft that carry `gpsOkBefore` and are not already in `n_aircraft` for that cell-hour. It is published next to the score but not inside it, because the integrity values of an mlat row do not come from the aircraft. The score alone therefore **underestimates** strong jamming, mostly in the Baltic. Readers must look at both numbers.

### Dark-gap rules (`rules_version` 1)

1. **Eligible vessel:** ship MMSI, ship type 60-89 (passenger, cargo, tanker) from its last static message in the stream, speed 3 to 40 kn at the last fix, at least 5 fixes in the hour ending at that fix (itself included). Unknown type is not eligible.
2. **Outage:** a region with no position for 5 min or more. When data returns, the outage is recorded **before** any timer runs. A silence that overlaps it opens no gap, and the vessel must qualify again. A gap already open stays open with `end_uncertain = true`. While a region is silent, none of its timers run.
3. **Open** at 120 min of silence. Evidence is fixed at that moment:
   - `habitual_rate` of the last cell, `(gaps + 1) / (vessel_days + 2)`, from the pinned file `config/ais_coverage.csv`;
   - `n_neighbours`: other vessels of ship type 60-89 heard 10-60 min after the last fix, in the cell where the vessel would be after 30 min (straight line; its last position if the course is missing) and the ring around it;
   - `n_co_silent`: other vessels of type 60-89, moving at 3 kn or more, that went silent within 30 min of it, in the same cell and ring, for at least 60 min.
4. **Confidence** as in Part 1. A cell with fewer than 20 vessel-days in training, an expected position outside the region, or `n_co_silent ≥ 2` and at least 25 % of `n_neighbours`, gives `low`. The deciding condition is stored in `reason`: `coverage_good`, `coverage_mixed`, `coverage_edge`, `coverage_unknown`, `few_neighbours`, `co_silence`, `leaving_area`.
5. **Close** at the next fix, with end time, position, distance and implied speed. **Expire** after 7 days without a fix.
6. Events are append-only: `opened`, `closed`, `expired`, keyed on (mmsi, gap_start, event). dbt folds them into one row per gap.

The coverage file is versioned with the rules. If it were refreshed from the lake, a replay would not be repeatable. It holds counts per cell only, for cells with at least 20 vessel-days.

### Known false positives, to document

- Jamming: a faulty receiver on several aircraft of one operator; few aircraft per cell.
- Dark-gap confidence between 2026-11-17 and 2026-12-17 is in-sample: the shipped coverage file is trained on that period. The table in Part 1 uses held-out days.
- Dark gaps: local receiver failure, two transponders sharing an MMSI, AIS positions corrupted by GPS interference, a vessel leaving terrestrial range.

---

## Global Constraints

- Ask before deploying, merging, or changing anything on vigie-node or in the Kuma database.
- Never print secrets from `deploy/.env`. Never overwrite or delete objects in `vigie--raw`.
- Do not track private individuals. Do not redistribute raw feeds: test fixtures are synthetic, and real days are run locally only.
- Signals are observations. No field, model or document states a motive.
- Never deploy a branch without P2b.
- `mem_limit: 256m` per service. Container limits go from 7.5 to 8.0 GiB on a 12 GB node.
- ADR 0001 is revisited if state exceeds 1 GB, a snapshot takes over 10 s, or lag exceeds 60 s.
- Tests: `uv run --group lake pytest`. Baseline: 172 passed, 4 deselected. Run the four shards in parallel: `tests/lake/test_defs.py`, `tests/lake/test_dbt.py`, the rest of `tests/lake`, everything else.
- Branch `<issue#>-<slug>` in its own worktree, from branch 11 (from main if PR #12 is merged). The draft PR targets branch 11, so its diff excludes P2b.

## Review Focus

1. **Data returns after a long outage in one region only.** No gap opens from that silence, and other regions are unaffected. Test: Task 6, `test_regional_outage_opens_no_gap`.
2. **A restart while the merge buffer is not empty.** No record is lost or counted twice. Test: Task 2, `test_restart_with_buffered_records`.
3. **A malformed record** (not JSON, no envelope, null position). It is skipped and counted, and the service keeps running. Test: Task 2, `test_malformed_record_is_skipped`.
4. **A vessel changes ship type while a gap is open.** The gap still closes. Test: Task 6, `test_type_change_still_closes`.
5. **The snapshot is older than Kafka retention.** The service stops with a message and never jumps to the earliest offset. Test: Task 2, `test_expired_offset_fails`.

---

## Part 3. Tasks

### Task 1: Issue, worktree, dependency, topics

**Files:** modify `pyproject.toml`, `uv.lock`, `src/vigie/envelope.py`, `src/vigie/config.py`, `deploy/compose.yaml`, `deploy/.env.example`; test `tests/test_archive.py`.

**Produces:** `SIGNAL_TOPICS = {"gps_jamming": "signal.gps_jamming", "ais_gap": "signal.ais_gap"}` in `envelope.py`, separate from `TOPICS`, which means raw feeds.

- [ ] Open the issue on Project "Vigie" (#5, owner Djangss), then create the branch and worktree. Move this plan there and commit it.
- [ ] Write `test_archiver_subscribes_to_signal_topics`: the default consumer subscribes to all five topics. Run it: it fails.
- [ ] Add `SIGNAL_TOPICS`, subscribe the archiver to it, add `kuma_push` keys `jamming` and `darkgap`, create both topics in the `topics` one-shot (3 partitions, 7 days), and `uv add h3`.
- [ ] Run the four shards. Commit.

### Task 2: The engine

**Files:** create `src/vigie/signals/__init__.py`, `src/vigie/signals/engine.py`; test `tests/signals/test_engine.py`; extend `tests/fakes.py`.

**Consumes:** `archive.Record`, `archive.to_record`, `bus.Sink`, `heartbeat.Heartbeat`, `envelope.make_envelope`.

**Produces:**

```python
class Signal(Protocol):
    topic_in: str
    topic_out: str
    rules_version: int
    def feed(self, rec: Record, clock: datetime) -> list[tuple[bytes, dict]]: ...  # (key, payload)
    def dump(self) -> dict: ...
    def load(self, state: dict) -> None: ...

class Merge:
    def push(self, rec: Record) -> None: ...
    def release(self) -> Iterator[tuple[Record, datetime]]: ...
    def positions(self) -> dict[int, tuple[int, datetime]]: ...  # next unreleased offset, running max

def write_snapshot(path: Path, signal: Signal, merge: Merge) -> None: ...
def read_snapshot(path: Path, signal: Signal) -> Merge: ...  # raises SnapshotError
async def run_signal(settings, signal, sink, hb, consumer_factory=None, fresh=False) -> None: ...
```

- [ ] Write the failing tests, with a small counting `Signal`:
  - `test_release_order_ignores_poll_interleaving`: the same records pushed in 20 seeded interleavings give one output list.
  - `test_nothing_released_past_slowest_partition`
  - `test_restart_with_buffered_records`: stop with a non-empty buffer, restart; the output equals an uninterrupted run.
  - `test_crash_between_flush_and_snapshot`: after removing duplicates on key, the payloads equal an uninterrupted run.
  - `test_snapshot_write_is_atomic`: a failed write leaves the previous snapshot readable.
  - `test_expired_offset_fails`, `test_rules_version_mismatch_fails`, `test_missing_snapshot_needs_fresh`
  - `test_malformed_record_is_skipped`
  - `test_partition_ahead_is_paused`: paused at 5,000 buffered records, then resumed.
  - `test_heartbeat_on_records_not_results`
- [ ] Run: they fail. Implement with `assign` and `seek`. Snapshots are gzip JSON. Run: they pass. Commit.

### Task 3: Jamming signal

**Files:** create `src/vigie/signals/jamming.py`; modify `src/vigie/__main__.py` (role `jamming`); test `tests/signals/test_jamming.py`.

**Produces:** `class Jamming` implementing `Signal`; `is_private(ac: dict) -> bool`.

- [ ] Write the failing tests, one per rule:
  - `test_duplicate_report_counted_once`
  - `test_ground_null_and_mlat_rows_ignored`
  - `test_bad_needs_good_report_within_24h` (at 23 h 59 it counts; at 24 h 01 it does not)
  - `test_half_bad_is_bad`
  - `test_emission_counts_lost_gps`: 2 scored and 3 lost aircraft are emitted; 2 and 2 are not; an aircraft seen both ways is counted once.
  - `test_good_report_outside_region_counts`
  - `test_late_row_dropped_after_grace` (119 s accepted, 121 s dropped)
  - `test_privacy_matches_staging`: `is_private` and the SQL `_private()` agree on absent, 0, 1, 4, 8, 12, `"x"` and null.
  - `test_no_hex_in_payload`
  - `test_replay_and_restart_identical`: two interleavings and a kill at every 50th record.
- [ ] Run: they fail. Implement. Run: they pass. Commit.

### Task 4: Jamming to the lake

**Files:** modify `src/vigie/lake/staging_sql.py`, `src/vigie/lake/defs.py`, `dbt/models/sources.yml`, `dbt/models/schema.yml`, `dbt/dbt_project.yml`; create `dbt/models/fct_gps_jamming.sql`; test `tests/lake/test_signals_stage.py`, `tests/lake/test_dbt.py`, `tests/lake/test_defs.py`.

**Produces:** table `lake.staged.signal_gps_jamming`; asset `staged_signal_gps_jamming` in `stage_job`, with `_checks(..., balance_only=True)`; dbt var `jamming_rules_version`.

- [ ] Write the failing tests:
  - `test_signal_rows_staged_once`: staging an hour twice gives the same rows.
  - `test_no_source_gap_for_signals`
  - `test_dbt_rules_version_matches_engine`
  - `test_duplicate_signal_rows_collapse`
  - `test_jamming_levels`: scores 9 %, 10 % and 25 %, `n_bad = 1`, and `n_aircraft = 4`.
- [ ] Add the dbt tests: unique (hour, cell), not null, accepted levels, `n_bad ≤ n_aircraft`, and one payload per (hour, cell, version).
- [ ] An hour with no signal object must pass staging. Implement, run the four shards, commit.

### Task 5: Recompute and comparison with gpsjam

**Files:** create `src/vigie/signals/recompute.py`, `ops/gpsjam_compare.py`, `docs/signals-2026-12.md`; modify `src/vigie/__main__.py`; test `tests/signals/test_recompute.py`.

**Produces:** `iter_raw(fs, bucket, topic, start, end) -> Iterator[Record]`; `recompute(settings, fs, signal, sink, snapshot_path) -> dict` (counts).

- [ ] Write the failing tests: `test_recompute_equals_live` (the same records through Kafka fakes and through Parquet files, one of them duplicated), and `test_live_resumes_after_recompute` (nothing lost or repeated at the hand-over).
- [ ] Implement, reading one hour at a time. Run: they pass.
- [ ] Stage 400,000 synthetic jamming rows in one hour with DuckDB limited to 1 GB, which is about the size of a full recompute. If it fails, limit the recompute to 100,000 rows per clock hour.
- [ ] Run 3 or more raw days locally, twice. Record that both outputs are identical, plus time and peak memory.
- [ ] Compare at least 3 days with gpsjam.org in the Baltic and East Med. gpsjam counts distinct aircraft per day, which hourly counts cannot give. So `ops/gpsjam_compare.py` runs the same `Jamming` rules locally, keeps aircraft in memory only, and counts an aircraft as bad for the day if it was bad in any hour of that cell. Use one extra raw day before the first as warm-up. Explain the differences, including the Black Sea. Commit.

### Task 6: Dark-gap signal

**Files:** create `src/vigie/signals/darkgap.py`, `ops/ais_coverage.py`, `config/ais_coverage.csv`; modify `src/vigie/__main__.py` (role `darkgap`); test `tests/signals/test_darkgap.py`.

**Produces:** `class DarkGap` implementing `Signal`; CSV columns `cell,vessel_days,gaps`, trained on 2026-11-17 to 2026-12-17.

- [ ] Write the failing tests:
  - `test_opens_at_120_minutes_not_before`
  - `test_ineligible_vessels`: at rest, too few fixes, type 30, 36, 37 and unknown.
  - `test_global_outage_opens_no_gap` (227 min, 500 vessels)
  - `test_regional_outage_opens_no_gap`
  - `test_open_gap_survives_outage_as_uncertain`
  - `test_four_minute_hole_is_not_an_outage`
  - `test_confidence_table`: one case per `reason`.
  - `test_evidence_fixed_at_opening`
  - `test_close_and_expire`, `test_type_change_still_closes`
  - `test_replay_and_restart_identical`, with a kill before, during and after an open gap.
- [ ] Generate the coverage file, leaving out gaps that overlap an outage. Implement. Run: they pass. Commit.

### Task 7: Dark gaps to the lake, and real data

**Files:** as Task 4, for `signal_ais_gap`, `dbt/models/fct_ais_gap.sql` and `darkgap_rules_version`; extend `docs/signals-2026-12.md`.

- [ ] Write the failing tests: `test_gap_events_fold_to_one_row`, `test_expired_gap_has_no_end`, plus those of Task 4 for this table.
- [ ] Add the dbt tests: unique (mmsi, gap_start), accepted confidence and reason, end after start, and **no gap whose silence before opening overlaps an AIS row of `source_gap`**. This last test has `severity: warn`: a loss in the archiver can create a `source_gap` row the live service never saw, and an error would block the whole nightly build. The engine tests and the run on 12-19 are the proof.
- [ ] Run 2026-12-18 to 20 locally. Expected: no gap opened from the outage of 12-19. Record gaps per day by confidence and compare them with Part 1.
- [ ] Run the four shards. Commit.

### Task 8: Compose, documents, draft PR

**Files:** modify `deploy/compose.yaml`; complete `docs/signals-2026-12.md`.

- [ ] Add both services with the `state` volume and `mem_limit: 256m`.
- [ ] Run the local stack: kill each service mid-stream with `docker kill`, restart it, and compare its output with an uninterrupted run. Record memory, lag, and snapshot size and duration.
- [ ] Complete the document: thresholds, known false positives, memory, lag, and the recompute procedure.
- [ ] Open the draft PR with `~/.claude/templates/pr.md`.

### Task 9: Deployment (separate approval)

- [ ] Ask the owner before each of these: syncing the code, rebuilding the `vigie` and `vigie-lake` images, recreating `lake-daemon` and `lake-web`, creating the topics, restarting the archiver, running the first recompute, starting the two services, and creating the two Kuma monitors.
- [ ] Start only the named services, with `docker compose up -d --no-deps <service>`. The ingesters share the `vigie:latest` image, so a plain `up -d` would recreate them and cut the feeds. They take the new image the next time they are recreated.
- [ ] Watch for 24 h. Record memory and lag in the document, and check that both tables fill and both heartbeats arrive.

## Decisions that need the owner's approval

1. Results travel through new `signal.*` topics and the existing archiver, which adds new `signal.*` prefixes to `vigie--raw`.
2. `h3` becomes a dependency of the main image.
3. Dark gaps cover ship types 60-89 only. Fishing, service, military, pleasure and unknown vessels are excluded.
4. All gaps are stored, including the low-confidence ones, which are about 85 % of the total.
5. Two more containers of 256 MB each.
6. Aircraft that lost GPS completely stay outside the jamming score, in their own column. Counting them as bad would raise flagged Baltic cell-hours from 57 to 307 in 36 h.
7. A gap opens after 120 min of silence.
8. The first recompute runs on vigie-node, with 512 MB and one of its two CPUs.
