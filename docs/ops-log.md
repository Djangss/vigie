# Vigie ops log

Running record of the data node: go-live, incidents, drills, changes. Newest entries at the bottom.
Times are UTC.

## 2026-11-16 18:06 — Go-live

- Node: Oracle A1 `vigie-node` (eu-paris-1), bootstrapped with `infra/oracle/bootstrap.sh`;
  admin over Tailscale only, public port 22 closed in Terraform.
- Stack: `deploy/compose.yaml` (Redpanda + ingest-ais, ingest-adsb, ingest-gdelt, archive).
- Kuma push monitors `vigie-ais`, `vigie-adsb`, `vigie-archive` (300 s) and `vigie-gdelt`
  (1200 s) resumed, all routed to ntfy.
- First minutes: AIS 4,407 msgs, ADS-B 4,540 msgs, first Parquet objects in `vigie--raw`
  after 273 s (raw.adsb 0.43 MB, raw.ais 0.33 MB). 0 restarts. Services 36–96 MiB of
  256 MiB, Redpanda 239 MiB.
- ADS-B saw 4 HTTP 429 and 4 timeouts in the first minutes; all recovered via backoff.

## 2026-11-16 ~18:10 — Incident: GDELT 404 from the node

- **Symptom:** `ingest-gdelt` got an empty 404 for the export file listed in
  `lastupdate.txt`; `vigie-gdelt` would have gone red. The same URL worked from THOR.
- **Cause:** `data.gdeltproject.org` is a CDN in front of a GCS bucket. The edge serving
  Oracle Paris returned a cached 404 for files published minutes earlier.
- **Fix:** read the bucket directly (`https://storage.googleapis.com/data.gdeltproject.org/`,
  `gcs_url()` in `src/vigie/ingest/gdelt.py`), with a test. Synced and rebuilt only
  `ingest-gdelt`: 1,396 rows within 5 s.
- **Impact:** no data lost; GDELT is a pull source and the state file only advances
  after delivery.
- **Lesson:** verify sources from the production network, not only from the dev box.

## 2026-11-16 21:11 — Drill: AIS ingestor outage

Goal: prove that a dead ingestor raises an alert and that recovery is visible.

| Step | Time | Result |
|---|---|---|
| `docker compose stop ingest-ais` | 21:11:17 | container stopped |
| Kuma `vigie-ais` PENDING | 21:16:08 | "No heartbeat in the time window" |
| Kuma `vigie-ais` DOWN | 21:21:08 | important event |
| ntfy alert | 21:21:09 | "vigie-ais Down [Uptime-Kuma]" |
| `docker compose start ingest-ais` | 21:21:48 | container started |
| Kuma `vigie-ais` UP | 21:22:49 | "OK" |
| ntfy recovery | 21:22:49 | "vigie-ais Up [Uptime-Kuma]" |

- **Time to alert: 9 min 52 s.** One 300 s interval without a push marks PENDING, and a
  second one marks DOWN, so the alert lands about 10 min after the first missed push.
- **Time to green after restart: 61 s** (first heartbeat after the first message).
- **Data loss:** AIS from 21:11:17 to ~21:21:48 (~10.5 min) is gone. aisstream.io is a live
  WebSocket with no replay, so any AIS outage is a permanent gap.
- **Follow-up (open):** 10 min to alert is acceptable for now. If AIS gaps start to matter,
  lower the interval or retry on `vigie-ais` and record gaps as data (e.g. a gap table).

## 2026-11-17 12:29 — Change: ADS-B source switched to adsb.fi

- `ingest-adsb` redeployed with the adsb.fi poller (PR #6). Before this, adsb.lol returned 429
  and hit its daily quota: 4 hours missing and 7 thin hours between 2026-11-16 23:00 and
  2026-11-17 12:00. That gap is permanent unless backfilled from adsb.lol dumps.
- Since the switch: 0 restarts, 0 log lines with 429, error or timeout in the 24 h before 2026-11-20 18:30.

## 2026-11-20 18:30 — 48 h volume measurement

- Window 2026-11-18 18:00 to 2026-11-20 18:00: 25.5 msgs/s, 0.18 GB/day compressed.
  Details in `docs/volume-2026-11.md`, decision in `docs/decisions/0001-stream-processor-and-query-engine.md`.
- Archive check over the whole run: 0 offset holes, 0.07 to 0.35 % duplicate offsets.
- The AIS drill gap only shows at minute grain, so freshness checks in P2 must use minutes, not hours.

## 2026-11-21 03:38 — Go-live: lakehouse (P2a)

- `lake-daemon` and `lake-web` redeployed at 03:38 UTC with `lake_failure_alert`: a failed `stage_job`
  or `dbt_job` run now pushes `status=down` to Kuma `vigie-lake` at once, with `msg=<job> failed`.
- Backfill `cazmiwnz`: 105 hourly partitions (2026-11-16 18:00 to 2026-11-21 02:00), 105 SUCCESS in
  77.4 min. Then `dbt_job` by hand: SUCCESS in 33 s. Counts, times and memory in `docs/lake-2026-11.md`.
- Reconciliation: every hour balances (`raw_unique = staged + excluded_privacy + skipped_type`), and the
  window totals equal raw_unique recomputed from `vigie--raw` for exactly 2026-11-16 18:00 to 2026-11-20
  18:00: ADS-B 3,072,432, AIS 4,911,518, GDELT 508,173. The higher totals in `docs/volume-2026-11.md`
  (+19,901 / +25,258 / +2,859) counted up to the 18:30:35 flush of 2026-11-20 hour 18.
- `lake.staged.source_gap` holds the AIS drill gap 2026-11-16 21:12–21:20 and the ADS-B hours
  2026-11-17 03, 05, 10 and 11 (00–59 each). It also holds 19 shorter ADS-B gaps from the adsb.lol
  period (2026-11-16 22:35 to 2026-11-17 12:28) and the go-live start minutes (18:00–18:04 ADS-B,
  18:00–18:05 AIS). These rows came from the backfill. Until the R19 fix below, a scheduled tick could
  never write a gap.
- First `maintenance_job`, 2026-11-21 03:30 UTC: SUCCESS in 33 s. Nothing expired or deleted. Snapshots
  per table: ais_position, ais_static and adsb_state 11 each (46 files kept), gdelt_event 12 (61),
  stage_log 112 (450). source_gap has 1 file kept and 0 snapshots.
- **Every `docker compose` command now needs `POSTGRES_PASSWORD` and `LAKEKEEPER_ENCRYPTION_KEY` in
  `deploy/.env`**, even for services that don't use them. The compose file requires both.
- `dim_vessel` flaps when two transponders share one MMSI. In the first hours, 90 MMSI had more than
  one version. Count versions as flapping, not as identity changes.
- A first drill attempt was aborted: `catalog` was stopped at 05:18:03 and started again at 05:18:29,
  before the 05:20 tick. Nothing failed.
- lake-daemon peaked at 1,945 MiB of its 2 GiB limit during the backfill. That is mostly page cache
  (anon 496 MiB after the runs), with 0 OOM kills. The limit stays.

## 2026-11-21 05:26 — Fix: source_gap persisted by the scheduled re-stage

- `minute_gaps` persisted an hour only when `hour + 1h <= now - 6h`, which is the H+7h tick. The trailing
  re-stage stages H for the last time at the H+6h:20 tick, so steady state never wrote a gap. The
  condition is now `hour + 6h <= now`. `lake-daemon` and `lake-web` redeployed at 05:26:27.
- Only the hours 2026-11-20 21:00 to 23:00 have unpersisted gaps: their last scheduled re-stage ran
  before the fix. Earlier hours were persisted by the backfill, and 2026-11-21 00:00 by the manual run.
  A backfill of those three hours would add them.

## 2026-11-21 06:18 — Drill: catalog outage

Goal: prove that a lake failure raises an alert at once and that staging recovers.

| Step | Time | Result |
|---|---|---|
| `docker compose stop catalog` | 06:18:35 | container stopped |
| :20 tick, 6 `stage_job` runs (hours 00 to 05) | 06:20:07 to 06:21:02 | all FAILURE (catalog unreachable) |
| Kuma `vigie-lake` PENDING | 06:20:28 | push `stage_job failed` (retry 1 of 1) |
| Kuma `vigie-lake` DOWN | 06:20:28 | important event, `stage_job failed`: ntfy alert |
| Kuma `vigie-lake` "No heartbeat in the time window" | 06:39:00 | still DOWN |
| `docker compose start catalog` | 06:49:48 | healthy at 06:49:59 |
| manual `stage_job` 2026-11-21-00:00 | 06:50:07 to 06:50:43 | SUCCESS (this hour had left the trailing window) |
| 07:20 tick, 6 `stage_job` runs (hours 01 to 06) | 07:20:09 to 07:24:22 | all SUCCESS: hours 01 to 05 re-staged, Kuma push withheld (failures < 75 min old) |
| Kuma `vigie-lake` "No heartbeat in the time window" | 07:54:00 | still DOWN |
| 08:20 tick, first run SUCCESS | 08:20:06 to 08:20:46 | heartbeat pushed |
| Kuma `vigie-lake` UP | 08:21:14 | important event, "OK": ntfy recovery |

- **Time to alert: 1 min 53 s** from the stop, and about 20 s after the first failed run. The failure
  sensor pushes DOWN at once. On missed pushes alone (4,500 s interval, 1 retry), Kuma would have taken
  about 2.5 h to go DOWN.
- Catalog stayed down 31 min, longer than planned (a watch-script bug). Raw data is unaffected: staging
  reads the immutable raw bucket, so a catalog outage only delays the lake.
- **Time to green after restart: 1 h 31 min** (06:49:48 to 08:21:14). The data was back at 07:24, but
  `lake_heartbeat` withholds pushes for 75 min after the last failed run (06:21:02). So the first push
  came at the 08:20 tick. All 24 `stage_job` runs from 07:20 to 10:24 succeeded, and Kuma has stayed UP
  (as of 10:24).
- Hour 2026-11-21-00:00 failed at its last trailing tick (06:20), so only the manual run re-staged it.
  After an outage longer than one tick, re-run the hour that left the trailing window by hand, or backfill.
  Since #9 the manual step is no longer needed (see Recovery notes).

## Recovery notes: lake alerts and rebuilds

- An hour whose `stage_job` runs all failed while in the 6 h trailing window is re-requested by
  `stage_schedule` at every tick until it stages, as long as it is less than 24 h old (#9). An hour that keeps
  failing keeps Kuma `vigie-lake` DOWN through `lake_failure_alert`. Past 24 h, backfill it by hand.
- After a `dbt_job` failure, Kuma `vigie-lake` stays DOWN until the next success. Re-run `dbt_job` by hand
  to clear it.
- Rebuild and restart the lake services (Dagster code location) with
  `docker compose -f deploy/compose.yaml up -d --build lake-daemon lake-web`.

## 2026-11-24: adsb.lol history backfill of the 2026-11-16/17 ADS-B gap (P2b)

| Step | When (UTC) | Result |
|---|---|---|
| Converter on THOR (`ops/adsblol_history.py --tar-glob`, both releases in parallel) | 2026-11-24 | 13 files, 433,725 rows, 25.0 MB; 257 s (11.16) and 391 s (11.17) |
| Upload (`vigie.lake.upload_history`, one-off `lake` tools container) | 2026-11-24 | 13 objects under `vigie--raw/history.adsb/`. Rerun on 2026-11-27: `uploaded 0, already present 13` |
| Dagster backfill `tvzzfitu` of `history_job`, 27 partitions | 14:50:05 to 14:54:58 | 27 SUCCESS, 3 to 10 s each, `reconciles` passed |
| Manual `dbt_job` | 14:56:01 | FAILURE after 217 s: OOM at the 2 GiB lake-daemon limit |
| lake-daemon raised to 3 GiB, `up -d --build lake-daemon lake-web` | 2026-11-24 | scheduled `dbt_job` SUCCESS from 2026-11-25 02:00 (127 to 159 s) |

Rerun procedure for another window (for example a pre-launch baseline):
1. On THOR, once per release day: `uv run python ops/adsblol_history.py --release <tag> --start <ISO>Z --end <ISO>Z --out ~/vigie-history/out`
   (see the script's docstring for `--tar-glob`). Delete the tarballs afterwards.
2. `scp -r ~/vigie-history/out ubuntu@vigie-node:/home/ubuntu/history-in`, then check on the node that
   `find /home/ubuntu/history-in -name '*.parquet'` paths start with `history.adsb/dt=`.
3. `docker compose -f deploy/compose.yaml --profile tools run --rm -v /home/ubuntu/history-in:/in:ro lake -m vigie.lake.upload_history /in`.
   It prints `uploaded N, already present M`. Write-once: a rerun uploads nothing. Then `rm -r /home/ubuntu/history-in`.
4. Launch a Dagster backfill of `history_job` over the window's hourly partitions.
5. Add a row for the new window to `dbt/seeds/adsb_history_window.csv` (the macro accepts several rows; inside a
   window dbt reads history only, so never cover hours where live data is better). Rsync, then
   `up -d --build lake-daemon lake-web` (the image copies `dbt/`), then run `dbt_job` by hand.

## 2026-12-22: FRED refuses the daily fetch for days at a time

`reference_job` failed on 18 of 33 runs between 2026-11-21 and 2026-12-21, always in `ref_fred`.
`ref_opensanctions` succeeded in every run.

| Runs (16:30 UTC) | Failure in `ref_fred` |
|---|---|
| 2026-11-26 | S3 `NETWORK_CONNECTION` error while listing the raw key |
| 2026-11-28 to 2026-12-11 (14 days) | FRED read timeout after 60 s |
| 2026-12-19 to 2026-12-21 (3 days) | FRED 403 Forbidden, at once |

- **Impact:** no price snapshot for those 18 days. `fct_price` reads the latest snapshot, which holds the full
  series, so prices recover on the next success. Only the daily vintages are lost. Do not backfill them: today's
  file is not what FRED served on those dates.
- **Cause:** filtering on FRED's side; the exact trigger is not proven. On 2026-12-22 around 11:00 UTC, `curl` from
  the node with the agent `vigie/0.1` hung 3 times out of 3 and with `python-httpx/0.28.1` got 200 3 times out of 3.
  `httpx` in the lake container got 200 with both agents.
- **Mitigation:** `ref_fred` and `ref_opensanctions` now send the default `httpx` agent. The retries of 85deca6
  (about 14 min in total) only help with short failures such as 2026-11-26. Longer retries are not an option: with
  `max_concurrent_runs: 1`, a waiting run blocks staging.
- **If the failures continue:** use the official FRED API, which needs a free key.
