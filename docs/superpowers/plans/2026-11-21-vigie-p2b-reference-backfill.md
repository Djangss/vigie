# Vigie P2b: Reference Sources, ADS-B Gap Backfill, Terraform Buckets Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the reference context the agents need (sanctioned vessels, energy prices, ports), fill the permanent ADS-B gap of 2026-11-16 23:00 to 2026-11-17 12:00 UTC from adsb.lol history, and put both storage buckets under Terraform.

**Architecture:**
- Reference sources are daily Dagster assets. Each run first archives the downloaded file write-once under `vigie--raw/reference/`, then appends a snapshot to Iceberg tables in `lake.reference`.
- The World Port Index changes yearly and NGA blocks automated downloads, so it is a committed dbt seed.
- The ADS-B backfill runs on THOR. A converter streams the adsb.lol `globe_history_2026` day tarballs, filters them to the live ingest's footprint, and writes raw-shaped Parquet in the archive's layout. The node uploads those files to a new topic-shaped prefix, `history.adsb`.
- The existing staging code stages that prefix into `lake.staged.adsb_history`. dbt takes history instead of live for the gap window.
- Terraform imports the two existing buckets with the MinIO provider, which is the route Hetzner documents.

**Tech Stack:** P2a stack (DuckDB 2.0, Lakekeeper, Dagster 1.13, dbt-duckdb 1.11), plus Terraform with the `aminueza/minio` provider (THOR only) and the Python stdlib `tarfile`, `gzip` and `csv` for the converter and the parsers.

**Spec:** `docs/superpowers/specs/2026-11-16-vigie-design.md`:
- §2 G1: GDELT plus economic/sanctions reference data.
- §3 data sources and licensing.
- §5 IaC.
- §6 raw data is immutable and kept.

Other inputs:
- the P2b stub at the end of `docs/superpowers/plans/2026-11-20-vigie-p2a-lakehouse.md`;
- `docs/volume-2026-11.md` (the ADS-B gap);
- ADR 0002.

**Issue:** #11, branch `11-p2b-reference-backfill-terraform`.

**Out of scope:**
- Cloudflare DNS (P4 needs the hostname).
- A pre-launch ADS-B baseline. The converter takes any window, but this plan runs only the gap.
- Satellite AIS.
- Issue #9.

## Global Constraints

- Node limits are unchanged: `lake-daemon` 2g (**deviation, 2026-11-24: raised to 3g after `dbt_job` was OOM-killed at 2g with the history union; needs the owner's OK**), DuckDB `memory_limit='1GB'`, `threads=2`. The converter and Terraform run on THOR, never on the node.
- Cost cap: about €12/month. Today it is €6.49. P2b adds about 0.1 GB of objects, so it costs nothing extra.
- Raw stays immutable. No existing object in `vigie--raw` is ever modified or deleted.
  - New objects are allowed only under the new prefixes `reference/` and `history.adsb/`.
  - They are written through `put_once`, which refuses an existing key.
  - Staging keeps its read-only use of raw.
- Secrets:
  - THOR holds no S3 keys on disk. Uploads to the buckets run on the node, with `/opt/vigie/deploy/.env` read by a one-off `lake` tools container.
  - Terraform reads keys from the environment variables `MINIO_USER` and `MINIO_PASSWORD`, which the user exports in the shell only. Never write them to `terraform.tfvars` or any file.
  - Never print secrets.
- Never run `infra/oracle/bootstrap.sh`. Never overwrite the node's `.env`. Never touch the P1 services or rebuild `vigie:latest`.
- Sync to the node only with this command (no `--delete`):
  `rsync -a --exclude .git --exclude .venv --exclude .superpowers --exclude __pycache__ --exclude .pytest_cache --exclude deploy/.env --exclude 'infra/oracle/*' --exclude 'infra/storage/.terraform' --exclude 'infra/storage/*.tfstate*' --exclude ops/data /home/djg/Project/vigie/ ubuntu@vigie-node:/opt/vigie/`
- Licensing, recorded in `docs/sources.md`:
  - adsb.lol history: ODbL 1.0, with attribution.
  - OpenSanctions: CC BY-NC 4.0, non-commercial. Confirm it on opensanctions.org/licensing in Task 2.
  - NGA World Port Index: US Government work, public domain.
  - FRED series: the source is EIA, which is public domain.
  - Raw feeds are never redistributed.
- Anti-goal: no tracking of private individuals.
  - History aircraft with the PIA or LADD flag (`dbFlags & 12`) are excluded at staging and counted, as for live.
  - The converter never writes `ownOp`.
- Times are UTC everywhere.

## Invariants (Tasks 2 to 5)

- **Write-once raw.** `put_once(fs, path, data: bytes) -> bool` writes and returns True, or returns False when the key already exists, without writing. A re-run is therefore a no-op and not a failure.
- **History envelope.** A history object has the live archive schema (`ingested_at, key, value, partition, offset`). In each row:
  - The envelope is `{"v":1, "source":"adsb.lol-history", "ingested_at":<point time>, "payload":{...}}`. `ingested_at` is the observation time, because there was no live ingest.
  - So `ingest_hour` equals the event hour, and the hour-scoped dedupe still holds.
  - Each release run is clipped to its own UTC day ∩ the window. `partition` = the day as `YYYYMMDD` (e.g. `20261117`), which never collides with live Kafka partitions or with another release. `offset` = the row's position in that run's output, ordered by (`point_time`, `hex`), so a re-run of the same input gives the same offsets.
- **History payload** has the live adsb.fi shape, so `select_sql("adsb_state", ...)` parses it unchanged: `{"url":"adsblol-history://<release tag>" (with the suffix `/v2/mil` when `dbFlags & 1`, so staging sets `feed = 'mil'` as for live), "now":<point time ms>, "ac":{hex, flight, r, t, desc, category, dbFlags, lat, lon, alt_baro, alt_geom, gs, track, squawk, nic, nac_p, sil, gva, nic_baro, seen_pos: 0}}`. `alt_baro` keeps the string `"ground"`.
- **One source per hour in the modeled layer.** The seed `adsb_history_window.csv` (`start,end`) holds `2026-11-16 23:00:00+00,2026-11-17 12:00:00+00`. Inside that half-open window, `fct_aircraft_state` and `dim_aircraft` read `adsb_history` only. Outside it, they read `adsb_state` only.
- **Reference snapshots.** Each reference row carries `snapshot_date DATE` (the UTC run date). An asset inserts only when there is no row for that `snapshot_date`, so a re-run on the same day adds nothing, with no DELETE or MERGE on Iceberg.

## Review Focus

1. **A trace point whose details object (index 8) is null.** The converter carries forward the last non-null details from the same aircraft file, such as flight and squawk. It never emits a payload that drops the flight once it has been seen. Test: Task 4, `test_details_carried_forward`.
2. **`alt_baro` as the string `"ground"` in a trace.** The payload keeps `"ground"`, and staging gives `on_ground = true` and `alt_baro_ft = NULL`. Tests: Task 4, `test_ground_altitude_kept`, and Task 5, `test_history_ground_staged`.
3. **A history aircraft with dbFlags 8 (LADD).** It is in the raw-shaped output, absent from `adsb_history`, and counted in `excluded_privacy`. Test: Task 5, `test_history_privacy_excluded`.
4. **A FRED observation `"."` or empty.** It is skipped and never fails a cast. A re-run on the same day inserts 0 rows. Tests: Task 2, `test_fred_missing_value_skipped` and `test_reference_rerun_same_day`.
5. **OpenSanctions `imo` like `IMO9427366`, or an `mmsi` with several `;`-separated values.** `imo` becomes BIGINT `9427366`, and the row explodes to one row per MMSI. A row with neither value is still kept, with NULLs. Test: Task 2, `test_opensanctions_ids_parsed`.

---

### Task 1: Terraform for the two buckets

**Files:**
- Create: `infra/storage/main.tf`
- Create: `infra/storage/.gitignore` (same content as `infra/oracle/.gitignore`)
- Create: `infra/storage/README.md` (5 lines: which env vars to export, the import commands, and that state is local)

**Interfaces:**
- Produces two providers. Both are `aminueza/minio`: copy the provider block from Hetzner's guide "Creating a Bucket via MinIO Terraform Provider" (docs.hetzner.com) and pin the version it uses. Do not write it from memory:
  - `minio.fsn1` on `fsn1.your-objectstorage.com`;
  - `minio.nbg1` on `nbg1.your-objectstorage.com`.
- Produces two resources:
  - `minio_s3_bucket.raw` (`bucket = "vigie--raw"`, provider `minio.fsn1`);
  - `minio_s3_bucket.lake` (`vigie--lake`, `minio.nbg1`).
  - Both have `acl = "private"` and `lifecycle { prevent_destroy = true }`.
- Not managed: ACL changes beyond private, lifecycle rules, bucket policies. Hetzner's MinIO compatibility has gaps there, so leave them out.

Human prerequisite: in a THOR shell, the user exports `MINIO_USER` and `MINIO_PASSWORD` (the Hetzner S3 keys). They are never written to a file.

- [x] **Step 1:** Write `main.tf`, then run `terraform init` and `terraform validate`. Expected: `Success! The configuration is valid.`
- [ ] **Step 2:** Import both buckets: `terraform import minio_s3_bucket.raw vigie--raw` and `terraform import minio_s3_bucket.lake vigie--lake`.
- [ ] **Step 3:** Run `terraform plan`. Expected: `No changes.` If the plan wants to change an attribute, set that attribute to the imported value. Never apply a change to a live bucket.
- [ ] **Step 4:** Check that `terraform plan -destroy` fails with `Instance cannot be destroyed`. This proves `prevent_destroy`.
- [ ] **Step 5:** `git status` shows no `*.tfstate` and no `.terraform/`. Commit `infra(storage): terraform for the raw and lake buckets (imported, prevent_destroy)`.

### Task 2: Write-once raw and the reference assets (OpenSanctions, FRED)

**Files:**
- Create: `src/vigie/lake/reference.py`
- Create: `config/reference.yaml`
- Create: `docs/sources.md`
- Modify: `src/vigie/lake/defs.py`, `src/vigie/lake/catalog.py` (`ensure_namespaces` adds `lake.reference`), `docs/decisions/0002-iceberg-catalog.md` (a short section saying that lake code now writes new objects to `vigie--raw`, only under `reference/` and `history.adsb/` and only through `put_once`; the shared S3 keys mean this rule is enforced by code, not by permissions)
- Test: `tests/lake/test_reference.py`, `tests/lake/test_defs.py`

**Interfaces:**
- Consumes:
  - `connect(settings)` and `ensure_namespaces(con)` (`catalog.py`);
  - `s3_filesystem(settings)` (`src/vigie/__main__.py`), which is pinned to the raw endpoint `S3_ENDPOINT`;
  - `_push` and the `lake_failure_alert` sensor (`defs.py`).
- Produces in `reference.py`:
  - `put_once(fs: FileSystem, path: str, data: bytes) -> bool`.
  - `parse_opensanctions(csv_text: str, snapshot_date: date) -> list[dict]`. Keys: `snapshot_date, entity_id, entity_type, caption, imo BIGINT|None, mmsi BIGINT|None, flag, countries, risk, datasets, url`. One row per MMSI.
  - `parse_fred(csv_text: str, series_id: str) -> list[dict]`. Keys: `series_id, obs_date DATE, value DOUBLE`. Rows whose value is `"."` or empty are dropped.
  - `load_snapshot(con, table: str, rows: list[dict], snapshot_date: date) -> int`. It creates `lake.reference.<table>` if absent, inserts only when that `snapshot_date` is absent, and returns the number of rows inserted.
- Tables:
  - `lake.reference.sanctioned_vessel`, with the OpenSanctions keys above;
  - `lake.reference.price_series` (`snapshot_date, series_id, obs_date, value`). Every snapshot holds the full series; the models pick the latest snapshot.
- `config/reference.yaml`:
  - `opensanctions_url: https://data.opensanctions.org/datasets/latest/maritime/maritime.csv` (it redirects to a dated artifact, so follow redirects);
  - `fred_series: [DCOILBRENTEU, DCOILWTICO, DHHNGSP]`, fetched from `https://fred.stlouisfed.org/graph/fredgraph.csv?id=<id>` (keyless).
- Raw archive paths:
  - `vigie--raw/reference/opensanctions_maritime/dt=YYYY-MM-DD/maritime.csv`;
  - `vigie--raw/reference/fred/dt=YYYY-MM-DD/<series>.csv`.
- Dagster:
  - Assets `ref_opensanctions` and `ref_fred`, which are not partitioned.
  - `reference_job` with `reference_schedule` at `30 16 * * *` UTC. OpenSanctions publishes about 15:00 UTC, and FRED posts the previous day's prices by then.
  - Add `reference_job` to `lake_failure_alert`'s `monitored_jobs`.
  - HTTP uses `httpx` with `follow_redirects=True` and a 60 s timeout. A non-200 response raises, so the run fails and alerts.
  - The User-Agent is the generic `vigie/0.1`, without personal contact details.

- [x] **Step 1: Failing tests:**
  - `test_put_once_refuses_existing`: a second call returns False and leaves the content unchanged. Use a local `pyarrow.fs.LocalFileSystem`.
  - `test_opensanctions_ids_parsed`: the input row `"VESSEL","X","IMO9427366",...,"mmsi":"273111111;273222222"` gives 2 rows with imo `9427366`, and a row with neither ID gives 1 row with NULLs.
  - `test_fred_missing_value_skipped`: the lines `.` and empty are dropped, and `92.90` stays.
  - `test_reference_rerun_same_day`: on a local DuckDB file catalog, `load_snapshot` returns N the first time and 0 the second time on the same date.
  - In `test_defs.py`, `reference_job` is in the failure sensor and `reference_schedule` is `30 16 * * *`.
- [x] **Step 2:** Run `uv run pytest tests/lake/test_reference.py tests/lake/test_defs.py -q`. Expected: the new tests FAIL.
- [x] **Step 3:** Implement `reference.py`, the assets, the job, the schedule and the sensor wiring. Each asset does:
  1. fetch;
  2. `put_once` to raw (a False result is logged as "already archived");
  3. parse;
  4. `load_snapshot`;
  5. return metadata `rows_inserted` and `archived` (bool).
- [x] **Step 4:** Run the full suite with `uv run pytest -q`. Expected: everything passes.
- [x] **Step 5:** Confirm the licences at opensanctions.org/licensing and adsb.lol/docs/open-data. Write `docs/sources.md` with one row per source: URL, licence, attribution text, refresh cadence, and where it lands.
- [x] **Step 6:** Deploy:
  - Rsync, then `docker compose -f deploy/compose.yaml up -d --build lake-daemon lake-web`.
  - Launch `reference_job` by hand once.
  - Check that `lake.reference.sanctioned_vessel` and `price_series` have rows, and that both raw objects exist.
  - Launch it a second time: `rows_inserted` = 0 and `archived` = false.
- [x] **Step 7:** Commit `feat(lake): reference sources (OpenSanctions maritime, FRED energy) with write-once raw archive`.

### Task 3: Reference models and the World Port Index seed

**Files:**
- Create: `dbt/seeds/dim_port.csv`, `ops/wpi_seed.py`
- Modify: `.gitignore` (add `ops/data/`)
- Create: `dbt/models/dim_sanctioned_vessel.sql`, `dbt/models/fct_price.sql`
- Modify: `dbt/models/sources.yml` (source `reference` with `sanctioned_vessel` and `price_series`), `dbt/models/schema.yml`
- Test: `tests/lake/test_dbt.py` (local target)

**Interfaces:**
- `ops/wpi_seed.py <UpdatedPub150.csv> > dbt/seeds/dim_port.csv`:
  - Output columns: `wpi_number INT, port_name, country_code, lat DOUBLE, lon DOUBLE, harbor_size, harbor_type, region`.
  - `region` uses the same `config/regions.yaml` tagging as staging (`regions_sql.region_case` logic in Python, first match in order, else `outside`).
  - Only ports inside a focus-region bbox are kept, which keeps the seed small.
- `dim_sanctioned_vessel`: the latest `snapshot_date` of `sanctioned_vessel`. Keys `imo` and `mmsi`, plus `caption, flag, risk, datasets, snapshot_date`.
- `fct_price`: the latest snapshot of `price_series`, one row per `(series_id, obs_date)`, as `value`.
- The tests in `schema.yml`:
  - `dim_port.wpi_number` unique and not_null;
  - `fct_price` unique on `(series_id, obs_date)`;
  - `dim_sanctioned_vessel` has at least one of `imo`, `mmsi` not null. This is a custom test, or `dbt_utils`-free SQL in `tests/`.

Human prerequisite: the user downloads `UpdatedPub150.csv` in a browser from msi.nga.mil/Publications/WPI and puts it in `ops/data/` (gitignored). Only the derived seed is committed.

- [x] **Step 1: Failing tests.** In `test_dbt.py` (local target, with fixture tables in `reference`):
  - `test_dim_sanctioned_vessel_latest_snapshot`: two snapshots, and only the newest one is in the model.
  - `test_fct_price_latest_snapshot`.
  - A unit test for `wpi_seed` on a 3-row CSV with one port per region outcome.
- [x] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement the models and `wpi_seed.py`, generate the seed, and check that it has ports in all 5 regions. **Open (2026-11-27): `UpdatedPub150.csv` not downloaded yet, `dim_port.csv` is header only.**
- [ ] **Step 4:** `uv run pytest -q` passes. On the node, a manual `dbt_job` gives SUCCESS, and `modeled.duckdb` has `dim_port`, `dim_sanctioned_vessel` and `fct_price`.
- [x] **Step 5:** Join check. Count the `dim_vessel` IMO and MMSI values that match `dim_sanctioned_vessel`, and record the number for the lake doc. It is the first real signal of sanctioned-vessel presence in the focus regions.
- [x] **Step 6:** Commit `feat(dbt): sanctioned vessels, energy prices and World Port Index seed`.

### Task 4: adsb.lol history converter (THOR)

**Files:**
- Create: `ops/adsblol_history.py`
- Test: `tests/test_adsblol_history.py`, with a fixture `tests/fixtures/trace_full_sample.json.gz` (hand-made, 2 aircraft)

**Interfaces:**
- CLI: `python ops/adsblol_history.py --release v2026.11.16-planes-readsb-prod-0 --start 2026-11-16T23:00Z --end 2026-11-17T12:00Z --out <dir> [--tar-glob '<dir>/*.tar.*']`.
  - Without `--tar-glob`, it downloads the release assets with `gh release download --repo adsblol/globe_history_2026 <tag>` into a scratch dir.
  - It concatenates the split parts (`.tar.aa`, `.tar.ab` ...) as one stream into `tarfile.open(mode="r|")`, so the multi-GB tar is never extracted to disk.
  - Run it once per release day that covers the window: 2026-11-16 and 2026-11-17.
- `iter_points(trace: dict) -> Iterator[dict]` yields history payloads in the invariant shape.
  - It uses the readsb trace format: top-level `icao, r, t, desc, dbFlags, timestamp`. Each point is `[dt_s, lat, lon, alt_baro|"ground", gs, track, flags, vrate, details|null, src_type, alt_geom, ...]`, and `details` holds `flight, squawk, category, nic, nac_p, sil, gva, nic_baro`.
  - Confirm the format on one real file in Step 1, before you write code. If it differs, the real file wins: update this list in the plan in the same commit.
  - **Confirmed by the 2026-11-24 spike** (readsb 3.16.15, members `./traces/<xx>/trace_full_<icao>.json`, gzip):
    - Every point has 14 fields: `[dt_s, lat, lon, alt_baro|"ground"|null, gs, track, flags, vrate, details|null, src_type, alt_geom, geom_rate, ias, roll]`. All ~238M points across the 3 releases have this length.
    - `details` is null on about 75 % of points, so carrying it forward matters. When present, it holds the 8 keys listed above plus about 30 others (`type`, `rc`, `nav_*`, `emergency` ...). The converter ignores the extras.
    - Top-level keys: `icao, r, t, desc, dbFlags, ownOp, year, noRegData, version, timestamp, trace`. `ownOp` is on about half the traces, and the converter drops it. `dbFlags` is missing on about 16 % of traces, so it defaults to 0.
    - `alt_baro` is null on 0.06 % of points (staging casts it to NULL).
    - Release `v2026.11.16-…` covers 2026-11-16 00:00 to 2026-11-17 00:00 and holds the 23:00 gap hour. `v2026.11.17-…` holds 00:00 to 11:00.
    - Release choice: **`prod-0`**. On 2026-11-16, `staging-0` has 27,958 traces against 68,052 for `prod-0`. Its Baltic aircraft are a strict subset (0 only in staging, 1,413 only in prod). Per-minute coverage is identical where both have the aircraft, except for 1 aircraft, and it holds 1 truncated gzip member (`trace_full_c080dc.json`).
    - `flags` (`p[6]`), from readsb `README-json.md`: `&1` means no position in the 20 s before this point (the point is real, so keep it). `&2` means a new leg starts. `&4` means vrate is geometric. `&8` means `p[3]` is **geometric** altitude, not baro. Set it on about 80k points per day (flags 8 and 12).
    - So when `flags & 8` is set and `p[3] != "ground"`, `iter_points` sets `alt_baro` to None and never puts geometric altitude in it. When `alt_geom` (`p[10]`) is null, it takes `p[3]`. Uploads are write-once, so fix this before Step 4.
    - `iter_traces` must skip and count a member that fails to decompress, not crash. One full streaming pass takes about 285 s per release on THOR.
- `keep(payload, regions) -> bool`. It keeps a point that is inside any `adsb_points` circle (haversine, radius in nm), or a point with `dbFlags & 1` (military, global like the live `/v2/mil` feed).
- `downsample`: one point per `(hex, 60 s bucket)`, the first one in the bucket. This matches the live mil poll cadence.
- Output: `write_hours(points, out_dir) -> list[Path]`. It writes one zstd Parquet per hour at `<out>/history.adsb/dt=YYYY-MM-DD/hour=HH/adsblol-<release>.parquet`, with the archive schema and the invariant offsets. The name is deterministic, so a re-upload is refused by `put_once`.
- It never writes `ownOp`. A trace that has it simply drops it.

- [x] **Step 1: Spike.**
  - Download `v2026.11.16-…-prod-0` and `v2026.11.17-…-prod-0` (about 3.5 GB each) on THOR and stream them.
  - Print the keys of one `trace_full_*.json` and its first 3 points.
  - For each release, print the min and max point time, and confirm which release holds 2026-11-16 23:00.
  - For 20 aircraft seen in the Baltic circle, compare the point counts in `prod-0` and `staging-0`. If `staging-0` adds receivers that `prod-0` lacks, choose the release from the numbers, not from the name, and record the choice in the plan.
  - Record the confirmed point layout in the plan's Interfaces above, and build the fixture from it with 2 aircraft: one civil inside the Baltic circle with a null details point and a `"ground"` point, and one with `dbFlags` 8.
- [x] **Step 2: Failing tests:**
  - `test_details_carried_forward`: this includes a trace whose first points have null details, as real traces do. Expected: null fields, no error.
  - `test_geometric_alt_flag`: a point with `flags & 8` gives `alt_baro` None.
  - `test_corrupt_member_skipped`: a truncated gzip member is counted and skipped, and the next member is still read.
  - `test_ground_altitude_kept`
  - `test_keep_circle_and_mil`: one point outside every circle without the mil flag is dropped, and one military point is kept anywhere.
  - `test_downsample_60s`
  - `test_offsets_deterministic`: two runs give identical `(ingested_at, offset)`.
  - `test_no_ownop`
  - `test_window_half_open`: a point at `--end` is excluded.
  - `test_two_releases_no_offset_overlap`: two releases whose traces overlap midnight give disjoint `(partition, offset)` keys, and each point lands in exactly one release's output (its own UTC day).
- [x] **Step 3:** Run them. Expected: FAIL. Then implement them and make them pass. Run the full suite.
- [x] **Step 4:** Run the converter for both release days over the gap window.
  - **Result (2026-11-24, THOR, `prod-0`, `--tar-glob`):**
    - 13 hourly files: 2026-11-16 23 and 2026-11-17 00 through 11. 0 unreadable members.
    - 433,725 rows, 6,273 distinct aircraft, 25.0 MB.
    - Per hour: 24,848 to 45,222 rows, 1,105 to 1,912 aircraft, 4,521 to 10,000 mil rows.
    - Offsets are contiguous within each release: 0 to 28,262 for 11.16 and 0 to 405,461 for 11.17.
    - Wall time: 257 s for 11.16 and 391 s for 11.17, run in parallel.
    - The tarballs were deleted afterwards.
  - Record the rows per hour, the distinct aircraft, the output size, and the wall time.
  - Delete the downloaded tarballs afterwards.
  - Expected: 13 hourly files (2026-11-16 23 through 2026-11-17 11). If an hour has 0 rows, stop: the footprint filter is wrong.
- [x] **Step 5:** Commit `feat(ops): adsb.lol history converter to raw-shaped Parquet`.

### Task 5: Stage the history, use it in the modeled layer, go-live record

**Files:**
- Modify: `src/vigie/lake/staging_sql.py` (`TABLES` gains `"adsb_history": "history.adsb"`; `_cols`, `_taken` and `excluded_sql` treat `adsb_history` like `adsb_state`), `src/vigie/lake/defs.py`
- Create: `src/vigie/lake/upload_history.py`, `dbt/seeds/adsb_history_window.csv`
- Modify: `dbt/models/fct_aircraft_state.sql`, `dbt/models/dim_aircraft.sql`, `dbt/models/sources.yml`, `docs/lake-2026-11.md`, `docs/ops-log.md`, `docs/superpowers/plans/2026-11-20-vigie-p2a-lakehouse.md` (stub pointer)
- Test: `tests/lake/test_staging_sql.py`, `tests/lake/test_stage.py`, `tests/lake/test_dbt.py`, `tests/lake/test_defs.py`

**Interfaces:**
- Consumes:
  - `stage_hour(con, "history.adsb", hour, raw_root="s3://vigie--raw")`, which is unchanged: `raw_glob` gives `s3://vigie--raw/history.adsb/dt=…/hour=…/*.parquet`;
  - `put_once` (Task 2);
  - `HOURLY` and `_checks` (`defs.py`).
- Dagster:
  - Asset `staged_adsb_history` (`_staged("history.adsb")`) on `HOURLY`, with checks `reconciles` and `no_duplicate_offsets` only. The minute-gap, volume and drift checks do not apply to history.
  - `history_job` with no schedule. It is run by a Dagster backfill over the window's 13 partitions.
  - Add `history_job` to `lake_failure_alert`.
  - `stage_job` and `lake_heartbeat` stay unchanged.
- `python -m vigie.lake.upload_history <dir>` runs in a one-off `lake` tools container on the node. It lives in `src/` because the `lake` image copies `src`, `config` and `dbt` but not `ops/`. It calls `put_once` for each file into `vigie--raw`, and prints counts only: `uploaded`, `already present`.
- dbt:
  - `fct_aircraft_state` = (`adsb_state` outside the window) UNION ALL (`adsb_history` inside the window), plus a column `source` (`live` | `history`). The dedupe stays as it is today.
  - `dim_aircraft` reads the same union.
  - The window comes from the seed via `ref('adsb_history_window')`.

- [x] **Step 1: Failing tests:**
  - `test_history_select_same_columns`: `select_sql("adsb_history")` has the same columns as `adsb_state`.
  - `test_history_ground_staged`
  - `test_history_privacy_excluded`: on a local raw fixture written by the Task 4 converter, the dbFlags-8 aircraft is absent from the table, and the balance `raw_unique == staged + excluded_privacy + skipped_type` holds.
  - `test_fct_one_source_per_hour`: in dbt, with fixture rows of both sources in one window hour and one outside hour, each hour has a single source.
  - In `test_defs.py`, `history_job` is in the failure sensor and has no schedule.
- [x] **Step 2:** Run them. Expected: FAIL. Then implement them and make them pass. Run the full suite.
- [x] **Step 3: Deploy and upload.**
  - Rsync the code, then `up -d --build lake-daemon lake-web`.
  - `scp -r` the Task 4 output to `/home/ubuntu/history-in/` on the node. `/data/lake` is a named volume, not a host path.
  - Run `docker compose -f deploy/compose.yaml --profile tools run --rm -v /home/ubuntu/history-in:/in:ro lake -m vigie.lake.upload_history /in` (the `lake` entrypoint is already python). Expected: `uploaded 13`. Afterwards, delete `/home/ubuntu/history-in`.
  - Run it a second time. Expected: `already present 13`.
- [x] **Step 4: Stage.**
  - Run a Dagster backfill of `history_job` over 2026-11-16-23:00 to 2026-11-17-11:00.
  - Every partition succeeds, and the `reconciles` check passes on every hour.
  - Record raw_unique, staged, excluded_privacy and skipped_type per hour.
- [x] **Step 5: Model.**
  - Run `dbt_job` by hand. Expected: SUCCESS.
  - In `fct_aircraft_state`, every hour from 2026-11-16 23:00 to 2026-11-17 11:00 has rows with `source = 'history'` and none with `live`.
  - The hours on either side have `live` only.
  - Compare the history hourly counts with the median live hour from `docs/volume-2026-11.md`, and explain the ratio. History is denser (60 s buckets against the 120 s point polls), and adsb.lol has a different receiver network.
- [x] **Step 6: Docs.**
  - `docs/lake-2026-11.md` gets a section "Reference data and ADS-B gap backfill": row counts, the sanctions join count from Task 3, history per hour, and the density caveat.
  - `docs/ops-log.md` gets an entry with the commands, timings, and the rerun procedure: run the converter with a new window, upload, backfill `history_job`, and extend the seed window.
  - The P2a plan's stub points to this plan.
- [x] **Step 7:** Commit `feat(lake): stage adsb.lol history and fill the 2026-11-17 ADS-B gap`. Do not push. The controller opens the PR with `Closes #11` after the final review.
