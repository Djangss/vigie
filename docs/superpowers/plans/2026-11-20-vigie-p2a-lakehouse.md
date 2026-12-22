# Vigie P2a — Lakehouse Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the immutable raw Parquet archive into staged Iceberg tables and a modeled dimensional layer (SCD2 identity), refreshed hourly by Dagster with data-quality checks that alert through Kuma.

**Architecture:** A Lakekeeper REST catalog (Postgres-backed) manages Iceberg tables in a new Hetzner bucket. Dagster runs hourly partitioned staging assets: DuckDB reads one raw hour from `vigie--raw`, parses the envelopes, deduplicates, tags regions, filters privacy-flagged aircraft and inserts into Iceberg via an attached catalog. Daily dbt-duckdb builds the modeled layer from staged tables. Asset checks cover freshness, volume, duplicates, AIS schema drift and raw-to-staged reconciliation.

**Tech Stack:** Python 3.12, DuckDB 2.0 (iceberg + httpfs extensions), Lakekeeper + Postgres 17, Dagster 1.13 (+ dagster-postgres, dagster-dbt), dbt-core 1.12 + dbt-duckdb 1.11, Docker Compose on the Oracle A1 node.

**Spec:** `docs/superpowers/specs/2026-11-16-vigie-design.md` (§5 storage/transform/orchestration/data quality; §6 raw data). Inputs: `docs/volume-2026-11.md`, `docs/decisions/0001-stream-processor-and-query-engine.md`.

**Scope:** P2 in the roadmap holds four independent subsystems. This plan (P2a) covers the lakehouse core. Reference sources, the adsb.lol backfill and Terraform for storage are P2b (stub at the end).

## Global Constraints

- Node: 2 vCPU, 12 GB RAM, already ~2.8 GiB used. New services stay within these limits: `catalog-db` 256m, `catalog` 256m, `lake-daemon` 2g, `lake-web` 512m. DuckDB `memory_limit='1GB'`, `threads=2`.
- Cost cap ~€12/month. Today €6.49 (Hetzner Object Storage base). A second bucket adds nothing (the base price covers all buckets in the project).
- Raw layer is immutable: lake code has read-only use of `vigie--raw`. Nothing in P2a writes, moves or deletes raw objects.
- Iceberg is fixed by spec §5. Catalog choice is ours and goes in ADR 0002.
- Anti-goal: no tracking of private individuals. Aircraft with the PIA or LADD flag never reach staged. `ownOp` is never staged.
- Lake dependencies stay out of the ingest image: the 256m ingestors must not carry dagster/dbt.
- Admin UIs bind to `127.0.0.1` only and are reached by `ssh -L` over Tailscale. No public ports.
- Secrets only through `deploy/.env` (never committed, never logged). New keys: `S3_LAKE_BUCKET=vigie--lake`, `S3_LAKE_ENDPOINT=https://nbg1.your-objectstorage.com` (the lake bucket is in nbg1, raw is in fsn1; same keys, both in the eu-central zone), `CATALOG_URI=http://catalog:8181/catalog`, `KUMA_PUSH_LAKE`, `POSTGRES_PASSWORD`.
- Times are UTC everywhere.

## Invariants (read once, used by Tasks 2–5)

- **Two times per row.** `ingested_at` (envelope) decides the raw partition and the staged partition column `ingest_hour`. `event_time` comes from the source and is what P3 signals use. Dagster partitions follow `ingest_hour`.
- **Duplicates stay in their hour.** A redelivered Kafka message keeps its envelope `ingested_at` (`archive.to_record`), so every duplicate of `(topic, partition, offset)` lands in the same raw hour. Dedupe and the idempotency anti-join therefore only look inside one `ingest_hour`.
- **Late objects.** After an archiver restart or a Redpanda backlog, objects for hour H can land hours later. Each hourly run re-stages the trailing 6 hours. Re-runs insert only offsets not yet staged.
- **Region tag.** The first region in `config/regions.yaml` order whose bbox contains (lat, lon), else `'outside'`. Rows are tagged, never dropped for being outside.

## Review Focus

1. Raw object that arrives after its hour was staged: re-staging inserts only its new offsets (Task 3, `test_restage_inserts_only_new_offsets`).
2. Aircraft with `dbFlags` PIA/LADD bits: absent from staged and counted as excluded (Task 2, `test_adsb_privacy_flags_excluded`).
3. ADS-B `alt_baro` = `"ground"` (string, not int): staged as `alt_baro_ft = NULL`, `on_ground = true`, no cast error (Task 2, `test_adsb_alt_baro_ground`).
4. AIS message types other than the staged ones: skipped and counted, never a crash (Task 2, `test_ais_unknown_type_skipped`). New keys show up in the drift check (Task 5).
5. Hour with zero raw objects (source outage): staging inserts 0, writes a `stage_log` row, and the freshness check reports the gap instead of erroring (Task 3, `test_stage_empty_hour`).

---

### Task 1: Catalog spike, stack and ADR 0002 (go/no-go)

Every later task depends on DuckDB 2.0 ↔ Lakekeeper ↔ Hetzner Object Storage (raw in `fsn1`, lake in `nbg1`). Prove that chain against the real endpoint before writing any lake code.

**Files:**
- Modify: `pyproject.toml` (new dependency group `lake`), `uv.lock`
- Modify: `deploy/Dockerfile` (second stage `lake`), `deploy/compose.yaml`, `deploy/.env.example`
- Create: `src/vigie/lake/__init__.py`, `src/vigie/lake/catalog.py`
- Create: `docs/decisions/0002-iceberg-catalog.md`
- Test: `tests/lake/test_catalog.py` (marker `integration`, needs `VIGIE_IT=1` and the live stack)

**Interfaces:**
- Consumes: `Settings` (`src/vigie/config.py`); add fields `s3_lake_bucket: str | None`, `s3_lake_endpoint: str | None`, `catalog_uri: str | None`, read from `S3_LAKE_BUCKET`, `S3_LAKE_ENDPOINT`, `CATALOG_URI`.
- Produces: `connect(settings: Settings, memory_limit: str = "1GB") -> duckdb.DuckDBPyConnection`. It loads `httpfs` and `iceberg`, creates two S3 secrets with the same keys, scoped by bucket: `s3://{s3_bucket}` on `S3_ENDPOINT` and `s3://{s3_lake_bucket}` on `S3_LAKE_ENDPOINT` (test: reading one raw object and the spike table both work in one connection), ATTACHes the catalog as `lake`, and sets `memory_limit` and `threads=2`. Namespaces `lake.staged` and `lake.modeled` exist after `ensure_namespaces(con) -> None`.

Human prerequisite: create bucket `vigie--lake` in the same Hetzner project (names are global, so check that it is free) and add its name to `deploy/.env`.

- [ ] **Step 1: Resolve dependencies.** Add group `lake = ["duckdb>=2.0.1", "dagster==1.13.31", "dagster-postgres", "dagster-dbt==0.29.31", "dbt-core>=1.12,<1.13", "dbt-duckdb>=1.11.1"]`. Run `uv lock`. Expected: it resolves on Python 3.12. If it fails, stop and report the conflict.
- [ ] **Step 2: Stack.** Add these services to `compose.yaml`:
  - `catalog-db`: `postgres:17-alpine`, volume `catalog-db:/var/lib/postgresql/data`, 256m, databases `lakekeeper` and `dagster`.
  - `catalog`: Lakekeeper with an exact pinned tag, `migrate` then `serve`, 256m. No authn (internal network only). Not published.

  Add Dockerfile stage `lake` (`uv sync --frozen --no-dev --group lake`). The `vigie` stage stays unchanged.
- [ ] **Step 3: Warehouse.** Create warehouse `vigie` through the Lakekeeper management API. Use an S3 storage profile on bucket `vigie--lake` with endpoint `https://nbg1.your-objectstorage.com`, region `eu-central`, and **STS / vended credentials off** (Hetzner has no STS). Script it as `ops/lake_bootstrap.sh`; it must be idempotent, so a second run is a no-op.
- [ ] **Step 4: Failing test** `test_roundtrip`: `connect(settings)`, `ensure_namespaces`, `CREATE TABLE lake.staged._spike (id INT, ts TIMESTAMPTZ)`, `INSERT` 3 rows, `SELECT count(*)` returns 3, `DROP TABLE`. Run `VIGIE_IT=1 uv run pytest tests/lake/test_catalog.py -m integration -v` on the node (in the `lake` image). Expected: FAIL (no `connect`).
- [ ] **Step 5: Implement `connect` and `ensure_namespaces`.** Check the ATTACH syntax against the DuckDB 2.0 iceberg docs: `URI`, not the 1.4 `ENDPOINT`; no-auth authorization type.
- [ ] **Step 6: Run** → PASS against the real bucket.
- [ ] **Step 7: Probe the two open points.** Record each result in ADR 0002:
  - (a) Can dbt-duckdb `table` materialization target `lake.modeled`? Use a one-model throwaway dbt project. Iceberg may reject the rename that dbt uses.
  - (b) What expires snapshots and compacts files? Candidates: DuckDB iceberg maintenance functions, pyiceberg 0.12 `expire_snapshots`, Lakekeeper itself. Hourly inserts on 6 tables make about 30k snapshots by 2027-03-31.
- [ ] **Step 8: ADR 0002.** Record the decision: Lakekeeper REST, chosen over a SQL catalog because DuckDB can ATTACH REST catalogs but not a SQL catalog. Pin the Lakekeeper tag. Record the probe outcomes:
  - Modeled layer location: `lake.modeled` if (a) passes. Otherwise `/data/lake/modeled.duckdb`, rebuilt into a temp file and renamed, and opened read-only by readers. That fallback departs from ADR 0001 ("agents read Iceberg/Parquet"), so ADR 0002 must say so.
  - Maintenance tool from (b).

  Go/no-go: if Step 6 cannot pass, fall back to pyiceberg writes and DuckDB `iceberg_scan` reads (still Iceberg), and amend Tasks 3 and 6 before continuing.
- [ ] **Step 9: Commit** `feat(lake): Lakekeeper catalog, lake image, ADR 0002`.

---

### Task 2: Staging SQL (pure, unit-tested on local Parquet)

**Files:**
- Create: `src/vigie/lake/staging_sql.py`, `src/vigie/lake/regions_sql.py`
- Test: `tests/lake/test_staging_sql.py` (fixtures written with `archive.write_batch` on `LocalFileSystem`, run with plain in-memory DuckDB)

**Interfaces:**
- Consumes: `load_regions()`, `Region` (`src/vigie/config.py`); `make_envelope` and `write_batch` for fixtures.
- Produces:
  - `region_case(regions: list[Region], lat: str, lon: str) -> str`: an SQL `CASE` expression applying the region-tag invariant.
  - `TABLES: dict[str, str]`: staged table name → source topic, `{"ais_position": "raw.ais", "ais_static": "raw.ais", "adsb_state": "raw.adsb", "gdelt_event": "raw.gdelt"}`.
  - `select_sql(table: str, raw_glob: str, regions: list[Region]) -> str`: one `SELECT` over `read_parquet(raw_glob)`, deduped on `(partition, offset)` (keep the first), with the columns below plus `ingest_hour TIMESTAMPTZ` (truncated `ingested_at`), `ingested_at`, `event_time`, `region`, `src_partition INT`, `src_offset BIGINT`.
  - `excluded_sql(table: str, raw_glob: str) -> str`: counts the rows of that topic that no staged table takes (privacy-excluded or skipped type), as one row `(excluded_privacy BIGINT, skipped_type BIGINT)`.

Staged columns (names fixed; later tasks and dbt use them):
- `ais_position` from `MessageType` in (`PositionReport`, `StandardClassBPositionReport`, `ExtendedClassBPositionReport`): `mmsi BIGINT, msg_type, lat, lon, sog, cog, true_heading, nav_status`. `event_time` = `MetaData.time_utc`.
- `ais_static` from (`ShipStaticData`, `StaticDataReport`): `mmsi, msg_type, imo (NULL when 0), name, call_sign, ship_type, destination, draught, dim_a, dim_b, dim_c, dim_d`. Trim names and call signs. aisstream pads them with spaces and `@`.
- `adsb_state` (one row per aircraft per poll): `hex, feed ('mil' | 'point', from payload url), flight, registration (r), type_code (t), description (desc), category, military BOOL (dbFlags & 1), lat, lon, alt_baro_ft INT, on_ground BOOL, alt_geom_ft, gs, track, squawk, nic, nac_p, sil, gva, nic_baro, gps_ok_before`. `event_time` = payload `now` minus `seen_pos` seconds. Check the unit of `now` (ms or s) on a real row. `dbFlags` missing = 0.
- `gdelt_event`: from the 61-column GDELT 2.0 export row, using these 0-based indices: `global_event_id`=0, `sql_date`=1, `actor1_code`=5, `actor1_name`=6, `actor1_country`=7, `actor2_code`=15, `actor2_name`=16, `actor2_country`=17, `event_code`=26, `event_root_code`=28, `quad_class`=29, `goldstein`=30, `num_mentions`=31, `avg_tone`=34, `action_geo_name`=52, `action_geo_country`=53, `lat`=56, `lon`=57, `date_added`=59, `source_url`=60. Check them against the GDELT 2.0 event codebook. `event_time` = `date_added` parsed as `YYYYMMDDHHMMSS`.

- [ ] **Step 1: Verify the privacy bits.** Confirm in adsb.fi / readsb docs that `dbFlags` bit 1 = military, 4 = PIA, 8 = LADD. Write the source URL in a comment next to the constant `PRIVACY_MASK = 4 | 8`. If the meanings differ, stop and report.
- [ ] **Step 2: Failing tests:**
  - `test_region_case`: a point in the Baltic → `'baltic'`; (0, 0) → `'outside'`.
  - `test_ais_position_dedup`: a fixture with the same `(partition, offset)` twice → 1 row; `mmsi`, `lat`, `event_time` equal the payload values.
  - `test_ais_static_trims_and_nulls_imo`: name `"ANNA@@  "` → `"ANNA"`; `ImoNumber` 0 → NULL.
  - `test_ais_unknown_type_skipped`: a `MessageType` `"AidsToNavigationReport"` row → in no table; `excluded_sql` reports `skipped_type = 1`.
  - `test_adsb_privacy_flags_excluded`: aircraft with `dbFlags` 8, 4 and 9 → absent; `excluded_privacy = 3`; `dbFlags` 1 → staged with `military = true`; missing `dbFlags` → staged with `military = false`.
  - `test_adsb_alt_baro_ground`: `alt_baro: "ground"` → `alt_baro_ft IS NULL`, `on_ground`.
  - `test_adsb_no_ownop_column`: `ownOp` is not in the result columns.
  - `test_gdelt_columns`: a 61-field row → `global_event_id`, `event_root_code`, `lat` and `source_url` at their indices.
- [ ] **Step 3: Run** `uv run --group lake pytest tests/lake/test_staging_sql.py -v` → FAIL.
- [ ] **Step 4: Implement.** Parse JSON with DuckDB `json_extract` / `->>`. Dedupe with `QUALIFY row_number() OVER (PARTITION BY partition, "offset" ORDER BY ingested_at) = 1`.
- [ ] **Step 5: Run** → PASS.
- [ ] **Step 6: Commit** `feat(lake): staging SQL for ais, adsb, gdelt`.

---

### Task 3: Staging writer (Iceberg, idempotent, trailing window)

**Files:**
- Create: `src/vigie/lake/stage.py`
- Test: `tests/lake/test_stage.py` (unit tests use a local DuckDB database file with schema `staged` standing in for `lake.staged`; one integration test hits the real catalog)

**Interfaces:**
- Consumes: `connect`, `ensure_namespaces` (Task 1); `TABLES`, `select_sql`, `excluded_sql` (Task 2).
- Produces:
  - `raw_glob(bucket: str, topic: str, hour: datetime) -> str` → `s3://{bucket}/{topic}/dt=%Y-%m-%d/hour=%H/*.parquet`. It matches `archive.object_path`.
  - `ensure_tables(con, schema: str = "lake.staged") -> None`: creates the 4 staged tables plus `stage_log` (`topic, ingest_hour, raw_unique BIGINT, staged BIGINT, excluded_privacy BIGINT, skipped_type BIGINT, run_at TIMESTAMPTZ`), each partitioned by `ingest_hour` where the catalog supports it.
  - `stage_hour(con, topic: str, hour: datetime, raw_bucket: str, schema: str = "lake.staged") -> dict[str, int]` → `{table: inserted_rows}` for that topic's tables. It inserts `select_sql(...)` rows that are not yet present (anti-join on `(src_partition, src_offset)` within `ingest_hour = hour`), then appends one `stage_log` row with the hour's cumulative totals.
  - `trailing_hours(now: datetime, n: int = 6) -> list[datetime]`: the last `n` complete hours, newest first.

- [ ] **Step 1: Failing tests:**
  - `test_trailing_hours`: `now` = 2026-11-20 18:20 → 17:00 … 12:00.
  - `test_raw_glob_matches_object_path`: same prefix as `archive.object_path` for the same hour.
  - `test_stage_idempotent`: staging the same hour twice inserts N rows, then 0.
  - `test_restage_inserts_only_new_offsets`: stage hour H; write one more raw object into H with 5 new offsets and 2 already staged; re-stage → inserted 5.
  - `test_stage_empty_hour`: an hour with no objects → `{...: 0}` and a `stage_log` row with `raw_unique = 0`. A missing prefix is not an error.
  - `test_stage_log_balances`: `raw_unique == staged + excluded_privacy + skipped_type` for a mixed fixture.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement.** For a missing raw hour, list the prefix first (DuckDB `glob()`) and treat no files as empty, because `read_parquet` errors on an empty glob.
- [ ] **Step 4: Run** → PASS. Then add `test_stage_hour_live` (integration): stage 2026-11-19 12:00 for all topics on the node; `raw_unique` equals the unique-offset count for that hour from the content-check method (per-object offset intervals).
- [ ] **Step 5: Commit** `feat(lake): idempotent hourly staging into Iceberg`.

---

### Task 4: Dagster definitions, schedule, heartbeat, deploy

**Files:**
- Create: `src/vigie/lake/defs.py`, `deploy/dagster.yaml`, `deploy/workspace.yaml`
- Modify: `deploy/compose.yaml`, `deploy/.env.example`
- Test: `tests/lake/test_defs.py`

**Interfaces:**
- Consumes: `stage_hour`, `trailing_hours`, `ensure_tables` (Task 3); `Heartbeat` (`src/vigie/heartbeat.py`, URL from `KUMA_PUSH_LAKE`).
- Produces:
  - `HOURLY = HourlyPartitionsDefinition(start_date="2026-11-16-18:00", timezone="UTC")`.
  - Assets `staged_ais`, `staged_adsb`, `staged_gdelt`. Each is partitioned by `HOURLY`, calls `stage_hour` for its topic, and returns `MaterializeResult` with metadata `inserted`.
  - `stage_schedule`: cron `20 * * * *`. It yields one `RunRequest` per partition in `trailing_hours(now, 6)` for all three assets (late-objects invariant).
  - Daily asset `lake_maintenance` at `30 3 * * *`, using the tool from ADR 0002.
  - `defs = Definitions(...)`, loaded by `workspace.yaml`.

- [ ] **Step 1: Failing tests:**
  - `test_defs_load`: `Definitions.validate_loadable(defs)` does not raise.
  - `test_schedule_trailing_window`: evaluating `stage_schedule` at 2026-11-20 18:20 → 6 run requests with partition keys `2026-11-20-17:00` … `2026-11-20-12:00`.
  - `test_heartbeat_on_success`: the run-success sensor calls `Heartbeat.beat` (fake URL); the failure path does not.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Compose.** Add two services from the `lake` image, sharing `DAGSTER_HOME=/opt/dagster` with `dagster.yaml`:
  - `lake-daemon`: `dagster-daemon run`, 2g. Runs spawn as daemon subprocesses, so this limit covers them.
  - `lake-web`: `dagster-webserver -h 0.0.0.0 -p 3000`, 512m, ports `127.0.0.1:3000:3000`.

  In `dagster.yaml`, set Postgres storage on `catalog-db` db `dagster`, and run queue `max_concurrent_runs: 1`. That serializes DuckDB memory use and avoids Iceberg commit conflicts.
- [ ] **Step 6: Deploy on the node.**
  - Human prerequisite: create the Kuma push monitor `vigie-lake` (interval 4500 s, routed to ntfy) and put its URL in `KUMA_PUSH_LAKE`.
  - Run `docker compose up -d catalog-db catalog lake-daemon lake-web`.
  - Check: `ssh -L 3000:127.0.0.1:3000 ubuntu@vigie-node`, then open the UI, which lists 3 assets and the schedule. After the next :20, 6 successful runs and Kuma `vigie-lake` green.
- [ ] **Step 7: Commit** `feat(lake): Dagster hourly staging with trailing re-stage`.

---

### Task 5: Data-quality asset checks

**Files:**
- Create: `src/vigie/lake/checks.py`, `config/ais_schema.json`, `ops/ais_schema_baseline.py`
- Modify: `src/vigie/lake/defs.py` (register checks)
- Test: `tests/lake/test_checks.py`

**Interfaces:**
- Consumes: staged tables and `stage_log` (Task 3); assets (Task 4).
- Produces: these functions return a list or a verdict, and each Dagster `@asset_check` wraps one per asset partition:
  - `minute_gaps(con, table: str, hour: datetime, min_gap_min: int = 5) -> list[tuple[datetime, datetime]]`. It finds runs of ≥ 5 consecutive minutes (by `ingested_at`) with 0 rows, and inserts each into `lake.staged.source_gap(topic, gap_start, gap_end, detected_at)`, idempotently on `(topic, gap_start)`. Check severity WARN. Applies to AIS and ADS-B; GDELT publishes every 15 min, so not GDELT.
  - `volume_ok(con, topic: str, hour: datetime) -> bool`: the hour's `raw_unique` from `stage_log` is ≥ 50 % of the median of the same hour-of-day over the previous 7 days. Pass when fewer than 3 prior days exist.
  - `reconciles(con, topic: str, hour: datetime) -> bool`: `raw_unique == staged + excluded_privacy + skipped_type` on the latest `stage_log` row, and `staged` equals the actual row count in the staged tables for that hour.
  - `no_duplicate_offsets(con, table: str, hour: datetime) -> bool`.
  - `ais_schema_drift(con, hour: datetime, baseline: dict[str, list[str]]) -> dict[str, list[str]]`: per `MessageType`, the keys of `Message.<type>` that are not in the baseline, plus unknown types. Raw is read for this; staged lacks the full payload. WARN when non-empty.
  - `ops/ais_schema_baseline.py`: run once on the node over **all** raw.ais objects of the run so far (not a sample). It writes `config/ais_schema.json` as `{MessageType: sorted keys}`.

- [ ] **Step 1: Failing tests** (local DuckDB fixtures):
  - `test_minute_gaps_finds_drill_shape`: rows at minutes 0–11 and 21–59 → one gap 12:00–20:59 (the 2026-11-16 21:12–21:20 drill shape); a 4-minute hole → none; an hour with 0 rows → one gap HH:00–HH:59 (the missing ADS-B hours).
  - `test_volume_ok_thresholds`: median 50,000, hour 24,000 → False; 26,000 → True; 2 prior days → True.
  - `test_reconciles_detects_missing_rows`: a `stage_log` row says 10 staged, but the table holds 9 → False.
  - `test_schema_drift_new_key_and_type`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Baseline.** Run `ops/ais_schema_baseline.py` on the node, commit `config/ais_schema.json`, and check that it lists more than the 4 types seen in the sample, or say in the commit message why not.
- [ ] **Step 6:** Failed ERROR checks (`reconciles`, `no_duplicate_offsets`) fail the run, and the Kuma heartbeat then stops (Task 4 sensor). WARN checks show in the UI only. Test: `test_error_check_blocks_heartbeat`.
- [ ] **Step 7: Commit** `feat(lake): freshness, volume, reconciliation and AIS drift checks`.

---

### Task 6: dbt modeled layer (SCD2 identity, facts)

**Files:**
- Create: `dbt/dbt_project.yml`, `dbt/profiles.yml` (env-driven), `dbt/models/sources.yml`, `dbt/models/dim_vessel.sql`, `dbt/models/dim_aircraft.sql`, `dbt/models/fct_vessel_position.sql`, `dbt/models/fct_aircraft_state.sql`, `dbt/models/fct_gdelt_event.sql`, `dbt/models/schema.yml`, `dbt/tests/scd2_no_overlap.sql`, `dbt/seeds/dim_region.csv`
- Modify: `src/vigie/lake/defs.py` (dbt assets via `dagster-dbt`, daily at `0 2 * * *`)
- Test: `tests/lake/test_dbt.py` (runs `dbt build` against a local DuckDB file seeded with tiny staged fixtures)

**Interfaces:**
- Consumes: the staged tables and their columns (Task 2). The modeled location comes from ADR 0002: `lake.modeled`, or `/data/lake/modeled.duckdb`.
- Produces (P3/P4 query these names):
  - `dim_vessel(vessel_sk, mmsi, imo, name, call_sign, ship_type, dim_a, dim_b, dim_c, dim_d, valid_from, valid_to, is_current)`
  - `dim_aircraft(aircraft_sk, hex, registration, type_code, description, military, valid_from, valid_to, is_current)`
  - `fct_vessel_position(mmsi, event_time, lat, lon, sog, cog, true_heading, nav_status, region, ingest_hour)`
  - `fct_aircraft_state(hex, event_time, feed, lat, lon, alt_baro_ft, on_ground, gs, track, squawk, nic, nac_p, sil, gva, gps_ok_before, region, ingest_hour)`
  - `fct_gdelt_event(global_event_id, event_time, event_code, event_root_code, quad_class, goldstein, num_mentions, avg_tone, actor1_country, actor2_country, lat, lon, region, source_url)`
  - `dim_region(region, ais, lat_min, lon_min, lat_max, lon_max)`, a seed generated from `config/regions.yaml` (`ops/regions_seed.py`).

SCD2 rule (rebuildable from staged history, no dbt snapshot state):
- Order each key's rows by `event_time`.
- Identity attributes only: vessels use `imo, name, call_sign, ship_type, dim_*`; aircraft use `registration, type_code, description, military`.
- Voyage fields (`destination`, `draught`, ETA) and `flight` are not identity.
- Keep a row when its attribute tuple differs from the previous row's (`lag`), ignoring rows where every identity attribute is NULL.
- `valid_from` = that `event_time`; `valid_to` = `lead(valid_from)`; `is_current = valid_to IS NULL`.
- `*_sk = md5(key || valid_from)`.

- [ ] **Step 1: Failing tests:**
  - `test_dim_vessel_scd2`: 3 static rows for one MMSI, with name A, A, B → 2 versions, the first closed at the B row's time, the second current.
  - `test_dim_vessel_ignores_destination_change`: only `destination` changes → 1 version.
  - `test_dim_aircraft_no_ownop`: the column is absent.
  - `test_scd2_no_overlap`: the dbt test passes on fixtures and fails on a hand-made overlap.
  - `schema.yml`: `unique` on `vessel_sk`, `aircraft_sk`, `global_event_id`; `not_null` on keys and `event_time`.
- [ ] **Step 2: Run** `uv run --group lake pytest tests/lake/test_dbt.py -v` → FAIL.
- [ ] **Step 3: Implement the models and the Dagster dbt assets.** Facts dedupe on `(key, event_time)`, because ADS-B overlapping circles return the same aircraft state several times per poll.
- [ ] **Step 4: Run** → PASS; `dbt build` exit 0.
- [ ] **Step 5: Commit** `feat(lake): dbt modeled layer with SCD2 identity`.

---

### Task 7: Backfill, exact reconciliation, go-live record

**Files:**
- Modify: `docs/ops-log.md`
- Create: `docs/lake-2026-11.md` (short: counts, run times, RAM peaks)

- [ ] **Step 1: Backfill** every `HOURLY` partition from 2026-11-16-18:00 to the last complete hour, with a Dagster backfill (one run at a time).
- [ ] **Step 2: Exact check.** For every hour, `reconciles` passes. Totals for 2026-11-16 18:00 to 2026-11-20 18:00 match the raw unique-offset counts in `docs/volume-2026-11.md`: raw.adsb 3,092,333, raw.ais 4,936,776, raw.gdelt 511,032. The match is `staged + excluded_privacy + skipped_type`, exactly.
- [ ] **Step 3: Known gaps appear as data.** `source_gap` contains the AIS drill gap 2026-11-16 21:12–21:20 and the ADS-B hours 2026-11-17 03, 05, 10, 11.
- [ ] **Step 4: Resources.** Record cgroup `memory.peak` for the four new containers after the backfill and one dbt build. The total node RAM in use must stay under 8 GiB, leaving room for P3.
- [ ] **Step 5: Drill.** Stop `catalog`, wait for the next :20 run to fail, and confirm Kuma `vigie-lake` goes DOWN and ntfy alerts. Start it again, and confirm the trailing re-stage fills the hours and Kuma recovers. Log the times in `docs/ops-log.md`.
- [ ] **Step 6: Commit** `docs: lakehouse go-live, backfill reconciliation, catalog drill`; open the PR with `Closes #8`.

---

## P2b (separate plan, after P2a lands)

Planned and run in `docs/superpowers/plans/2026-11-21-vigie-p2b-reference-backfill.md` (issue #11).

- Reference sources as Dagster assets: OpenSanctions (vessels, companies), EIA/FRED (energy, freight series), World Port Index (port polygons for loitering/rendezvous context).
- adsb.lol history backfill on THOR for the focus regions, starting with the 2026-11-16 23:00 – 2026-11-17 12:00 gap, written as raw-shaped objects under a separate prefix so the live raw stays immutable.
- Terraform for the two Hetzner buckets (S3-compatible provider) and Cloudflare DNS when P4 needs a hostname.
