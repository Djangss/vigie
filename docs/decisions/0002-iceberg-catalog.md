# ADR 0002: Iceberg catalog, modeled layer and table maintenance

- Status: accepted
- Date: 2026-11-20
- Input: catalog spike on the node (P2a Task 1), [ADR 0001](0001-stream-processor-and-query-engine.md)

## Context

P2a puts an Iceberg lakehouse on top of the raw Parquet archive. DuckDB 2.0 is the engine
(ADR 0001), so the catalog must be one DuckDB can attach. Storage is Hetzner Object Storage:
raw stays in `vigie--raw` (fsn1), the lake is the new bucket `vigie--lake` (nbg1, zone
eu-central). The same keys work on both endpoints. Hetzner has no STS, so a catalog cannot vend
short-lived credentials.

Three points were open and were probed against the real bucket:
1. Does DuckDB 2.0 ↔ REST catalog ↔ Hetzner work end to end (go/no-go)?
2. (a) Can dbt-duckdb's `table` materialization write into `lake.modeled`?
3. (b) What expires snapshots and compacts files?

## Decision

**Catalog: Lakekeeper REST, image `quay.io/lakekeeper/catalog:v0.15.1`**, backed by
`postgres:17-alpine` (`catalog-db`, which also holds the `dagster` database). Chosen over a SQL
catalog because DuckDB can ATTACH an Iceberg REST catalog but not a SQL catalog. Internal compose
network only, no authn (`LAKEKEEPER__AUTHZ_BACKEND=allowall`), nothing published.

Warehouse `vigie` (created by `ops/lake_bootstrap.sh`, idempotent): S3 profile, bucket
`vigie--lake`, endpoint `https://nbg1.your-objectstorage.com`, region `eu-central`, flavor
`s3-compat`, `sts-enabled: false`, `remote-signing-enabled: false`. Lakekeeper holds the access key
(encrypted with `LAKEKEEPER_ENCRYPTION_KEY`) to validate the profile and to purge dropped tables.

DuckDB connects with its own S3 secrets, one per bucket because the endpoints differ, and attaches
without delegation (`src/vigie/lake/catalog.py`):

```sql
CREATE SECRET raw  (TYPE s3, KEY_ID '…', SECRET '…', ENDPOINT 'fsn1.your-objectstorage.com',
                    REGION 'eu-central', SCOPE 's3://vigie--raw');
CREATE SECRET lake (TYPE s3, KEY_ID '…', SECRET '…', ENDPOINT 'nbg1.your-objectstorage.com',
                    REGION 'eu-central', SCOPE 's3://vigie--lake');
ATTACH 'vigie' AS lake (TYPE iceberg, URI 'http://catalog:8181/catalog',
                        AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none',
                        PURGE_REQUESTED true);
```

Go/no-go: **go.** `CREATE SCHEMA`, `CREATE TABLE`, `INSERT`, `SELECT`, `DROP TABLE` on
`lake.staged` work, and a raw Parquet read in the same connection works (`test_roundtrip`).

`PURGE_REQUESTED true` is required. Without it DuckDB drops the table from the catalog but every
file stays in the bucket: three probe drops left 79 orphan objects. With it, Lakekeeper's
`tabular_purge` task deletes the table location within 30 s (bucket at 0 objects after the test).
Any other attach (the dbt-duckdb profile in later tasks) must set `purge_requested: true` too.

**Modeled layer: `/data/lake/modeled.duckdb`, not `lake.modeled`.** Probe (a) failed. dbt-duckdb's
`table` materialization builds a temp relation and renames it in the same transaction, and DuckDB
refuses:

```
TransactionContext Error: Iceberg REST Catalog cannot commit this transaction atomically because it
mixes table updates with rename/drop requests
```

It fails on the first run as well as on rebuilds. So, as planned for this case, dbt builds the
modeled layer into a DuckDB file, rebuilt into a temp file and renamed into place, and readers open
it read-only. **This departs from ADR 0001** ("agents read Iceberg/Parquet read-only"): agents read
staged data as Iceberg, but the modeled layer is a DuckDB file. The single-writer constraint of
ADR 0001 still holds, because the build writes a new file and readers never open the one being
written.

Alternative found, not chosen: `materialized='incremental'` with `incremental_strategy=
'delete+insert'` does work in `lake.modeled` (3 runs OK, rows stay correct). It was rejected for now:
- it is an upsert on `unique_key`, not a rebuild, so rows whose key leaves the source stay;
- each run adds 2 snapshots and positional-delete files (5 snapshots after 3 runs);
- `dbt run --full-refresh` hits the same rename error, so any schema change to such a model needs
  a manual `DROP TABLE` first.

If models turn out to be naturally keyed and append-mostly, this alternative can bring the modeled
layer back into Iceberg without changing the catalog.

**Maintenance (b): DuckDB compacts, pyiceberg expires, a sweep deletes files.**

| Job | Tool | Probe result |
|---|---|---|
| Compaction | DuckDB `CALL iceberg_rewrite_data_files('lake.staged.t', min_input_files => 2)` | 10 data files to 1, rows unchanged |
| Compaction, partitioned | same call on `lake.staged.gdelt_event` (`hour(ingest_hour)`), 2026-11-20 | 6 files (one per hour) rewritten to 6, one per hour; rows per `ingest_hour` and total (32211) unchanged |
| Snapshot expiry | pyiceberg 0.12 `tbl.maintenance.expire_snapshots().older_than(ts).commit()` | 11 snapshots to 1, rows unchanged |
| Unreferenced files | own sweep (none exists) | expiry is metadata-only: 55 objects before, 56 after |

- DuckDB 2.0 has no expire function, only rollback and rewrite.
- Lakekeeper v0.15 (OSS) runs only the `soft_deletion`, `tabular_purge` and `task_log_cleanup`
  queues. It neither expires snapshots nor removes orphan files.
- pyiceberg 0.12 has no orphan-file API.

So the maintenance job does, per table: compaction, then expiry of snapshots older
than 7 days (`KEEP_SNAPSHOTS`), then a sweep that deletes objects under the table location that no live
metadata references and that are older than 3 days (`MIN_ORPHAN_AGE`). One insert writes about 4 objects (41 objects
after create plus 10 inserts). Without expiry and sweep, the planned 30k snapshots by 2027-03-31
mean about 120k objects and every superseded data file kept forever.

pyiceberg 0.12.0 is pinned in the `lake` dependency group.

## What forces a change

- Lakekeeper or pyiceberg gains snapshot expiry with file deletion: drop the sweep.
- DuckDB dbt materialization works without rename (or dbt-duckdb adds an Iceberg-safe `table`
  strategy): move the modeled layer to `lake.modeled` and restore ADR 0001's read path.
- More than one machine needs the modeled layer: a local DuckDB file no longer fits.

## Alternatives rejected

| Option | Reason |
|---|---|
| SQL catalog (pyiceberg/JDBC on Postgres) | DuckDB cannot ATTACH it |
| Vended credentials / STS | Hetzner has no STS |
| Polaris, Nessie, Gravitino | JVM, heavier than Lakekeeper (33 MiB peak) on a 12 GB node |
| pyiceberg writes, DuckDB `iceberg_scan` reads | Only needed on no-go; DuckDB writes work |

## Addendum: lake code writes new raw objects (P2b)

Lake code now writes new objects to `vigie--raw`, only under `reference/` and `history.adsb/`, and only through
`put_once` (`src/vigie/lake/reference.py`), which refuses an existing key. Existing objects are never modified
or deleted. Raw and the lake share the same S3 keys, so this rule is enforced by code, not by permissions.
