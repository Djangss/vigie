# Vigie

Vigie collects public movement data for a few regions and keeps all of it: aircraft (ADS-B), ships (AIS) and world events (GDELT).

The problem: these feeds are live, free and unreliable. AIS has no replay, sources rate-limit or go silent, and one silent ship proves nothing. Vigie has to keep the raw data, make every hour reconcile, and say how much each derived signal can be trusted. It runs on one small node.

The later goal is an analyst agent that answers "why did this change in this region?" and cites rows. It is not built yet.

Full regions (ships and aircraft): Baltic, Eastern Mediterranean, Black Sea. Aircraft only: Taiwan Strait, Strait of Hormuz and Gulf.

## Status

| Phase | Content | State |
|---|---|---|
| P1 | Live ingestion and raw archive | Merged |
| P2a | Lakehouse: Iceberg, Dagster, dbt, data checks | Merged |
| P2b | Reference data, ADS-B gap backfill, Terraform | Merged |
| P3a | Signals: GPS jamming cells, AIS dark gaps | Merged. No go-live on the node is recorded yet |
| P3b | Loitering, rendezvous, military air activity | In progress ([#18](https://github.com/Djangss/vigie/issues/18)) |
| Load tests | Load tests and failure injection | In progress ([#19](https://github.com/Djangss/vigie/issues/19)) |
| P4 | Read-only MCP tools and eval harness | Groundwork in progress ([#20](https://github.com/Djangss/vigie/issues/20)) |

## Architecture

![Vigie architecture](docs/architecture.drawio.svg)

Source file: [`docs/architecture.drawio`](docs/architecture.drawio).

1. Ingestors write to Redpanda. The archiver writes every topic to Parquet. Raw objects are never changed.
2. Signal services read the raw topics and write `signal.*` topics, which are archived the same way.
3. Dagster stages raw Parquet into Iceberg every hour. Staging removes duplicates and drops the aircraft of privacy programmes (LADD, PIA).
4. dbt rebuilds the dimensional model into a DuckDB file every day.

## Decisions and trade-offs

| Decision | Why | What it costs |
|---|---|---|
| Plain Python consumers, no Flink, Bytewax or Arroyo | 25 msgs/s does not need an engine, and the node has 2 vCPU and 12 GB | Snapshots, late events and windows are our own code |
| DuckDB, not Trino | A Trino coordinator does not fit next to Redpanda | One writer per database file |
| Lakekeeper (Iceberg REST catalog) | DuckDB can attach a REST catalog, not a SQL catalog | One more service and a Postgres |
| Modeled layer in a DuckDB file, not in Iceberg | dbt's `table` materialization cannot commit to the Iceberg catalog | Readers use a file on the node |
| Own maintenance job: compact, expire, sweep | No tool in the stack deletes unreferenced files | Code to own and test |
| Signals are recomputable from raw with the live code | Rules change, and the archive is the record | Deterministic ordering adds a small delay |

Details: [ADR 0001](docs/decisions/0001-stream-processor-and-query-engine.md), [ADR 0002](docs/decisions/0002-iceberg-catalog.md), [design](docs/superpowers/specs/2026-11-16-vigie-design.md).

## Measured

Input rate, over the 48 hours to 2026-11-20 18:00 UTC ([volume report](docs/volume-2026-11.md)):

| Topic | msgs/s | GB/day (compressed Parquet) |
|---|---:|---:|
| `raw.ais` | 14.05 | 0.095 |
| `raw.adsb` | 9.97 | 0.080 |
| `raw.gdelt` | 1.47 | 0.009 |
| **Total** | **25.49** | **0.184** |

| What | Value | Source |
|---|---|---|
| Records in the archive on 2026-12-22 | 25,371,230 ADS-B, 44,390,825 AIS, no missing offset | [signals](docs/signals-2026-12.md) |
| Duplicates from at-least-once delivery | 0.07 to 0.35 % of rows, removed in staging | [volume](docs/volume-2026-11.md) |
| Reconciliation, backfill of 2026-11-21 | every hour: `raw_unique = staged + excluded_privacy + skipped_type` | [lake](docs/lake-2026-11.md) |
| Backfill of 105 hourly partitions, 2026-11-21 | 77.4 min, median 37 s each | [lake](docs/lake-2026-11.md) |
| Node RAM in use during that backfill, 2026-11-21 (before the signals) | 3.9 GiB of 11.6 GiB | [lake](docs/lake-2026-11.md) |
| Signal replay, x86 development machine | about 3.5 million AIS records in 65 s | [signals](docs/signals-2026-12.md) |
| Load test on a local x86 stack, synthetic messages | 100 times the input rate, no loss. A killed broker loses acknowledged messages | [load tests](docs/load-tests-2026-12.md) |
| Monthly cost, excl. VAT | €6.49 (object storage; the node is free tier; the existing server used for alerts is not counted) | [volume](docs/volume-2026-11.md) |

**GPS jamming against [gpsjam.org](https://gpsjam.org)**, 2026-12-19 to 21. A cell is one hexagon of about 1,770 km²; "red" means more than 10 % of aircraft have bad positions.

| Region | Red here | Red on gpsjam | Red on both |
|---|---:|---:|---:|
| Baltic | 210 | 187 | 128 |
| East Med | 22 | 40 | 15 |
| Hormuz | 18 | 34 | 13 |
| Black Sea | 234 | 132 | 118 |

Totals are cell-days over the three days. Vigie misses many of gpsjam's red cells in the East Med and Hormuz, where it hears fewer aircraft. In the Black Sea it marks many more, and that is only partly explained. The Taiwan Strait had no red cell on either side.

**AIS dark gaps**, 2026-12-18 to 20: 3,503,344 records gave 1,320 silences of about 2 hours or more. 85 to 90 % are low confidence, mostly at the edge of receiver coverage. A gap is an observation, not an event.

## Two incidents

### A rate limit left a hole in the aircraft data

- **What happened:** from 2026-11-16 23:00 to 2026-11-17 12:00 the first ADS-B source returned HTTP 429 and hit its daily quota. 4 hours were missing and 7 were thin.
- **Fix:** the ingestor moved to adsb.fi. A week later, 433,725 rows from the adsb.lol history dumps filled the window.
- **Second failure:** the first dbt build over live and history data was killed for lack of memory at 2 GiB. The limit is now 3 GiB.
- **What remains:** history hours see fewer aircraft than live hours. Do not compare them as traffic.

### The ship feed failed without going down

- **What happened:** on 2026-12-19 from 14:05 the AIS feed kept sending, but Baltic vessels fell from about 3,200 to 1,060. The East Med and Black Sea went silent.
- **Effect:** without a rule for this, the signal opens 262 false gaps in the hour from 14:00, all low confidence. This was found while building the signal, not in live operation.
- **Fix:** a partial-outage rule. When 20 or more vessels and at least a quarter of a region's fleet fall silent together, no gap opens. The 262 false gaps become 2.
- **What remains:** a real event that silences a quarter of a region looks the same and is also hidden.

More in the [ops log](docs/ops-log.md).

## Limits

- One node, no high availability.
- An AIS outage is a permanent hole: the source has no replay.
- Free AIS has no usable coverage of Hormuz or the Taiwan Strait.
- The jamming score underestimates strong interference: an aircraft that loses GPS completely leaves the score and is only counted in `n_lost_gps`.
- The signals were measured on a development machine, not on the node.
- The daily FRED price fetch failed on 18 of 33 runs between 2026-11-21 and 2026-12-21.
- The port table (`dim_port`) is still empty.
- Load behaviour is not measured yet ([#19](https://github.com/Djangss/vigie/issues/19)).

## Run it locally

You need [uv](https://docs.astral.sh/uv/) and Docker with Compose.

Unit tests (the `lake` group is required, otherwise test collection fails):

```sh
uv run --group lake pytest
```

A local broker. Compose wants a `deploy/.env` with two passwords, even for services that do not use them. Any value works locally. This command overwrites an existing `deploy/.env`:

```sh
sed -e 's/^POSTGRES_PASSWORD=$/POSTGRES_PASSWORD=local/' \
    -e 's/^LAKEKEEPER_ENCRYPTION_KEY=$/LAKEKEEPER_ENCRYPTION_KEY=local/' \
    deploy/.env.example > deploy/.env
docker compose -f deploy/compose.yaml up -d redpanda topics
docker compose -f deploy/compose.yaml wait topics
```

Broker smoke test:

```sh
VIGIE_IT=1 uv run pytest tests/test_smoke.py -m integration
```

Live ingestion without any credential (each command runs until Ctrl-C):

```sh
KAFKA_BOOTSTRAP=localhost:19092 STATE_DIR=/tmp/vigie-state uv run python -m vigie ingest-gdelt
KAFKA_BOOTSTRAP=localhost:19092 uv run python -m vigie ingest-adsb
docker compose -f deploy/compose.yaml exec redpanda rpk topic consume raw.gdelt -n 1
docker compose -f deploy/compose.yaml down
```

The rest needs credentials that are not in the repo:

- `ingest-ais` needs an aisstream.io API key.
- The archiver, `recompute` and the lakehouse need S3 keys and the two buckets. See [`deploy/.env.example`](deploy/.env.example) and [`infra/storage`](infra/storage/README.md).
- The signal services normally start from a `recompute` snapshot. See [signals](docs/signals-2026-12.md).

## Data and licence

- Aircraft data: [adsb.fi](https://adsb.fi) open data. History: contains information from [adsb.lol](https://adsb.lol), made available under the ODbL.
- Ship data: [aisstream.io](https://aisstream.io). Events: [GDELT](https://www.gdeltproject.org).
- Sanctions data from OpenSanctions (opensanctions.org), CC BY-NC 4.0.
- Prices: U.S. Energy Information Administration, via FRED, Federal Reserve Bank of St. Louis.
- Raw feeds are not redistributed. Source terms: [`docs/sources.md`](docs/sources.md).

The code is under the [MIT licence](LICENSE).
