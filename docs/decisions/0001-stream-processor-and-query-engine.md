# ADR 0001: Stream processor and query engine

- Status: accepted
- Date: 2026-11-20
- Input: [48 h volume report](../volume-2026-11.md)

## Context

The design left two choices open until volumes were measured (spec §6, §7):

- the stream processor for P3 signals (Flink, Bytewax, Arroyo, or plain consumer services);
- the query engine for interactive and agent queries (DuckDB or Trino).

Budget: one Oracle A1 node, 2 vCPU and 12 GB RAM, shared with Redpanda (2 GB reserved), the
ingestors, the archiver, the Iceberg catalog, Dagster and the query service. Cost cap about €12/month.

Measured over 48 h (2026-11-18 18:00 to 2026-11-20 18:00 UTC):

| | value |
|---|---|
| Total input | 25.5 msgs/s (AIS 14.1, ADS-B 10.0, GDELT 1.5) |
| Raw growth | 0.18 GB/day compressed, about 24 GB more by 2027-03-31 |
| Live assets in a 3-object sample | about 3,000 MMSI, 1,500 aircraft |
| Node now | 2.8 GiB RAM used, load average under 0.3 |

## Decision

**Stream processor: plain consumer services.** Python services on aiokafka, one consumer group
per signal family, the same pattern as the archiver. Per-asset state lives in memory and is
snapshotted to the `/data` volume with the committed offsets, so a restart resumes from the
snapshot and replays the gap from Redpanda.

Why:
- Measured headroom: the archiver is already a Python aiokafka consumer of all three topics. It
  handles the full 25.5 msgs/s, decodes and writes Parquet at about 0.5 % CPU and 159 MiB peak.
  A distributed engine adds nothing at this rate.
- Flink needs a JVM JobManager plus TaskManager, GBs of heap before any work, for a job that a
  process of a few hundred MB does.
- Bytewax and Arroyo are lighter, but each adds a framework, its state model and its upgrade path.
  The signals are keyed state machines (dark gap, loitering, rendezvous) and hourly H3 aggregates
  (GPS jamming). All of these are small code with explicit state.
- Plain services keep the architecture visible, which spec anti-goal 5 asks for.

Cost of this choice: checkpointing, late-event handling and windowing are our own code and need
tests. Event time comes from the source timestamps, not from `ingested_at`.

**Query engine: DuckDB.** It runs embedded in the query service and in dbt (dbt-duckdb, already
decided), and reads Parquet and Iceberg from object storage.

Why:
- The whole raw layer stays under about 30 GB until March 2027, and the modeled layer is smaller.
  DuckDB scans that on one node.
- Trino needs a coordinator JVM with several GB of heap, which the node cannot spare.
- Queries come from one analyst agent and one user, so concurrency is low.

Cost of this choice: DuckDB has a single writer per database file. dbt builds and agent reads
must not share one writable file. Agents read Iceberg/Parquet read-only.

## What forces a change

Revisit the stream processor if any of these holds for a day:
- AIS input above 500 msgs/s (35 times today), for example after adding satellite AIS or regions;
- consumer lag above 60 s;
- in-memory signal state above 1 GB, or snapshots taking more than 10 s.

ADS-B volume follows the poll interval (`ADSB_POLL_S`, `MIL_POLL_S`), not traffic. A change there
moves the ADS-B numbers, but it does not count as growth.

Revisit the query engine if:
- typical agent queries take longer than 30 s on the modeled layer;
- the modeled layer grows above 100 GB;
- more than one process must write at the same time.

## Alternatives rejected

| Option | Reason |
|---|---|
| Flink | JVM coordinator plus worker, GBs of heap, for 25 msgs/s |
| Bytewax / Arroyo | Extra framework without a load that needs it |
| Trino | Coordinator heap does not fit next to Redpanda on 12 GB |
