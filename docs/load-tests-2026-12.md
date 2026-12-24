# Load tests and failure injection, December 2026

Run on 2026-12-24 with `ops/loadtest/`, on a local copy of the stack. Nothing here touched the live node or its bucket.

## Summary

- **Load.** 1x, 10x and 100x (2,566 messages/s) went through with no loss and no duplicate. 100x is a load that the stack
  held, not its maximum.
- **Latency.** A message reaches the broker in 0.29 s or less at p99. It reaches Parquet after up to 300 s at 1x, because the
  archiver writes every 10,000 records or 300 s. More load makes the archive fresher: p99 is 39 s at 10x and 4.8 s at 100x.
- **Bad: a killed broker loses messages it had acknowledged.** It then gives their offsets to new messages. The archiver
  starts the partition again from offset 0 and archives thousands of records twice. Staging then drops 12 to 30 archived
  messages, because two messages have the same offset. This happened in all 6 broker runs.
- **Bad: a 15 s broker outage costs about 26 s of AIS.** The AIS ingester crashes about 10 s after the broker is back.
- **Bad: a silent AIS socket costs about 2 minutes of AIS**, for a fault of 30 s.
- **Bad: most corrupt data goes unnoticed.** All of it is archived, but the drift check misses four of the six corrupt AIS
  kinds and does not cover ADS-B or GDELT. With a renamed ADS-B list, no aircraft is staged, and reconciliation still passes.

## Hardware and conditions

AMD Ryzen 7 7800X3D (8 cores, 16 threads), 30 GB RAM, NVMe, Linux 7.4 (x86-64), Docker 29.10.2, Compose 5.8.1.
The PC was shared: a desktop and other development work ran at the same time. The 1-minute load average was between 0.6
and 11.5 at the start of a run, for 16 threads. Container limits kept the test stack under 8 cores and 7.25 GB.

## Method

**Input: synthetic messages.** The repository has no recorded stream. The harness generates messages with the shape, the mix
and the rates of `docs/volume-2026-11.md`: at 1x, AIS 14.05, ADS-B 9.97 and GDELT 1.47 messages/s. 10x and 100x multiply the
rates, not the 3,065 vessels and 1,514 aircraft. Each message carries a source, a sequence number and its due time.

**Code measured:** the services at commit `8ef8e8b`. The branch was then rebased on commits that change no service code.

**Stack.** `ops/loadtest/compose.yaml` runs the production image and code, with the Redpanda version, options and memory
limits of `deploy/compose.yaml`. It has its own project name, volumes and internal network, no published port, SeaweedFS as
S3 storage, and dummy credentials. A fake server plays aisstream, adsb.fi and GDELT. `ops/loadtest/role.py` changes only the
source addresses and the GDELT cycle.

**One run.** New stack, warm-up, window, load until the window is archived, drain, teardown. Runs are sequential, in 3 rounds
of all scenarios. Windows are 300 s at 1x (one archiver cycle), 120 s at 10x and 60 s at 100x. Faults start at the beginning
of the window, at 10x, after a warm-up of 70 s.

| Scenario | Fault |
| --- | --- |
| `broker-15s`, `broker-90s` | `docker kill` (SIGKILL) of Redpanda, started again after 15 s or 90 s |
| `cut` | The source drops the AIS connection and closes every request without an answer, for 20 s |
| `silent` | The AIS socket stays open but carries nothing more, and ADS-B and GDELT do not answer, for 30 s |
| `corrupt` | For 40 s, half of the AIS messages are corrupt (six kinds), the ADS-B list has another name, GDELT rows are short |

**Measures.**

- Latency starts at the due time and ends when an independent consumer reads the message, or when the Parquet object is
  listed (every 0.25 s). Percentiles use the nearest rank. For ADS-B and GDELT it starts when the source serves the
  message, so it leaves out the polling delay.
- `lost_at_source`: the source had it, but no client was there to take it. `lost_before_read`: the ingester took it, but no
  consumer ever saw it, so it was lost in the ingester or in the broker. `lost_in_archive`: seen in the broker, not in
  Parquet. `lost_in_staging`: in Parquet, but dropped by staging because an older message has the same offset.
- `dup_offset`: the same Kafka record is in Parquet more than once; staging removes it. `dup_message`: the same message has
  two offsets; staging would keep both.
- Memory is the peak of the container's cgroup, including page cache. CPU is the mean over the window.

Every cell is the median of 3 runs, with the minimum and the maximum in brackets when they differ.

## Results: load

| Scale | Runs | Offered msg/s | In broker msg/s |
| --- | ---: | ---: | ---: |
| 1x | 3 | 25.5 (25.5 to 25.5) | 25.4 (25.4 to 25.4) |
| 10x | 3 | 254.2 (254.2 to 254.3) | 255.2 (253.1 to 255.4) |
| 100x | 3 | 2,565.6 (2,565.1 to 2,567.1) | 2,550.3 (2,540.6 to 2,551.0) |

"In broker" counts arrivals in the window. The few tenths of a percent between the two columns are messages that cross its edges.

### Latency, source to broker (s)

| Scale | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| 1x | 0.20 (0.20 to 0.20) | 0.29 (0.29 to 0.29) | 0.29 (0.29 to 0.29) | 0.30 (0.29 to 0.34) |
| 10x | 0.07 (0.06 to 0.07) | 0.22 (0.22 to 0.22) | 0.23 (0.23 to 0.23) | 0.23 (0.23 to 0.23) |
| 100x | 0.06 (0.06 to 0.06) | 0.14 (0.14 to 0.14) | 0.16 (0.16 to 0.18) | 0.37 (0.36 to 0.39) |

The producer waits 200 ms to fill a batch. That is most of the latency at 1x.

### Latency, source to Parquet object (s)

| Scale | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| 1x | 150.50 (150.48 to 150.70) | 286.35 (286.20 to 286.50) | 298.31 (298.24 to 298.43) | 300.56 (300.54 to 300.76) |
| 10x | 19.41 (19.38 to 19.43) | 37.20 (37.17 to 37.23) | 39.34 (39.31 to 39.38) | 40.52 (40.51 to 40.58) |
| 100x | 1.89 (1.77 to 1.95) | 4.39 (4.30 to 4.43) | 4.79 (4.74 to 4.85) | 5.19 (5.14 to 5.20) |

### CPU during the window (cores)

| Service | 1x | 10x | 100x |
| --- | ---: | ---: | ---: |
| redpanda | 0.03 (0.03 to 0.04) | 0.04 (0.03 to 0.04) | 0.05 (0.05 to 0.06) |
| ingest-ais | 0.01 (0.01 to 0.01) | 0.02 (0.02 to 0.02) | 0.08 (0.08 to 0.09) |
| ingest-adsb | 0.00 | 0.01 (0.00 to 0.01) | 0.04 (0.03 to 0.04) |
| ingest-gdelt | 0.00 | 0.00 | 0.00 |
| archive | 0.01 (0.01 to 0.01) | 0.01 (0.01 to 0.01) | 0.07 (0.07 to 0.08) |
| jamming | 0.00 (0.00 to 0.00) | 0.01 (0.00 to 0.01) | 0.03 (0.03 to 0.03) |
| darkgap | 0.01 (0.00 to 0.01) | 0.01 (0.01 to 0.01) | 0.06 (0.06 to 0.06) |

### Peak memory (MiB)

| Service | 1x | 10x | 100x | broker-15s | broker-90s | cut | silent | corrupt |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| redpanda | 362 (360 to 395) | 368 (362 to 381) | 386 (386 to 400) | 375 (364 to 382) | 365 (363 to 366) | 362 | 364 | 363 (361 to 364) |
| ingest-ais | 45 (44 to 45) | 46 (46 to 49) | 46 | 46 (46 to 47) | 46 (46 to 47) | 46 (46 to 47) | 47 (46 to 48) | 47 (46 to 47) |
| ingest-adsb | 46 (46 to 47) | 49 | 77 (74 to 80) | 51 (51 to 53) | 50 (50 to 52) | 53 (51 to 53) | 52 (52 to 54) | 51 (50 to 51) |
| ingest-gdelt | 47 (47 to 49) | 49 (48 to 50) | 66 (66 to 68) | 49 (49 to 50) | 49 (49 to 51) | 48 (48 to 49) | 49 | 48 (48 to 49) |
| archive | 110 (109 to 113) | 116 (116 to 117) | 118 (116 to 120) | 117 (116 to 117) | 117 (117 to 122) | 115 (113 to 115) | 117 (115 to 118) | 115 (114 to 116) |
| jamming | 44 (44 to 45) | 45 | 48 (48 to 50) | 48 (46 to 48) | 47 | 47 (46 to 48) | 46 | 46 (46 to 48) |
| darkgap | 45 (45 to 46) | 46 (46 to 47) | 47 (47 to 48) | 46 (46 to 47) | 48 (47 to 48) | 47 (47 to 49) | 47 (46 to 47) | 46 (46 to 47) |

The limits are 2,560 MiB for Redpanda and 256 MiB for each service. No container was killed for memory.

## Results: lost and duplicate messages

| Scenario | Source | generated | lost_at_source | lost_before_read | lost_in_archive | lost_in_staging | dup_message | dup_offset |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1x | ais | 8,857 (8,855 to 8,859) | 0 | 0 | 0 | 0 | 0 | 0 |
| 1x | adsb | 6,280 | 0 | 0 | 0 | 0 | 0 | 0 |
| 1x | gdelt | 968 | 0 | 0 | 0 | 0 | 0 | 0 |
| 10x | ais | 28,156 (28,154 to 28,157) | 0 | 0 | 0 | 0 | 0 | 0 |
| 10x | adsb | 19,718 (19,711 to 19,720) | 0 | 0 | 0 | 0 | 0 | 0 |
| 10x | gdelt | 3,087 | 0 | 0 | 0 | 0 | 0 | 0 |
| 100x | ais | 141,275 (141,055 to 141,379) | 0 | 0 | 0 | 0 | 0 | 0 |
| 100x | adsb | 99,064 (99,007 to 99,141) | 0 | 0 | 0 | 0 | 0 | 0 |
| 100x | gdelt | 17,640 | 0 | 0 | 0 | 0 | 0 | 0 |
| broker-15s | ais | 30,968 (30,965 to 30,970) | 3,127 (1,467 to 3,154) | 510 (463 to 2,117) | 0 | 18 (12 to 30) | 0 | 6,624 (3,438 to 9,846) |
| broker-15s | adsb | 21,818 (21,812 to 21,819) | 294 (293 to 295) | 0 | 0 | 0 | 0 | 0 |
| broker-15s | gdelt | 3,528 | 0 | 0 | 0 | 0 | 0 | 0 |
| broker-90s | ais | 46,424 (46,422 to 46,430) | 12,291 (12,266 to 12,317) | 465 (433 to 485) | 0 | 18 (12 to 20) | 0 | 6,429 (3,415 to 6,629) |
| broker-90s | adsb | 32,804 (32,796 to 32,805) | 7,524 (7,523 to 7,525) | 187 (181 to 187) | 0 | 0 | 0 | 0 |
| broker-90s | gdelt | 5,292 | 441 | 325 | 0 | 0 | 0 | 0 |
| cut | ais | 30,968 (30,967 to 30,991) | 4,361 (4,359 to 4,362) | 0 | 0 | 0 | 0 | 0 |
| cut | adsb | 21,824 (21,820 to 21,830) | 903 (903 to 904) | 0 | 0 | 0 | 0 | 0 |
| cut | gdelt | 3,528 | 0 | 0 | 0 | 0 | 0 | 0 |
| silent | ais | 46,425 (46,422 to 46,426) | 17,000 (17,000 to 17,002) | 0 | 0 | 0 | 0 | 0 |
| silent | adsb | 32,654 (32,650 to 32,664) | 2,699 | 0 | 0 | 0 | 0 | 0 |
| silent | gdelt | 5,292 | 0 | 0 | 0 | 0 | 0 | 0 |
| corrupt | ais | 30,969 (30,969 to 30,982) | 0 | 0 | 0 | 0 | 0 | 0 |
| corrupt | adsb | 21,818 (21,813 to 21,825) | 0 | 0 | 0 | 0 | 0 | 0 |
| corrupt | gdelt | 3,528 | 0 | 0 | 0 | 0 | 0 | 0 |

`lost_in_staging` counts only reused offsets. In `corrupt`, staging also leaves out messages that it cannot read: see "Corrupt schema".

## Results: recovery

Seconds after the end of the fault. "Backlog cleared" is when the last message more than 2 s late arrived.
It covers only delivered messages. Lost messages never arrive, so it can be shorter than the wait for the first new message.

| Scenario | Source | First new message in broker | Backlog cleared | Next Parquet object |
| --- | ---: | ---: | ---: | ---: |
| broker-15s | ais | 10.9 (10.9 to 11.0) | 0.5 (0.0 to 0.6) | 0.6 (0.4 to 0.6) |
| broker-15s | adsb | 3.4 (3.4 to 3.4) | 0.5 (0.5 to 0.5) | 0.6 (0.4 to 0.6) |
| broker-15s | gdelt | 5.1 (5.1 to 5.1) | 0.0 | 0.6 (0.4 to 0.6) |
| broker-90s | ais | 1.0 (1.0 to 1.2) | 0.3 (0.3 to 0.7) | 0.5 (0.4 to 0.9) |
| broker-90s | adsb | 0.9 (0.8 to 1.0) | 0.3 (0.3 to 0.7) | 0.5 (0.4 to 0.9) |
| broker-90s | gdelt | 0.9 (0.8 to 1.0) | 0.3 (0.3 to 0.7) | 0.5 (0.4 to 0.9) |
| cut | ais | 11.3 (11.2 to 11.3) | 0.0 | 4.8 (4.6 to 4.8) |
| cut | adsb | 1.5 (1.5 to 1.6) | 0.0 | 4.8 (4.6 to 4.8) |
| cut | gdelt | 0.2 (0.1 to 0.2) | 0.0 | 4.8 (4.6 to 4.8) |
| silent | ais | 91.2 (91.2 to 91.2) | 0.0 | 12.7 (12.7 to 12.8) |
| silent | adsb | 9.5 (9.5 to 9.5) | 0.0 | 12.7 (12.7 to 12.8) |
| silent | gdelt | 10.2 (10.1 to 10.2) | 0.0 | 12.7 (12.7 to 12.8) |
| corrupt | ais | 0.1 (0.1 to 0.1) | 0.0 | 24.0 (24.0 to 24.0) |
| corrupt | adsb | 2.6 (2.6 to 2.7) | 0.0 | 24.0 (24.0 to 24.0) |
| corrupt | gdelt | 10.4 (10.4 to 10.4) | 0.0 | 24.0 (24.0 to 24.0) |

"Next Parquet object" is not a clean recovery time. After a source fault it depends on how full the batch was. After a broker
kill it is short because the archiver reads old records again and fills its batch at once: in all 6 runs, the first full
object after the restart holds thousands of repeated records.
For `corrupt`, nothing stopped: the times are only the wait for the next poll, file or batch.

### Container restarts

| Scenario | redpanda | ingest-ais | ingest-adsb | ingest-gdelt | archive | jamming | darkgap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1x | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 10x | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 100x | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| broker-15s | 0 | 1 | 0 | 0 | 0 | 0 | 1 |
| broker-90s | 0 | 1 | 1 | 1 | 0 | 0 | 2 (1 to 2) |
| cut | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| silent | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| corrupt | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

`docker kill` and the start that follows are not counted for Redpanda.

## Broker killed

**Acknowledged messages are lost.** What was measured: messages that consumers had read are gone from the log. That they
were acknowledged follows from the write caching described below; the producer's side was not recorded. In each of the 6
runs, 12 to 30 such messages disappeared, and new messages got their offsets. Evidence:

- The log of `archive` and `darkgap` after the restart, for 1 to 3 partitions of `raw.ais` per run, for example
  `Fetch offset 3450 is out of range for partition TopicPartition(topic='raw.ais', partition=0), resetting offset`.
- In the broker and in Parquet, the same (partition, offset) holds two different messages.
- The real staging code, run on the archived files, returns exactly the archived messages minus `lost_in_staging`, for all
  three sources (table below).

| Scenario | Source | archived - lost_in_staging | Rows staged |
| --- | ---: | ---: | ---: |
| broker-15s | ais | 27,333 (27,303 to 27,369) | 27,333 (27,303 to 27,369) |
| broker-15s | adsb | 21,524 (21,519 to 21,524) | 21,524 (21,519 to 21,524) |
| broker-15s | gdelt | 3,528 | 3,528 |
| broker-90s | ais | 33,653 (33,648 to 33,668) | 33,653 (33,648 to 33,668) |
| broker-90s | adsb | 25,092 (25,086 to 25,100) | 25,092 (25,086 to 25,100) |
| broker-90s | gdelt | 4,526 | 4,526 |

Probable cause: Redpanda starts with `write_caching_default:true` and `--unsafe-bypass-fsync=true` (its start log), so it
acknowledges a message before it is on disk. `deploy/compose.yaml` starts the same image with the same options. The
harness did not test another setting, and nobody checked the setting on the node.

**The archiver reads the partition again from the start.** Its offset no longer exists, and `auto_offset_reset="earliest"`
sends it to offset 0. That gave 3,415 to 9,846 records archived twice. This number is the length of the affected partitions at the
time of the kill, so it grows with the age of the topic. In production it could be everything that retention keeps.

**Staging drops good messages.** It keeps the oldest record per (partition, offset). With a reused offset, the newer
message is a different one, and it is lost from the lake. It is still in raw Parquet.

**The services crash and Docker restarts them.**

- 15 s outage: `ingest-ais` fails with `OutOfOrderSequenceNumber` about 10 s after the broker is back and loses its buffer.
  With the messages missed while it restarts and reconnects, 3,584 to 3,637 AIS messages are lost, or 26 s of stream.
- 90 s outage: all three ingesters fail with `KafkaTimeoutError` as soon as the broker is back, lose their buffers, and work
  again about 1 s later. So AIS comes back faster than after 15 s.
- `darkgap` stops with `OffsetOutOfRangeError` in every run, as designed: it never jumps silently. In 2 of the 3 `broker-90s`
  runs it then stopped a second time, because its snapshot was ahead of the shortened log:
  `offset 3416 is beyond the end (3415): run vigie recompute`. The next restart worked only because new messages had
  moved the end past that offset. So its state can include messages that no longer exist and miss those that took their place.

GDELT also lost 441 messages at the source in `broker-90s`: the ingester reads only the latest file, so a file published
during the outage is never read.

## Source cut or silent

A cut is seen at once. AIS comes back 11.3 s after the source does, because the reconnect delay doubles after each failure.
The loss is 4,361 messages, which is 31 s of stream (140.5 AIS messages/s at 10x) for a cut of 20 s.

A silent socket is seen only after the 120 s idle timeout. The loss is 17,000 messages, or 121 s of stream, for a fault of
30 s. Nothing was lost after the ingester, and no container restarted.

## Corrupt schema

| Kind | Sent | Archived | Staged | Staged without position |
| --- | ---: | ---: | ---: | ---: |
| adsb_list_renamed | 4,206 (4,205 to 4,206) | 4,206 (4,205 to 4,206) | 0 | 0 |
| gdelt_short_row | 441 | 441 | 0 | 0 |
| no_metadata | 468 (468 to 469) | 468 (468 to 469) | 468 (468 to 469) | 0 |
| not_json | 468 | 468 | 0 | 0 |
| removed_field | 468 | 468 | 468 | 468 |
| renamed_field | 468 (468 to 469) | 468 (468 to 469) | 468 (468 to 469) | 468 (468 to 469) |
| unknown_type | 469 | 469 | 0 | 0 |
| wrong_type | 468 | 468 | 468 | 468 |

Every corrupt message was archived, and no service crashed. Valid messages were not affected. In the lake:

- The drift check (`ais_schema_drift`) reported the renamed field (`Lat`) and the unknown type (`BrandNewReport`). It did not
  report `no_metadata`, `removed_field`, `wrong_type` or `not_json`.
- Messages with a renamed, removed or wrongly typed position are staged without a position.
- The unknown type, invalid JSON, the renamed ADS-B list (4,206 aircraft) and the short GDELT rows (441) are not staged.
- The reconciliation check (`reconciles`) passed in all 3 runs: it counts the messages that are not staged as `skipped_type`, so
  nothing fails. The other lakehouse checks were not run.

## Limits

- An x86-64 PC, not the 2-vCPU ARM node. CPU and latency do not transfer. Loss and duplicate behaviour should.
- Synthetic messages compress and vary differently from real ones, and there is no internet latency.
- 100x keeps the same vessels and aircraft. It says nothing about the memory for 100 times more of them.
- ADS-B is polled without a pause, and GDELT publishes every 30 s instead of 15 min, to fit the window.
- The kill stops one process. The machine, its disk and its page cache stay up. A power loss was not tested.
- Windows are minutes long. Slow leaks, retention and disk growth are not covered. Signal results are not checked: they
  come out once per hour.
- 3 runs show a spread, not a distribution. The number of messages lost by the killed broker depends on the moment of the kill.

## Reproduce

Needs Linux with cgroup v2 and the systemd cgroup driver of Docker (CPU and memory read 0 otherwise), uv, 8 GB of free RAM and about 1 GB of disk. No credentials.

```bash
uv run --group lake python -m ops.loadtest.run                      # everything, 3 rounds: about 3 h
uv run --group lake python -m ops.loadtest.run 1x 10x 100x          # load, latency, CPU, memory
uv run --group lake python -m ops.loadtest.run broker-15s broker-90s
uv run --group lake python -m ops.loadtest.run cut silent corrupt
uv run --group lake python -m ops.loadtest.run --report             # the tables of this report, from the saved results
uv run --group lake pytest tests/test_loadtest.py                   # the counting logic
```

Results go to `ops/data/loadtest/` (not in git): one JSON file per run, which also holds the load average and the restarts,
and one folder with the source ledger, what each probe saw, the Parquet files and `stack.log`. An existing result is
kept: delete its JSON file to run it again. The log lines quoted above, and the load averages:

```bash
grep -hE "is out of range|OutOfOrderSequenceNumber|KafkaTimeoutError|OffsetOutOfRangeError|SnapshotError|Welcome to the Redpanda" ops/data/loadtest/broker-*/stack.log
grep -hoE "write_caching_default:true|unsafe-bypass-fsync=true" ops/data/loadtest/broker-*/stack.log | sort | uniq -c
jq -r '[input_filename, .load_average.before[0], .load_average.during[0]] | @tsv' ops/data/loadtest/*.json
```

"Welcome to the Redpanda" marks each start of the broker: the second one in a log is the end of the outage.
