"""Deterministic signal engine: one topic's partitions merged into a single order, fed to an in-memory state machine,
snapshotted with its offsets. Live, restarted and recomputed runs see the same sequence, so they emit the same results.

All times are epoch milliseconds. Timers must use the stream clock given to feed(), never the wall clock."""

import asyncio
import gzip
import json
import logging
import os
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any, Protocol

from aiokafka import TopicPartition

from vigie.archive import Record, to_record
from vigie.bus import Sink
from vigie.config import Settings
from vigie.envelope import make_envelope
from vigie.heartbeat import Heartbeat

log = logging.getLogger(__name__)

SNAPSHOT_S = 60.0
POLL_MS = 1000
MAX_POLL = 2000
MAX_BUFFER = 5000  # records held per partition while waiting for a slower one


class SnapshotError(RuntimeError):
    """The service cannot resume without losing or repeating input."""


class Signal(Protocol):
    topic_in: str
    topic_out: str
    rules_version: int

    def feed(self, rec: Record, clock: int) -> list[tuple[bytes, dict]]: ...  # results as (key, payload)

    def dump(self) -> dict: ...

    def load(self, state: dict) -> None: ...


def payload(rec: Record) -> dict:
    """The envelope's payload. Raises ValueError, KeyError or TypeError on anything else."""
    return json.loads(rec.value)["payload"]


class Merge:
    """K-way merge on (running max of ingested_at in the partition, partition). A record leaves only when every
    partition has one waiting, so nothing that arrives later can sort before it."""

    def __init__(self, partitions: Iterable[int], positions: dict[int, tuple[int, int]] | None = None):
        self._pos = dict(positions or dict.fromkeys(sorted(partitions), (0, 0)))  # next unreleased offset, last released sort time
        self._queues: dict[int, deque[tuple[int, Record]]] = {p: deque() for p in self._pos}

    def push(self, rec: Record) -> None:
        q = self._queues[rec.partition]
        last = q[-1][0] if q else self._pos[rec.partition][1]
        q.append((max(last, int(rec.ingested_at.timestamp() * 1000)), rec))

    def release(self) -> Iterator[tuple[Record, int]]:
        while all(self._queues.values()):
            p = min(self._queues, key=lambda p: (self._queues[p][0][0], p))
            clock, rec = self._queues[p].popleft()
            self._pos[p] = (rec.offset + 1, clock)
            yield rec, clock

    def positions(self) -> dict[int, tuple[int, int]]:
        return dict(self._pos)

    def buffered(self, partition: int) -> int:
        return len(self._queues[partition])


def snapshot_path(settings: Settings, signal: Signal) -> Path:
    return settings.state_dir / f"{signal.topic_out}.json.gz"


def write_snapshot(path: Path, signal: Signal, merge: Merge) -> None:
    data = {"rules_version": signal.rules_version, "positions": merge.positions(), "state": signal.dump()}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(gzip.compress(json.dumps(data, separators=(",", ":")).encode(), compresslevel=1))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_snapshot(path: Path, signal: Signal) -> Merge:
    """Loads the state into `signal` and returns the merge positioned where it stopped."""
    try:
        data = json.loads(gzip.decompress(path.read_bytes()))
    except FileNotFoundError:
        raise SnapshotError(f"no snapshot at {path}: run `vigie recompute`, or pass --fresh to start from the oldest Kafka record") from None
    except (OSError, EOFError, ValueError) as e:
        raise SnapshotError(f"unreadable snapshot {path} ({e!r}): run `vigie recompute`") from e
    if data["rules_version"] != signal.rules_version:
        raise SnapshotError(f"snapshot has rules version {data['rules_version']}, this code has {signal.rules_version}: run `vigie recompute`")
    signal.load(data["state"])
    pos = {int(p): (o, t) for p, (o, t) in data["positions"].items()}
    return Merge(pos, pos)


def _kafka_consumer(settings: Settings, signal: Signal) -> Any:
    from aiokafka import AIOKafkaConsumer

    return AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=signal.topic_out,  # commits only show lag; the snapshot is authoritative
        enable_auto_commit=False,
        auto_offset_reset="none",  # never jump silently
    )


async def _resume(consumer: Any, settings: Settings, signal: Signal, partitions: list[int], fresh: bool) -> Merge:
    tps = [TopicPartition(signal.topic_in, p) for p in partitions]
    begin, end = await consumer.beginning_offsets(tps), await consumer.end_offsets(tps)
    path = snapshot_path(settings, signal)
    if fresh and not path.exists():
        merge = Merge(partitions, {tp.partition: (begin[tp], 0) for tp in tps})
    else:
        merge = read_snapshot(path, signal)
    pos = merge.positions()
    if sorted(pos) != partitions:
        raise SnapshotError(f"snapshot covers partitions {sorted(pos)}, {signal.topic_in} has {partitions}: run `vigie recompute`")
    consumer.assign(tps)  # once only: a second assign during aiokafka's coordinator lookup kills the consumer
    for tp in tps:
        offset = pos[tp.partition][0]
        if offset < begin[tp]:
            raise SnapshotError(f"{tp.topic}/{tp.partition}: offset {offset} is past Kafka retention (oldest {begin[tp]}): run `vigie recompute`")
        if offset > end[tp]:
            raise SnapshotError(f"{tp.topic}/{tp.partition}: offset {offset} is beyond the end ({end[tp]}): run `vigie recompute`")
        consumer.seek(tp, offset)
    return merge


async def run_signal(
    settings: Settings, signal: Signal, sink: Sink, hb: Heartbeat,
    consumer_factory: Callable[[Settings, Signal], Any] | None = None, fresh: bool = False,
) -> None:
    consumer = (consumer_factory or _kafka_consumer)(settings, signal)
    partitions = sorted(await sink.partitions(signal.topic_in))
    await consumer.start()
    try:
        merge = await _resume(consumer, settings, signal, partitions, fresh)
        path, saved_at = snapshot_path(settings, signal), time.monotonic()
        while True:
            for msgs in (await consumer.getmany(timeout_ms=POLL_MS, max_records=MAX_POLL)).values():
                for m in msgs:
                    merge.push(to_record(m.topic, m.partition, m.offset, m.key, m.value, m.timestamp))
            for rec, clock in merge.release():
                hb.beat()  # on input, not on results: a quiet signal is healthy, a stalled partition is not
                for key, result in signal.feed(rec, clock):
                    await sink.send(signal.topic_out, key, make_envelope(signal.topic_out, result))
            full = {TopicPartition(signal.topic_in, p) for p in merge.positions() if merge.buffered(p) >= MAX_BUFFER}
            consumer.resume(*(consumer.paused() - full))
            consumer.pause(*full)
            if time.monotonic() - saved_at >= SNAPSHOT_S:
                await sink.flush()  # results first: a crash after this repeats some, never loses one
                t = time.monotonic()
                await asyncio.to_thread(write_snapshot, path, signal, merge)
                await consumer.commit({TopicPartition(signal.topic_in, p): o for p, (o, _) in merge.positions().items()})
                saved_at = time.monotonic()
                if saved_at - t > 1:
                    log.info("snapshot took %.1f s, %d bytes", saved_at - t, path.stat().st_size)
    finally:
        await consumer.stop()
