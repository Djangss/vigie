"""Archiver: all raw.* and signal.* topics -> hourly Parquet on object storage. At-least-once:
offsets are committed only after the batch is written; a failed write is retried, never dropped."""

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import FileSystem

from vigie.config import Settings
from vigie.envelope import SIGNAL_TOPICS, TOPICS
from vigie.heartbeat import Heartbeat

log = logging.getLogger(__name__)

FLUSH_RECORDS = 10_000  # bytes + strings + Arrow copies must fit the 256m container
FLUSH_S = 300.0
RETRY_S = 30.0
POLL_MS = 1000

SCHEMA = pa.schema(
    [
        ("ingested_at", pa.timestamp("ms", tz="UTC")),
        ("key", pa.string()),
        ("value", pa.string()),
        ("partition", pa.int32()),
        ("offset", pa.int64()),
    ]
)


@dataclass
class Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    ingested_at: datetime


def to_record(topic: str, partition: int, offset: int, key: bytes | None, value: bytes, kafka_ts_ms: int) -> Record:
    try:
        ts = datetime.fromisoformat(json.loads(value)["ingested_at"])
    except (ValueError, KeyError, TypeError):  # not an envelope: fall back to broker time
        ts = datetime.fromtimestamp(kafka_ts_ms / 1000, UTC)
    return Record(topic, partition, offset, key, value, ts)


def object_path(bucket: str, topic: str, ts: datetime, batch_id: str) -> str:
    return f"{bucket}/{topic}/dt={ts:%Y-%m-%d}/hour={ts:%H}/{batch_id}.parquet"


def write_batch(fs: FileSystem, bucket: str, records: list[Record]) -> list[str]:
    groups: dict[tuple[str, str], list[Record]] = defaultdict(list)
    for r in records:
        groups[(r.topic, r.ingested_at.strftime("%Y-%m-%d %H"))].append(r)
    batch_id, paths = uuid.uuid4().hex, []
    for (topic, _), recs in groups.items():
        path = object_path(bucket, topic, recs[0].ingested_at, batch_id)
        table = pa.table(
            {
                "ingested_at": [r.ingested_at for r in recs],
                "key": [r.key.decode("utf-8", "replace") if r.key is not None else None for r in recs],
                "value": [r.value.decode("utf-8", "replace") for r in recs],
                "partition": [r.partition for r in recs],
                "offset": [r.offset for r in recs],
            },
            schema=SCHEMA,
        )
        fs.create_dir(path.rsplit("/", 1)[0], recursive=True)
        pq.write_table(table, path, filesystem=fs, compression="zstd")
        paths.append(path)
    return paths


def _kafka_consumer(settings: Settings) -> Any:
    from aiokafka import AIOKafkaConsumer

    return AIOKafkaConsumer(
        *TOPICS.values(),
        *SIGNAL_TOPICS.values(),
        bootstrap_servers=settings.kafka_bootstrap,
        group_id="archiver",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


async def run_archiver(
    settings: Settings, fs: FileSystem, hb: Heartbeat, consumer_factory: Callable[[Settings], Any] | None = None
) -> None:
    consumer = (consumer_factory or _kafka_consumer)(settings)
    await consumer.start()
    batch: list[Record] = []
    first_at = 0.0
    try:
        while True:
            for msgs in (await consumer.getmany(timeout_ms=POLL_MS, max_records=FLUSH_RECORDS - len(batch))).values():
                for m in msgs:
                    if not batch:
                        first_at = time.monotonic()
                    batch.append(to_record(m.topic, m.partition, m.offset, m.key, m.value, m.timestamp))
            if batch and (len(batch) >= FLUSH_RECORDS or time.monotonic() - first_at >= FLUSH_S):
                while True:  # stop consuming until this batch is safe: bounded memory, no loss
                    try:
                        await asyncio.to_thread(write_batch, fs, settings.s3_bucket, batch)
                        break
                    except OSError as e:
                        log.warning("archive write failed, retrying in %ss: %r", RETRY_S, e)
                        await asyncio.sleep(RETRY_S)
                await consumer.commit()
                hb.beat()
                batch = []
    finally:
        await consumer.stop()
