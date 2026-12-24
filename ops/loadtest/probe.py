"""Observers. `broker` consumes raw.* and notes when each message became visible; `archive` does the same for the
Parquet objects; `filler` pushes the archiver's last partial batch out. Rows go to /out/<mode>.csv."""

import asyncio
import json
import os
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq
from aiokafka import AIOKafkaConsumer, TopicPartition
from messages import marks
from pyarrow.fs import FileSelector, FileType

from vigie.__main__ import s3_filesystem
from vigie.archive import FLUSH_RECORDS
from vigie.bus import KafkaSink
from vigie.config import Settings
from vigie.envelope import TOPICS

OUT = Path("/out")
LIST_S = 0.25


def status(mode: str, **kw) -> None:
    tmp = OUT / f"{mode}.status.tmp"
    tmp.write_text(json.dumps(kw))
    os.replace(tmp, OUT / f"{mode}.status")


def rows(topic, partition, offset, value: bytes, seen: float) -> str:
    return "".join(f"{topic},{partition},{offset},{s},{seq},{t},{int(seen * 1000)}\n" for s, seq, t in marks(value))


async def broker(s: Settings) -> None:
    consumer = AIOKafkaConsumer(bootstrap_servers=s.kafka_bootstrap, enable_auto_commit=False, auto_offset_reset="earliest")
    await consumer.start()
    consumer.assign([TopicPartition(t, p) for t in TOPICS.values() for p in range(3)])
    n = 0
    with open(OUT / "broker.csv", "w") as f:
        while True:
            got = await consumer.getmany(timeout_ms=200)
            seen = time.time()
            for tp, msgs in got.items():
                for m in msgs:
                    text = rows(tp.topic, tp.partition, m.offset, m.value, seen)
                    f.write(text)
                    n += bool(text)
            f.flush()
            status("broker", offsets=n)


def archive(s: Settings) -> None:
    fs = s3_filesystem(s)
    done: set[str] = set()
    offsets: set[tuple[str, int, int]] = set()
    with open(OUT / "archive.csv", "w") as f:
        while True:
            started = time.time()
            new = [i for i in fs.get_file_info(FileSelector(s.s3_bucket, recursive=True))
                   if i.type == FileType.File and i.path.endswith(".parquet") and i.path not in done]
            seen = time.time()
            for i in new:
                done.add(i.path)
                topic = i.path.split("/")[1]
                if not topic.startswith("raw."):
                    continue
                local = OUT / "raw" / i.path.split("/", 1)[1]
                local.parent.mkdir(parents=True, exist_ok=True)
                with fs.open_input_file(i.path) as src:
                    local.write_bytes(src.read())
                t = pq.ParquetFile(local).read()
                for p, o, v in zip(t["partition"].to_pylist(), t["offset"].to_pylist(), t["value"].to_pylist()):
                    text = rows(topic, p, o, v.encode(), seen)
                    f.write(text)
                    if text:
                        offsets.add((topic, p, o))
            f.flush()
            status("archive", offsets=len(offsets), objects=len(done))
            time.sleep(max(0.0, started + LIST_S - time.time()))


async def filler(s: Settings) -> None:
    sink = KafkaSink(s.kafka_bootstrap)
    await sink.start()
    for i in range(FLUSH_RECORDS):
        await sink.send(TOPICS["gdelt"], str(i).encode(), b'{"filler":1}')
    await sink.stop()


if __name__ == "__main__":
    settings, mode = Settings.from_env(), sys.argv[1]
    if mode == "bucket":
        from pyarrow.fs import S3FileSystem

        S3FileSystem(endpoint_override=settings.s3_endpoint.split("://")[1], scheme="http", access_key=settings.s3_access_key,
                     secret_key=settings.s3_secret_key, region="us-east-1", allow_bucket_creation=True).create_dir(settings.s3_bucket)
    elif mode == "archive":
        archive(settings)
    else:
        asyncio.run({"broker": broker, "filler": filler}[mode](settings))
