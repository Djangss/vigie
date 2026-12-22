"""Rebuilds a signal from the raw Parquet archive with the live engine, then leaves a snapshot for the live service to
resume from. Stop the live service first: it would overwrite that snapshot."""

import logging
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from itertools import groupby

import pyarrow.parquet as pq
from pyarrow.fs import FileSelector, FileSystem

from vigie.archive import Record, to_record
from vigie.bus import Sink
from vigie.config import Settings
from vigie.envelope import make_envelope
from vigie.signals.engine import Merge, Signal, SnapshotError, snapshot_path, write_snapshot

log = logging.getLogger(__name__)


def iter_raw(fs: FileSystem, bucket: str, topic: str, end: datetime, start: datetime | None = None) -> Iterator[Record]:
    """The archived hours in [start, end), in order; inside an hour sorted by (partition, offset), each offset once.
    A hole in the offsets raises: results computed over it would silently differ from the live ones."""
    def hour_of(path: str) -> str:
        return path.rsplit("/", 1)[0]

    def hour_dir(t: datetime) -> str:
        return f"{bucket}/{topic}/dt={t:%Y-%m-%d}/hour={t:%H}"

    paths = sorted(f.path for f in fs.get_file_info(FileSelector(f"{bucket}/{topic}", recursive=True)) if f.path.endswith(".parquet"))
    paths = [p for p in paths if hour_of(p) < hour_dir(end) and (start is None or hour_of(p) >= hour_dir(start))]
    if not paths:
        raise SnapshotError(f"no {topic} objects before {end:%Y-%m-%d %H:%M} in {bucket}")

    def read(path: str) -> list[tuple]:
        cols = pq.read_table(path, filesystem=fs, partitioning=None).to_pydict()
        return list(zip(cols["partition"], cols["offset"], cols["ingested_at"], cols["value"]))

    following: dict[int, int] = {}
    with ThreadPoolExecutor(4) as pool:
        for hour, group in groupby(paths, hour_of):
            for p, o, ts, value in sorted(row for rows in pool.map(read, group) for row in rows):
                if o < following.get(p, 0):
                    continue  # the archiver is at-least-once
                if o > following.get(p, 0 if start is None else o):  # the archive begins at offset 0
                    raise SnapshotError(f"{topic}/{p}: offsets {following.get(p, 0)} to {o - 1} are missing from the archive, found at {hour}")
                following[p] = o + 1
                yield to_record(topic, p, o, None, value.encode(), round(ts.timestamp() * 1000))  # exactly what live builds


async def recompute(settings: Settings, fs: FileSystem, signal: Signal, sink: Sink, partitions: Iterable[int], end: datetime,
                    start: datetime | None = None) -> dict[str, int]:
    """`end` must be an hour the archiver has finished writing. Later records stay for the live service, from Kafka."""
    merge, counts = Merge(partitions), {"records": 0, "results": 0}
    for raw in iter_raw(fs, settings.s3_bucket, signal.topic_in, end, start):
        counts["records"] += 1
        merge.push(raw)
        for rec, clock in merge.release():
            for key, result in signal.feed(rec, clock):
                await sink.send(signal.topic_out, key, make_envelope(signal.topic_out, result))
                counts["results"] += 1
    await sink.flush()
    write_snapshot(snapshot_path(settings, signal), signal, merge)
    log.info("recomputed %s before %s: %s", signal.topic_out, f"{end:%Y-%m-%d %H:%M}", counts)
    return counts
