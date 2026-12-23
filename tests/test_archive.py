import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow.fs import LocalFileSystem

from vigie import archive
from vigie.archive import Record, object_path, run_archiver, to_record, write_batch
from vigie.config import Settings
from vigie.envelope import make_envelope
from vigie.heartbeat import Heartbeat


def rec(topic, hour, offset=0):
    ts = datetime(2026, 11, 16, hour, 30, tzinfo=UTC)
    return Record(topic, 0, offset, b"k", make_envelope("x", {"h": hour}, ts), ts)


def test_object_path():
    ts = datetime(2026, 11, 16, 7, 5, tzinfo=UTC)
    assert object_path("b", "raw.ais", ts, "id1") == "b/raw.ais/dt=2026-11-16/hour=07/id1.parquet"


def test_write_batch_splits_by_hour(tmp_path):
    paths = write_batch(LocalFileSystem(), str(tmp_path), [rec("raw.ais", 7), rec("raw.ais", 8, 1), rec("raw.adsb", 7)])
    assert len(paths) == 3
    assert any("/raw.ais/dt=2026-11-16/hour=08/" in p for p in paths)
    t = pq.read_table(paths[0])
    assert t.schema.field("offset").type == pa.int64()
    assert t.schema.field("partition").type == pa.int32()
    assert t.schema.field("ingested_at").type == pa.timestamp("ms", tz="UTC")


def test_envelope_time_wins_over_kafka_time():
    env = make_envelope("ais", {}, datetime(2026, 11, 16, 3, 0, tzinfo=UTC))
    r = to_record("raw.ais", 0, 5, None, env, 0)
    assert r.ingested_at == datetime(2026, 11, 16, 3, 0, tzinfo=UTC)


def test_non_envelope_value_still_archived(tmp_path):
    r = to_record("raw.ais", 0, 9, None, b"garbage", 1_763_272_800_000)  # 2025-11-16T06:00Z
    assert r.ingested_at == datetime(2025, 11, 16, 6, 0, tzinfo=UTC)
    (path,) = write_batch(LocalFileSystem(), str(tmp_path), [r])
    row = pq.read_table(path).to_pylist()[0]
    assert row["value"] == "garbage" and row["key"] is None and row["offset"] == 9


class FakeConsumer:
    def __init__(self, batches):
        self.batches, self.commits = list(batches), 0

    async def start(self): ...
    async def stop(self): ...

    async def getmany(self, timeout_ms=0, max_records=None):
        if self.batches:
            return {("raw.ais", 0): self.batches.pop(0)}
        await asyncio.sleep(timeout_ms / 1000)
        return {}

    async def commit(self):
        self.commits += 1


def kmsg(offset):
    env = make_envelope("ais", {"o": offset}, datetime(2026, 11, 16, 1, tzinfo=UTC))
    return SimpleNamespace(topic="raw.ais", partition=0, offset=offset, key=None, value=env, timestamp=0)


@pytest.fixture
def fast(monkeypatch):
    monkeypatch.setattr(archive, "FLUSH_RECORDS", 2)
    monkeypatch.setattr(archive, "FLUSH_S", 0.01)
    monkeypatch.setattr(archive, "RETRY_S", 0.02)
    monkeypatch.setattr(archive, "POLL_MS", 5)


async def test_commits_after_write(fast, tmp_path):
    consumer = FakeConsumer([[kmsg(0), kmsg(1)]])
    s = Settings(s3_bucket=str(tmp_path))
    task = asyncio.create_task(run_archiver(s, LocalFileSystem(), Heartbeat(None), lambda _: consumer))
    await asyncio.sleep(0.1)
    task.cancel()
    assert consumer.commits == 1
    assert len(list(tmp_path.rglob("*.parquet"))) == 1


async def test_no_commit_when_write_fails_then_retries(fast, tmp_path, monkeypatch):
    real, calls = archive.write_batch, []

    def flaky(fs, bucket, records):
        calls.append(len(records))
        if len(calls) == 1:
            raise OSError("s3 down")
        return real(fs, bucket, records)

    monkeypatch.setattr(archive, "write_batch", flaky)
    consumer = FakeConsumer([[kmsg(0), kmsg(1)]])
    task = asyncio.create_task(
        run_archiver(Settings(s3_bucket=str(tmp_path)), LocalFileSystem(), Heartbeat(None), lambda _: consumer)
    )
    await asyncio.sleep(0.01)
    assert consumer.commits == 0
    await asyncio.sleep(0.1)
    task.cancel()
    assert calls == [2, 2]  # same batch retried, not dropped
    assert consumer.commits == 1


async def test_getmany_never_overfills_batch(fast, tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "FLUSH_RECORDS", 3)
    monkeypatch.setattr(archive, "FLUSH_S", 999)
    asked = []

    class Recording(FakeConsumer):
        async def getmany(self, timeout_ms=0, max_records=None):
            asked.append(max_records)
            return await super().getmany(timeout_ms, max_records)

    consumer = Recording([[kmsg(0), kmsg(1)]])
    task = asyncio.create_task(
        run_archiver(Settings(s3_bucket=str(tmp_path)), LocalFileSystem(), Heartbeat(None), lambda _: consumer)
    )
    await asyncio.sleep(0.03)
    task.cancel()
    assert asked[0] == 3 and asked[1] == 1


def test_flush_records_fits_256m():
    assert archive.FLUSH_RECORDS <= 10_000


def test_archiver_subscribes_to_signal_topics(monkeypatch):
    import aiokafka

    seen = []
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", lambda *topics, **kw: seen.extend(topics))
    archive._kafka_consumer(Settings())
    assert set(seen) == {"raw.ais", "raw.adsb", "raw.gdelt", "signal.gps_jamming", "signal.ais_gap", "signal.loitering", "signal.rendezvous",
                         "signal.military_air"}
