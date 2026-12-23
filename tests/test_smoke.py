"""Needs: cd deploy && docker compose up -d redpanda topics   (then VIGIE_IT=1 uv run pytest -m integration)"""

import asyncio
import os

import pytest
from pyarrow.fs import LocalFileSystem

from vigie import archive
from vigie.bus import KafkaSink
from vigie.config import Settings, load_regions
from vigie.envelope import SIGNAL_TOPICS, TOPICS, make_envelope
from vigie.heartbeat import Heartbeat
from vigie.signals import engine
from vigie.signals.darkgap import DarkGap
from vigie.signals.jamming import Jamming
from vigie.signals.loitering import Loitering
from vigie.signals.military import Military
from vigie.signals.rendezvous import Rendezvous

pytestmark = [pytest.mark.integration, pytest.mark.skipif(not os.environ.get("VIGIE_IT"), reason="VIGIE_IT not set")]
BOOTSTRAP = "localhost:19092"
ALL_TOPICS = {**TOPICS, **SIGNAL_TOPICS}


async def test_envelopes_reach_parquet(tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "FLUSH_RECORDS", 1)
    monkeypatch.setattr(archive, "FLUSH_S", 0)
    sink = KafkaSink(BOOTSTRAP)
    await sink.start()
    for source, topic in ALL_TOPICS.items():
        await sink.send(topic, b"k", make_envelope(source, {"smoke": True}))
    await sink.stop()
    s = Settings(kafka_bootstrap=BOOTSTRAP, s3_bucket=str(tmp_path))
    task = asyncio.create_task(archive.run_archiver(s, LocalFileSystem(), Heartbeat(None)))
    for _ in range(100):
        topics = {p.parts[len(tmp_path.parts)] for p in tmp_path.rglob("*.parquet")}
        if topics >= set(ALL_TOPICS.values()):
            break
        await asyncio.sleep(0.2)
    task.cancel()
    assert topics >= set(ALL_TOPICS.values())


@pytest.mark.parametrize("cls", [Jamming, DarkGap, Loitering, Rendezvous, Military])
async def test_signal_service_starts_and_restarts(tmp_path, monkeypatch, cls):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)
    s, signal = Settings(kafka_bootstrap=BOOTSTRAP, state_dir=tmp_path), cls(load_regions(Settings().regions_path))
    snapshot = engine.snapshot_path(s, signal)
    sink = KafkaSink(BOOTSTRAP)
    await sink.start()
    try:
        for fresh in (True, False):
            before = snapshot.stat().st_mtime_ns if snapshot.exists() else 0
            task = asyncio.create_task(engine.run_signal(s, signal, sink, Heartbeat(None), fresh=fresh))
            for _ in range(100):
                if task.done() or (snapshot.exists() and snapshot.stat().st_mtime_ns > before):
                    break
                await asyncio.sleep(0.1)
            assert not task.done(), task.exception()
            assert snapshot.exists() and snapshot.stat().st_mtime_ns > before
            task.cancel()
            await asyncio.wait([task])
    finally:
        await sink.stop()
