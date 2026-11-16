"""Needs: cd deploy && docker compose up -d redpanda topics   (then VIGIE_IT=1 uv run pytest -m integration)"""

import asyncio
import os

import pytest
from pyarrow.fs import LocalFileSystem

from vigie import archive
from vigie.bus import KafkaSink
from vigie.config import Settings
from vigie.envelope import TOPICS, make_envelope
from vigie.heartbeat import Heartbeat

pytestmark = [pytest.mark.integration, pytest.mark.skipif(not os.environ.get("VIGIE_IT"), reason="VIGIE_IT not set")]
BOOTSTRAP = "localhost:19092"


async def test_envelopes_reach_parquet(tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "FLUSH_RECORDS", 1)
    monkeypatch.setattr(archive, "FLUSH_S", 0)
    sink = KafkaSink(BOOTSTRAP)
    await sink.start()
    for source, topic in TOPICS.items():
        await sink.send(topic, b"k", make_envelope(source, {"smoke": True}))
    await sink.stop()
    s = Settings(kafka_bootstrap=BOOTSTRAP, s3_bucket=str(tmp_path))
    task = asyncio.create_task(archive.run_archiver(s, LocalFileSystem(), Heartbeat(None)))
    for _ in range(100):
        topics = {p.parts[len(tmp_path.parts)] for p in tmp_path.rglob("*.parquet")}
        if topics >= set(TOPICS.values()):
            break
        await asyncio.sleep(0.2)
    task.cancel()
    assert topics >= set(TOPICS.values())
