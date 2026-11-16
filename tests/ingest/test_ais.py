import asyncio
import json
from pathlib import Path

import pytest

from tests.fakes import MemorySink
from vigie.config import Settings, load_regions
from vigie.heartbeat import Heartbeat
from vigie.ingest import ais
from vigie.ingest.ais import ais_key, build_subscription, run_ais

REGIONS = load_regions(Path("config/regions.yaml"))


class FakeWS:
    def __init__(self, frames):
        self.frames, self.sent = list(frames), []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, data):
        self.sent.append(data)

    async def recv(self):
        if self.frames:
            return self.frames.pop(0)
        await asyncio.Event().wait()  # then go silent


class FakeConnect:
    def __init__(self, conns):
        self.conns, self.used = [FakeWS(f) for f in conns], []

    def __call__(self, url, **kw):
        if not self.conns:
            raise ConnectionRefusedError("no more fake connections")
        ws = self.conns.pop(0)
        self.used.append(ws)
        return ws


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(ais, "BACKOFF_MIN", 0.001)
    monkeypatch.setattr(ais, "BACKOFF_MAX", 0.002)
    monkeypatch.setattr(ais, "IDLE_TIMEOUT", 0.05)


async def run_briefly(conns, seconds=0.2):
    sink, connect = MemorySink(), FakeConnect(conns)
    task = asyncio.create_task(
        run_ais(Settings(aisstream_api_key="k"), REGIONS, sink, Heartbeat(None), connect=connect)
    )
    await asyncio.sleep(seconds)
    assert not task.done(), task.exception()  # run_ais must never exit on its own
    task.cancel()
    return sink, connect


def test_subscription_boxes():
    sub = build_subscription("k", REGIONS)
    assert sub["APIKey"] == "k"
    assert sub["BoundingBoxes"][0] == [[53.5, 9.5], [66.0, 30.5]]
    assert len(sub["BoundingBoxes"]) == 3  # aircraft-only regions are not subscribed


def test_key_missing_metadata_is_none():
    assert ais_key({"MessageType": "Weird"}) is None
    assert ais_key({"MetaData": {"MMSI": 123}}) == b"123"


async def test_forwards_messages_and_unknown_types():
    frames = [
        json.dumps({"MessageType": "PositionReport", "MetaData": {"MMSI": 123}}),
        json.dumps({"MessageType": "BrandNewType"}),
        "not json",
    ]
    sink, _ = await run_briefly([frames])
    assert [k for _, k, _ in sink.sent] == [b"123", None, None]
    assert {t for t, _, _ in sink.sent} == {"raw.ais"}
    assert json.loads(sink.sent[2][2])["payload"] == "not json"


async def test_subscription_sent_first():
    _, connect = await run_briefly([[json.dumps({"MetaData": {"MMSI": 1}})]])
    assert json.loads(connect.used[0].sent[0])["APIKey"] == "k"


async def test_error_frame_triggers_reconnect():
    sink, connect = await run_briefly([[json.dumps({"error": "bad key"})], []])
    assert len(connect.used) == 2
    assert sink.sent == []


async def test_silent_socket_triggers_reconnect():
    _, connect = await run_briefly([[], []])
    assert len(connect.used) == 2


async def test_connect_failure_keeps_retrying():
    sink, connect = await run_briefly([])  # every connect raises
    assert sink.sent == []  # survived, did not crash the task


class BrokenSink:
    async def send(self, topic, key, value):
        raise RuntimeError("broker down")


async def test_sink_failure_crashes_instead_of_reconnecting():
    connect = FakeConnect([[json.dumps({"MetaData": {"MMSI": 1}})], []])
    with pytest.raises(RuntimeError, match="broker down"):
        await asyncio.wait_for(
            run_ais(Settings(aisstream_api_key="k"), REGIONS, BrokenSink(), Heartbeat(None), connect=connect), 1
        )
