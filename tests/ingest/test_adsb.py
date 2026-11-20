import asyncio
import json
from pathlib import Path

import httpx
import pytest

from tests.fakes import MemorySink
from vigie.config import Settings, load_regions
from vigie.heartbeat import Heartbeat
from vigie.ingest import adsb
from vigie.ingest.adsb import MIL_URL, adsb_urls, run_adsb, split_aircraft


@pytest.fixture(autouse=True)
def _no_gap(monkeypatch):
    monkeypatch.setattr(adsb, "MIN_GAP_S", 0.0)


async def test_requests_spaced_across_urls(respx_mock, monkeypatch):
    # one per-IP limit shared by the mil and points loops: concurrent polls must still be spaced
    monkeypatch.setattr(adsb, "MIN_GAP_S", 0.2)
    respx_mock.get(url__startswith="https://opendata.adsb.fi/").respond(200, json={"now": 1, "ac": []})
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        t0 = adsb.time.monotonic()
        await asyncio.gather(*(p.poll(f"{adsb.ADSB_BASE}/v2/mil?{i}") for i in range(3)))
    assert adsb.time.monotonic() - t0 >= 0.4


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(adsb, "BACKOFF_MIN", 0.01)
    monkeypatch.setattr(adsb, "POINT_GAP_S", 0.0)
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 0.01)


async def run_briefly(regions, seconds=0.15):
    sink = MemorySink()
    s = Settings(adsb_poll_s=0.01, mil_poll_s=0.01)
    async with httpx.AsyncClient() as client:
        task = asyncio.create_task(run_adsb(s, regions, sink, Heartbeat(None), client))
        await asyncio.sleep(seconds)
        assert not task.done(), task.exception()
        task.cancel()
    return sink


def test_urls():
    urls = adsb_urls(load_regions(Path("config/regions.yaml")))
    assert urls[0] == "https://opendata.adsb.fi/api/v3/lat/55.0/lon/15.0/dist/250"
    assert len(urls) == 12


def test_split_handles_missing_hex_and_empty():
    out = split_aircraft("u", {"now": 1, "ac": [{"hex": "ae1234"}, {"flight": "X"}]})
    assert out[0] == (b"ae1234", {"url": "u", "now": 1, "ac": {"hex": "ae1234"}})
    assert out[1][0] is None
    assert split_aircraft("u", {"now": 1})[0][1]["body"] == {"now": 1}  # missing "ac" = drift, archived whole
    assert split_aircraft("u", {"now": 1, "ac": None}) == []


async def test_mil_poll_sends_one_message_per_aircraft(respx_mock):
    respx_mock.get(MIL_URL).respond(200, json={"now": 5, "ac": [{"hex": "a"}, {"hex": "b"}]})
    sink = await run_briefly([], seconds=0.005)
    assert [k for _, k, _ in sink.sent[:2]] == [b"a", b"b"]
    assert json.loads(sink.sent[0][2])["payload"]["url"] == MIL_URL


async def test_429_skips_and_continues(respx_mock):
    respx_mock.get(MIL_URL).mock(
        side_effect=[httpx.Response(429), httpx.Response(200, json={"now": 1, "ac": [{"hex": "a"}]})]
        + [httpx.Response(200, json={"now": 1, "ac": []})] * 100
    )
    sink = await run_briefly([])
    assert [k for _, k, _ in sink.sent] == [b"a"]


async def test_timeout_and_bad_json_survive(respx_mock):
    respx_mock.get(MIL_URL).mock(
        side_effect=[httpx.ReadTimeout("slow"), httpx.Response(200, text="<html>")]
        + [httpx.Response(200, json={"now": 1, "ac": [{"hex": "z"}]})] * 100
    )
    sink = await run_briefly([])
    assert sink.sent and sink.sent[0][1] == b"z"


async def test_region_points_polled(respx_mock):
    regions = load_regions(Path("config/regions.yaml"))
    respx_mock.get(MIL_URL).respond(200, json={"now": 1, "ac": []})
    route = respx_mock.get(url__startswith="https://opendata.adsb.fi/api/v3/lat/").respond(200, json={"now": 1, "ac": [{"hex": "p"}]})
    sink = await run_briefly(regions)
    assert route.call_count >= 9
    assert all(t == "raw.adsb" for t, _, _ in sink.sent)


async def test_429_honours_retry_after(respx_mock, monkeypatch):
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 60)
    respx_mock.get(MIL_URL).respond(429, headers={"Retry-After": "120"})
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        await p.poll(MIL_URL)
    assert 119 < p.not_before[adsb.ALL] - adsb.time.monotonic() <= 120


async def test_429_honours_ratelimit_reset(respx_mock, monkeypatch):
    # daily quota (seen on adsb.lol): 429 with x-ratelimit-reset in seconds, far beyond BACKOFF_MAX
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 60)
    headers = {"x-ratelimit-limit": "500, 500;w=86400", "x-ratelimit-remaining": "0", "x-ratelimit-reset": "43365"}
    respx_mock.get(MIL_URL).respond(429, headers=headers)
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        await p.poll(MIL_URL)
    assert 43364 < p.not_before[adsb.ALL] - adsb.time.monotonic() <= 43365


async def test_429_without_header_waits_rate_limit_min(respx_mock, monkeypatch):
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 60)
    respx_mock.get(MIL_URL).respond(429)
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        await p.poll(MIL_URL)
    assert 59 < p.not_before[adsb.ALL] - adsb.time.monotonic() <= 60


def test_split_unexpected_body_archived_whole():
    assert split_aircraft("u", {"aircraft": [1]}) == [(None, {"url": "u", "now": None, "ac": None, "body": {"aircraft": [1]}})]
    assert split_aircraft("u", None)[0][0] is None
    assert split_aircraft("u", [1, 2])[0][1]["body"] == [1, 2]


def test_split_non_string_hex_coerced():
    assert split_aircraft("u", {"ac": [{"hex": 123}]})[0][0] == b"123"


async def test_no_heartbeat_when_body_unexpected(respx_mock):
    respx_mock.get(MIL_URL).respond(200, json={"renamed": []})
    hb = Heartbeat(None)
    sink = MemorySink()
    async with httpx.AsyncClient() as client:
        await adsb._Poller(client, sink, hb).poll(MIL_URL)
    assert len(sink.sent) == 1 and hb._active is False


async def test_429_pauses_every_url(respx_mock, monkeypatch):
    # the rate limit is per client IP: after a 429 on one URL, polling the others only extends the ban
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 60)
    respx_mock.get(MIL_URL).respond(429)
    point = respx_mock.get(url__startswith="https://opendata.adsb.fi/api/v3/lat/").respond(200, json={"now": 1, "ac": []})
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        await p.poll(MIL_URL)
        await p.poll("https://opendata.adsb.fi/api/v3/lat/1/lon/2/dist/250")
    assert point.call_count == 0


async def test_repeated_429_doubles_pause(respx_mock, monkeypatch):
    monkeypatch.setattr(adsb, "RATE_LIMIT_MIN", 60)
    respx_mock.get(MIL_URL).respond(429)
    async with httpx.AsyncClient() as client:
        p = adsb._Poller(client, MemorySink(), Heartbeat(None))
        await p.poll(MIL_URL)
        p.not_before.clear()  # pretend the first pause has elapsed
        await p.poll(MIL_URL)
    assert 119 < max(p.not_before.values()) - adsb.time.monotonic() <= 120
