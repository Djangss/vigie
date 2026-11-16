"""adsb.lol poller: military feed + focus-region points -> raw.adsb, one message per aircraft, keyed by hex."""

import asyncio
import logging
import time
from typing import Any

import httpx

from vigie.bus import Sink
from vigie.config import Region, Settings
from vigie.envelope import TOPICS, make_envelope
from vigie.heartbeat import Heartbeat

log = logging.getLogger(__name__)

ADSB_BASE = "https://api.adsb.lol"
MIL_URL = f"{ADSB_BASE}/v2/mil"
USER_AGENT = "vigie/0.1 (+https://github.com/Djangss/vigie)"
TIMEOUT_S = 10.0
BACKOFF_MIN, BACKOFF_MAX = 1.0, 300.0
RATE_LIMIT_MIN = 60.0  # adsb.lol sends no rate-limit headers; a 429 means slow down hard
POINT_GAP_S = 1.0  # spacing between region requests, to stay polite


def adsb_urls(regions: list[Region]) -> list[str]:
    return [f"{ADSB_BASE}/v2/point/{lat}/{lon}/{radius}" for r in regions for lat, lon, radius in r.adsb_points]


def split_aircraft(url: str, body: Any) -> list[tuple[bytes | None, dict]]:
    acs = body.get("ac") if isinstance(body, dict) else None
    if acs is None and not (isinstance(body, dict) and "ac" in body):
        return [(None, {"url": url, "now": None, "ac": None, "body": body})]  # schema drift: keep it all
    out = []
    for ac in acs or []:
        hex_ = ac.get("hex") if isinstance(ac, dict) else None
        out.append((str(hex_).encode() if hex_ else None, {"url": url, "now": body.get("now"), "ac": ac}))
    return out


def _has_aircraft_list(body: Any) -> bool:
    return isinstance(body, dict) and isinstance(body.get("ac"), list | None) and "ac" in body


def _retry_after(resp: httpx.Response) -> float:
    try:
        return float(resp.headers.get("Retry-After", 0))
    except ValueError:  # HTTP-date form: ignore, use the floor
        return 0.0


class _Poller:
    def __init__(self, client: httpx.AsyncClient, sink: Sink, hb: Heartbeat):
        self.client, self.sink, self.hb = client, sink, hb
        self.backoff: dict[str, float] = {}
        self.not_before: dict[str, float] = {}

    async def poll(self, url: str) -> None:
        if time.monotonic() < self.not_before.get(url, 0):
            return
        try:
            r = await self.client.get(url, timeout=TIMEOUT_S, headers={"User-Agent": USER_AGENT})
            r.raise_for_status()
            body = r.json()
        except (httpx.HTTPError, ValueError) as e:  # 429/5xx/timeout/bad JSON: skip this URL for a while
            b = min(self.backoff.get(url, BACKOFF_MIN / 2) * 2, BACKOFF_MAX)
            self.backoff[url] = b
            resp = getattr(e, "response", None)
            if resp is not None and resp.status_code == 429:
                b = max(_retry_after(resp), RATE_LIMIT_MIN)
            self.not_before[url] = time.monotonic() + b
            log.warning("adsb poll %s failed (%r), backing off %.0fs", url, e, b)
            return
        self.backoff.pop(url, None)
        for key, record in split_aircraft(url, body):
            await self.sink.send(TOPICS["adsb"], key, make_envelope("adsb", record))
        if _has_aircraft_list(body):  # unexpected shape: archived, but let the monitor go red
            self.hb.beat()


async def run_adsb(settings: Settings, regions: list[Region], sink: Sink, hb: Heartbeat, client: httpx.AsyncClient) -> None:
    poller = _Poller(client, sink, hb)
    urls = adsb_urls(regions)

    async def mil_loop():
        while True:
            await poller.poll(MIL_URL)
            await asyncio.sleep(settings.mil_poll_s)

    async def points_loop():
        while True:
            for url in urls:
                await poller.poll(url)
                await asyncio.sleep(POINT_GAP_S)
            await asyncio.sleep(settings.adsb_poll_s)

    async with asyncio.TaskGroup() as tg:  # a sink error in either loop cancels both and propagates
        tg.create_task(mil_loop())
        tg.create_task(points_loop())
