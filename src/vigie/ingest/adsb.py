"""adsb.fi open-data poller: military feed + focus-region points -> raw.adsb, one message per aircraft, keyed by hex."""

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

ADSB_BASE = "https://opendata.adsb.fi/api"
MIL_URL = f"{ADSB_BASE}/v2/mil"
USER_AGENT = "vigie/0.1 (+https://github.com/Djangss/vigie)"
TIMEOUT_S = 10.0
BACKOFF_MIN, BACKOFF_MAX = 1.0, 300.0
RATE_LIMIT_MIN = 60.0  # floor for a 429 pause when no header says how long to wait
POINT_GAP_S = 3.0  # spacing between region requests, to stay polite
MIN_GAP_S = 1.5  # adsb.fi allows ~1 req/s per IP; spacing across both loops, measured OK at 1.5 s
ALL = "*"  # not_before key for a pause that blocks every URL


def adsb_urls(regions: list[Region]) -> list[str]:
    return [f"{ADSB_BASE}/v3/lat/{lat}/lon/{lon}/dist/{radius}" for r in regions for lat, lon, radius in r.adsb_points]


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
    """Seconds the server asks us to wait: Retry-After, or x-ratelimit-reset (e.g. a daily quota)."""
    waits = [0.0]
    for name in ("Retry-After", "x-ratelimit-reset"):
        try:  # x-ratelimit-reset may list several policies ("a, b"): the first is the one that tripped
            waits.append(float(resp.headers.get(name, "0").split(",")[0]))
        except ValueError:  # HTTP-date form: ignore, use the floor
            pass
    return max(waits)


class _Poller:
    def __init__(self, client: httpx.AsyncClient, sink: Sink, hb: Heartbeat):
        self.client, self.sink, self.hb = client, sink, hb
        self.backoff: dict[str, float] = {}
        self.not_before: dict[str, float] = {}
        self.rate_limited = 0.0  # last 429 pause; doubles while 429s continue
        self.gap_lock, self.last_request = asyncio.Lock(), 0.0

    async def poll(self, url: str) -> None:
        if time.monotonic() < max(self.not_before.get(url, 0), self.not_before.get(ALL, 0)):
            return
        async with self.gap_lock:  # the mil and points loops share one per-IP limit
            await asyncio.sleep(max(0.0, self.last_request + MIN_GAP_S - time.monotonic()))
            self.last_request = time.monotonic()
        try:
            r = await self.client.get(url, timeout=TIMEOUT_S, headers={"User-Agent": USER_AGENT})
            r.raise_for_status()
            body = r.json()
        except (httpx.HTTPError, ValueError) as e:  # 429/5xx/timeout/bad JSON: skip this URL for a while
            b = min(self.backoff.get(url, BACKOFF_MIN / 2) * 2, BACKOFF_MAX)
            self.backoff[url] = b
            resp = getattr(e, "response", None)
            key = url
            if resp is not None and resp.status_code == 429:  # limit is per client IP: pause every URL
                self.rate_limited = min(max(self.rate_limited * 2, RATE_LIMIT_MIN), BACKOFF_MAX)
                b, key = max(_retry_after(resp), self.rate_limited), ALL
            self.not_before[key] = time.monotonic() + b
            log.warning("adsb poll %s failed (%r), backing off %.0fs", url, e, b)
            return
        self.backoff.pop(url, None)
        self.rate_limited = 0.0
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
