"""aisstream.io WebSocket ingestor: raw messages -> raw.ais, keyed by MMSI."""

import asyncio
import json
import logging
import time

import websockets
from websockets.exceptions import WebSocketException

from vigie.bus import Sink
from vigie.config import Region, Settings
from vigie.envelope import TOPICS, make_envelope
from vigie.heartbeat import Heartbeat

log = logging.getLogger(__name__)

AIS_URL = "wss://stream.aisstream.io/v0/stream"
BACKOFF_MIN, BACKOFF_MAX = 1.0, 60.0
IDLE_TIMEOUT = 120.0  # no frame for this long = dead socket
HEALTHY_RESET = 60.0  # streaming this long resets the backoff


class SourceError(Exception):
    pass


# TimeoutError and connection errors are OSError subclasses
SOURCE_ERRORS = (OSError, WebSocketException, SourceError)


def build_subscription(api_key: str, regions: list[Region]) -> dict:
    # aisstream corner format: [[lat, lon], [lat, lon]]
    return {
        "APIKey": api_key,
        "BoundingBoxes": [[[r.bbox[0], r.bbox[1]], [r.bbox[2], r.bbox[3]]] for r in regions if r.ais],
    }


def ais_key(msg: dict) -> bytes | None:
    try:
        return str(msg["MetaData"]["MMSI"]).encode()
    except (KeyError, TypeError):
        return None


async def _stream(ws, sink: Sink, hb: Heartbeat) -> None:
    while True:
        frame = await asyncio.wait_for(ws.recv(), IDLE_TIMEOUT)
        try:
            msg = json.loads(frame)
        except ValueError:
            msg = None
        if isinstance(msg, dict) and "error" in msg:
            raise SourceError(msg["error"])
        payload = msg if msg is not None else (frame.decode() if isinstance(frame, bytes) else frame)
        key = ais_key(msg) if isinstance(msg, dict) else None
        await sink.send(TOPICS["ais"], key, make_envelope("ais", payload))
        hb.beat()


async def run_ais(settings: Settings, regions: list[Region], sink: Sink, hb: Heartbeat, connect=websockets.connect) -> None:
    sub = json.dumps(build_subscription(settings.aisstream_api_key or "", regions))
    backoff = BACKOFF_MIN
    while True:
        started = time.monotonic()
        try:
            async with connect(AIS_URL, max_size=2**22) as ws:
                await ws.send(sub)  # aisstream drops the socket if not sent within 3 s
                await _stream(ws, sink, hb)
        except SOURCE_ERRORS as e:  # source-side failures: reconnect. Sink errors propagate (crash + restart).
            log.warning("ais stream ended: %r", e)
        if time.monotonic() - started > HEALTHY_RESET:
            backoff = BACKOFF_MIN
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, BACKOFF_MAX)
