"""GDELT 2.0 15-minute events export -> raw.gdelt, one message per event row, keyed by GLOBALEVENTID."""

import asyncio
import io
import logging
import os
import zipfile
from collections.abc import Iterator

import httpx

from vigie.bus import Sink
from vigie.config import Settings
from vigie.envelope import TOPICS, make_envelope
from vigie.heartbeat import Heartbeat

log = logging.getLogger(__name__)

LASTUPDATE_URL = "https://data.gdeltproject.org/gdeltv2/lastupdate.txt"
CYCLE_S = 300.0
STATE_FILE = "gdelt_last.txt"


def parse_lastupdate(text: str) -> str | None:
    for line in text.splitlines():
        parts = line.split()
        if parts and parts[-1].endswith(".export.CSV.zip"):
            return parts[-1]
    return None


def iter_export_rows(zip_bytes: bytes) -> Iterator[list[str]]:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        text = z.read(z.namelist()[0]).decode("utf-8", errors="replace")
    for line in text.splitlines():
        if line:
            yield line.split("\t")


async def ingest_once(settings: Settings, sink: Sink, hb: Heartbeat, client: httpx.AsyncClient) -> None:
    state = settings.state_dir / STATE_FILE
    try:
        r = await client.get(LASTUPDATE_URL, timeout=30, follow_redirects=True)
        r.raise_for_status()
        url = parse_lastupdate(r.text)
        if not url or (state.exists() and state.read_text() == url):
            return
        z = await client.get(url, timeout=120, follow_redirects=True)  # lastupdate lists http:// URLs that 301 to https
        z.raise_for_status()
        rows = list(iter_export_rows(z.content))  # parse fully first: a corrupt zip sends nothing
    except (httpx.HTTPError, zipfile.BadZipFile) as e:
        log.warning("gdelt cycle failed, retrying next cycle: %r", e)
        return
    for row in rows:
        await sink.send(TOPICS["gdelt"], row[0].encode(), make_envelope("gdelt", {"file": url, "row": row}))
    await sink.flush()  # only mark the file done once Redpanda has every row
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    tmp = state.with_suffix(".tmp")
    tmp.write_text(url)
    os.replace(tmp, state)  # atomic: a crash never leaves a half-written state file
    hb.beat()


async def run_gdelt(settings: Settings, sink: Sink, hb: Heartbeat, client: httpx.AsyncClient) -> None:
    while True:
        await ingest_once(settings, sink, hb, client)
        await asyncio.sleep(CYCLE_S)
