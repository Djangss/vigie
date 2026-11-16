import asyncio
import logging

import httpx

log = logging.getLogger(__name__)


class Heartbeat:
    """Pushes to an Uptime Kuma push URL, but only if work happened since the last push."""

    def __init__(self, url: str | None, every_s: float = 60, client: httpx.AsyncClient | None = None):
        self.url, self.every_s, self._client = url, every_s, client
        self._active = False

    def beat(self) -> None:
        self._active = True

    async def run(self) -> None:
        if not self.url:
            await asyncio.Event().wait()  # no monitor configured: idle forever
        client = self._client or httpx.AsyncClient(timeout=10)
        while True:
            await asyncio.sleep(self.every_s)
            if not self._active:
                continue
            self._active = False
            try:
                (await client.get(self.url)).raise_for_status()
            except httpx.HTTPError as e:
                log.warning("heartbeat push failed: %s", e)
