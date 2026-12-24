"""Fake aisstream (WebSocket), adsb.fi and GDELT (HTTP) on one port. The load is open-loop: messages are due at a fixed
rate and carry their due time, so a slow consumer shows up as latency. SIGUSR1 starts the fault, SIGUSR2 stops the load
and writes the ledger to /out/source.json."""

import asyncio
import io
import json
import os
import signal
import time
import zipfile

from messages import CORRUPT, RATES, Messages, corrupt_kind
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Response

ADSB_MAX_S = 15.0  # a poll returns the present: aircraft reports older than this are gone
GDELT_FILE_S = 30.0


class Source:
    def __init__(self, scale: float, fault: str, fault_s: float):
        self.rate = {k: v * scale for k, v in RATES.items()}
        self.fault, self.fault_s = fault, fault_s
        self.msgs = Messages()
        self.start: dict[str, float] = {}
        self.next = dict.fromkeys(RATES, 0)  # messages that existed at the source so far
        self.missed: dict[str, list[list[int]]] = {k: [] for k in RATES}  # [from, to) that no client was offered
        self.corrupt: dict[str, list[int]] = {}
        self.served_files: set[int] = set()
        self.max_lag = 0.0
        self.fault_at = self.stopped_at = None
        self.ws = None
        self.done = asyncio.Event()

    def active(self, *faults: str) -> bool:
        return self.fault in faults and self.fault_at is not None and time.time() < self.fault_at + self.fault_s

    def miss(self, source: str, a: int, b: int) -> None:
        spans = self.missed[source]
        if spans and spans[-1][1] == a:
            spans[-1][1] = b
        elif b > a:
            spans.append([a, b])

    async def begin_fault(self) -> None:
        self.fault_at = time.time()
        ws = self.ws
        if ws and self.fault in ("cut", "silent"):
            self.ws = None  # `silent`: the socket stays open and never carries anything again
            if self.fault == "cut":
                ws.transport.abort()

    def stop(self) -> None:
        self.stopped_at = time.time()
        if "gdelt" in self.start:
            self.next["gdelt"] = (int((self.stopped_at - self.start["gdelt"]) / GDELT_FILE_S) + 1) * self.per_file()
        self.done.set()

    # AIS
    async def ais_client(self, ws) -> None:
        await ws.recv()  # the subscription
        self.ws = ws
        self.start.setdefault("ais", time.time())
        await ws.wait_closed()
        if self.ws is ws:
            self.ws = None

    async def ais_loop(self) -> None:
        while not self.done.is_set():
            await asyncio.sleep(0.02)
            if "ais" not in self.start:
                continue
            due = int((time.time() - self.start["ais"]) * self.rate["ais"])
            while self.next["ais"] < due:
                seq = self.next["ais"]
                self.next["ais"] += 1
                t, ws = self.start["ais"] + seq / self.rate["ais"], self.ws
                if ws is None:
                    self.miss("ais", seq, seq + 1)
                    continue
                kind = corrupt_kind(seq) if self.active("corrupt") else None
                try:
                    await ws.send(self.msgs.ais(seq, t, kind))
                except ConnectionClosed:
                    self.miss("ais", seq, seq + 1)
                    continue
                self.max_lag = max(self.max_lag, time.time() - t)
                if kind:
                    self.corrupt.setdefault(kind, []).append(seq)

    # ADS-B
    def adsb(self) -> dict:
        now = time.time()
        due = int((now - self.start.setdefault("adsb", now)) * self.rate["adsb"])
        first = max(self.next["adsb"], due - int(ADSB_MAX_S * self.rate["adsb"]))
        self.miss("adsb", self.next["adsb"], first)
        self.next["adsb"] = due
        bad = self.active("corrupt")
        if bad:
            self.corrupt.setdefault("adsb_list_renamed", []).extend(range(first, due))
        return {"now": int(now * 1000), "aircraft" if bad else "ac": [self.msgs.aircraft_state(s, now) for s in range(first, due)]}

    # GDELT
    def per_file(self) -> int:
        return round(self.rate["gdelt"] * GDELT_FILE_S)

    def gdelt_index(self) -> int:
        now = time.time()
        return int((now - self.start.setdefault("gdelt", now)) / GDELT_FILE_S)

    def gdelt_zip(self, i: int) -> bytes:
        n, now, bad = self.per_file(), time.time(), self.active("corrupt")
        seqs = range(i * n, (i + 1) * n)
        self.served_files.add(i)
        if bad:
            self.corrupt.setdefault("gdelt_short_row", []).extend(seqs)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("export.CSV", "\n".join(self.msgs.gdelt_row(s, now, bad) for s in seqs))
        return buf.getvalue()

    async def http(self, conn, request):
        if self.active("cut"):
            conn.transport.abort()
            return Response(503, "cut", Headers(), b"")
        if self.active("silent"):
            await asyncio.sleep(3600)
        if self.done.is_set() and not request.path.startswith("/gdelt/"):
            body = b'{"now":0,"ac":[]}'
        elif request.path.startswith("/adsb/"):
            body = json.dumps(self.adsb(), separators=(",", ":")).encode()
        elif request.path.endswith("lastupdate.txt"):
            i = self.gdelt_index() if not self.done.is_set() else self.next["gdelt"] // self.per_file() - 1
            body = f"1 x http://data.gdeltproject.org/gdeltv2/{i}.export.CSV.zip\n".encode()
        elif request.path.endswith(".export.CSV.zip"):
            body = self.gdelt_zip(int(request.path.rsplit("/", 1)[1].split(".")[0]))
        else:
            return None  # WebSocket handshake
        return Response(200, "OK", Headers({"Content-Length": str(len(body)), "Connection": "close"}), body)

    def ledger(self) -> dict:
        n = self.per_file()
        for i in range(self.next["gdelt"] // n):
            if i not in self.served_files:
                self.miss("gdelt", i * n, (i + 1) * n)
        return {"start": self.start, "generated": self.next, "missed": self.missed, "corrupt": self.corrupt,
                "corrupt_kinds": list(CORRUPT), "max_send_lag_s": self.max_lag, "fault_at": self.fault_at,
                "stopped_at": self.stopped_at}


async def main() -> None:
    src = Source(float(os.environ["SCALE"]), os.environ["FAULT"], float(os.environ["FAULT_S"]))
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGUSR1, lambda: asyncio.ensure_future(src.begin_fault()))
    loop.add_signal_handler(signal.SIGUSR2, src.stop)
    async with serve(src.ais_client, "0.0.0.0", 8765, process_request=src.http, open_timeout=None, compression=None):
        await src.ais_loop()
        await asyncio.sleep(GDELT_FILE_S)  # the last file is still being fetched
        with open("/out/source.tmp", "w") as f:
            json.dump(src.ledger(), f)
        os.replace("/out/source.tmp", "/out/source.json")
        await asyncio.Event().wait()  # keep the sockets open: no reconnect storm while the stack drains


if __name__ == "__main__":
    asyncio.run(main())
