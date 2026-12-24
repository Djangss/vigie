import argparse
import asyncio
import logging
from datetime import UTC, datetime, timedelta

import httpx
from pyarrow.fs import S3FileSystem

from vigie.archive import run_archiver
from vigie.bus import KafkaSink
from vigie.config import Settings, load_regions
from vigie.heartbeat import Heartbeat
from vigie.ingest.adsb import run_adsb
from vigie.ingest.ais import run_ais
from vigie.ingest.gdelt import run_gdelt
from vigie.signals.darkgap import DarkGap
from vigie.signals.engine import run_signal
from vigie.signals.jamming import Jamming
from vigie.signals.loitering import Loitering
from vigie.signals.military import Military
from vigie.signals.recompute import recompute
from vigie.signals.rendezvous import Rendezvous

ROLES = {"ingest-ais": "ais", "ingest-adsb": "adsb", "ingest-gdelt": "gdelt", "archive": "archive",
         "jamming": "jamming", "darkgap": "darkgap", "loitering": "loitering", "rendezvous": "rendezvous", "military": "military"}
SIGNALS = {"jamming": Jamming, "darkgap": DarkGap, "loitering": Loitering, "rendezvous": Rendezvous, "military": Military}


def s3_filesystem(s: Settings) -> S3FileSystem:
    scheme, _, host = (s.s3_endpoint or "").rpartition("://")
    return S3FileSystem(
        endpoint_override=host or None,
        scheme=scheme or "https",
        access_key=s.s3_access_key,
        secret_key=s.s3_secret_key,
        region=s.s3_region or "us-east-1",
    )


async def main(role: str, fresh: bool = False) -> None:
    s = Settings.from_env()
    hb = Heartbeat(s.kuma_push.get(ROLES[role]))
    if role == "archive":
        work = run_archiver(s, s3_filesystem(s), hb)
        sink = None
    else:
        sink = KafkaSink(s.kafka_bootstrap)
        await sink.start()
        regions = load_regions(s.regions_path)
        client = httpx.AsyncClient()
        work = {
            "ingest-ais": lambda: run_ais(s, regions, sink, hb),
            "ingest-adsb": lambda: run_adsb(s, regions, sink, hb, client),
            "ingest-gdelt": lambda: run_gdelt(s, sink, hb, client),
            **{name: lambda cls=cls: run_signal(s, cls(regions), sink, hb, fresh=fresh) for name, cls in SIGNALS.items()},
        }[role]()
    try:
        async with asyncio.TaskGroup() as tg:  # any failure ends the process; Docker restarts it
            tg.create_task(hb.run())
            tg.create_task(work)
    finally:
        if sink:
            await sink.stop()


async def recompute_signal(name: str) -> None:
    s = Settings.from_env()
    signal = SIGNALS[name](load_regions(s.regions_path))
    # the archiver flushes every 5 min: 15 min after an hour ends, all its objects are there
    end = (datetime.now(UTC) - timedelta(minutes=15)).replace(minute=0, second=0, microsecond=0)
    sink = KafkaSink(s.kafka_bootstrap)
    await sink.start()
    try:
        await recompute(s, s3_filesystem(s), signal, sink, await sink.partitions(signal.topic_in), end)
    finally:
        await sink.stop()


def cli() -> None:
    ap = argparse.ArgumentParser(prog="vigie")
    ap.add_argument("role", choices=[*ROLES, "recompute"])
    ap.add_argument("signal", nargs="?", choices=list(SIGNALS), help="recompute only: which signal (stop its live service first)")
    ap.add_argument("--fresh", action="store_true", help="signal roles: with no snapshot, start from the oldest Kafka record")
    args = ap.parse_args()
    if (args.role == "recompute") != (args.signal is not None):
        ap.error("a signal name goes with the recompute role, and only with it")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # INFO logs full URLs; Kuma push URLs carry a token
    asyncio.run(recompute_signal(args.signal) if args.signal else main(args.role, args.fresh))


if __name__ == "__main__":
    cli()
