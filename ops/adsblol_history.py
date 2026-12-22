"""Convert an adsb.lol globe_history release (readsb trace_full files in a split tar) to raw-shaped Parquet.

Fills the ADS-B gap where nothing was ingested live. Output uses the live archive schema, so staging reads it
unchanged. Runs on THOR; the node uploads the output (put_once). Data: adsb.lol, ODbL 1.0.

  python ops/adsblol_history.py --release v2026.11.16-planes-readsb-prod-0 \
      --start 2026-11-16T23:00Z --end 2026-11-17T12:00Z --out ~/vigie-history/out
"""

import argparse
import glob
import gzip
import json
import math
import re
import shutil
import subprocess
import tarfile
import zlib
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from vigie.archive import SCHEMA
from vigie.config import Region, load_regions
from vigie.envelope import make_envelope

REPO = "adsblol/globe_history_2026"
SOURCE = "adsb.lol-history"
BUCKET_MS = 60_000  # matches the live mil poll cadence
NM_PER_RAD = 3440.065
DETAIL_KEYS = ("flight", "squawk", "category", "nic", "nac_p", "sil", "gva", "nic_baro")


def iter_points(trace: dict, release: str) -> Iterator[dict]:
    """Yield live-shaped history payloads. Point: [dt_s, lat, lon, alt_baro|"ground", gs, track, flags, vrate,
    details|null, src_type, alt_geom, ...]; time = trace timestamp + dt_s. No `ownOp`, ever."""
    t0, details = trace["timestamp"], {}
    for p in trace["trace"]:
        if p[8]:
            details = p[8]
        if p[1] is None or p[2] is None:
            continue
        geom = (p[6] or 0) & 8 and p[3] != "ground"  # flags & 8: p[3] is geometric, not baro (readsb README-json)
        ac = {
            "hex": trace["icao"], "r": trace.get("r"), "t": trace.get("t"), "desc": trace.get("desc"),
            "dbFlags": trace.get("dbFlags", 0), "lat": p[1], "lon": p[2],
            "alt_baro": None if geom else p[3], "alt_geom": p[3] if geom and p[10] is None else p[10],
            "gs": p[4], "track": p[5], "seen_pos": 0,
        } | {k: details.get(k) for k in DETAIL_KEYS}  # null details: carry the last seen ones forward
        mil = ac["dbFlags"] & 1
        yield {
            "url": f"adsblol-history://{release}" + ("/v2/mil" if mil else ""),
            "now": round((t0 + p[0]) * 1000),
            "ac": ac,
        }


def _nm(lat1, lon1, lat2, lon2) -> float:
    a = math.sin(math.radians(lat2 - lat1) / 2) ** 2
    a += math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * NM_PER_RAD * math.asin(math.sqrt(a))


def keep(payload: dict, regions: list[Region]) -> bool:
    ac = payload["ac"]
    if ac["dbFlags"] & 1:  # military is global, like the live /v2/mil feed
        return True
    return any(_nm(ac["lat"], ac["lon"], la, lo) <= r for reg in regions for la, lo, r in reg.adsb_points)


def downsample(points: Iterable[dict]) -> Iterator[dict]:
    """First point per (hex, 60 s bucket). Needs time order per hex, as trace points are."""
    seen: set[tuple[str, int]] = set()
    for p in points:
        k = (p["ac"]["hex"], p["now"] // BUCKET_MS)
        if k not in seen:
            seen.add(k)
            yield p


def release_day(release: str) -> datetime:
    m = re.match(r"v(\d{4})\.(\d\d)\.(\d\d)-", release)
    return datetime(int(m[1]), int(m[2]), int(m[3]), tzinfo=UTC)


def write_hours(points: Iterable[dict], out_dir: Path, release: str) -> list[Path]:
    """One zstd Parquet per hour. partition = day YYYYMMDD; offset = position in this run, ordered (time, hex)."""
    day = release_day(release)
    partition = int(f"{day:%Y%m%d}")
    rows = sorted(points, key=lambda p: (p["now"], p["ac"]["hex"]))
    hours: dict[datetime, list[dict]] = {}
    for off, p in enumerate(rows):
        ts = datetime.fromtimestamp(p["now"] // 1000, UTC).replace(microsecond=p["now"] % 1000 * 1000)
        hours.setdefault(ts.replace(minute=0, second=0, microsecond=0), []).append((off, ts, p))
    paths = []
    for hour, items in hours.items():
        table = pa.table(
            {
                "ingested_at": [ts for _, ts, _ in items],
                "key": [p["ac"]["hex"] for _, _, p in items],
                "value": [make_envelope(SOURCE, p, ts).decode() for _, ts, p in items],
                "partition": [partition] * len(items),
                "offset": [off for off, _, _ in items],
            },
            schema=SCHEMA,
        )
        path = out_dir / "history.adsb" / f"dt={hour:%Y-%m-%d}" / f"hour={hour:%H}" / f"adsblol-{release}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path, compression="zstd")
        paths.append(path)
    return paths


class _Cat:
    """Split tar parts read as one stream, so the multi-GB tar is never extracted to disk."""

    def __init__(self, parts: list[str]):
        self.files, self.i = [open(f, "rb") for f in parts], 0

    def read(self, n: int = -1) -> bytes:
        out = b""
        while self.i < len(self.files) and (n < 0 or len(out) < n):
            d = self.files[self.i].read(-1 if n < 0 else n - len(out))
            if d:
                out += d
            else:
                self.i += 1
        return out


def iter_traces(tar_glob: str, bad: list[str] | None = None) -> Iterator[dict]:
    """Members that fail to decompress or parse are skipped and their names appended to `bad`."""
    parts = sorted(glob.glob(tar_glob))
    if not parts:
        raise SystemExit(f"no tar parts match {tar_glob}")
    with tarfile.open(fileobj=_Cat(parts), mode="r|") as tar:
        for m in tar:
            if m.isfile() and "/trace_full_" in m.name:
                raw = tar.extractfile(m).read()
                try:
                    yield json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                except (EOFError, OSError, ValueError, zlib.error):  # truncated gzip seen in staging-0 (spike 2026-11-24)
                    if bad is not None:
                        bad.append(m.name)


def convert(traces: Iterable[dict], release: str, start: datetime, end: datetime, regions: list[Region]) -> Iterator[dict]:
    """Window = [start, end) clipped to the release's own UTC day, so each point lands in exactly one release."""
    day = release_day(release)
    lo = int(max(start, day).timestamp() * 1000)
    hi = int(min(end, day + timedelta(days=1)).timestamp() * 1000)
    for tr in traces:
        pts = (p for p in iter_points(tr, release) if lo <= p["now"] < hi and keep(p, regions))
        yield from downsample(pts)


def _utc(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--release", required=True)
    ap.add_argument("--start", required=True, type=_utc)
    ap.add_argument("--end", required=True, type=_utc)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--tar-glob")
    ap.add_argument("--regions", default=Path(__file__).parents[1] / "config/regions.yaml", type=Path)
    a = ap.parse_args()
    scratch = None
    if not a.tar_glob:
        scratch = a.out.parent / "dl" / a.release
        scratch.mkdir(parents=True, exist_ok=True)
        subprocess.run(["gh", "release", "download", "--repo", REPO, a.release, "--dir", str(scratch)], check=True)
        a.tar_glob = str(scratch / "*.tar.*")
    bad: list[str] = []
    paths = write_hours(convert(iter_traces(a.tar_glob, bad), a.release, a.start, a.end, load_regions(a.regions)), a.out, a.release)
    print(f"{len(paths)} hourly files under {a.out / 'history.adsb'}; {len(bad)} unreadable members skipped {bad[:5]}")
    if scratch:
        shutil.rmtree(scratch)


if __name__ == "__main__":
    main()
