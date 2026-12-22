"""Compare the jamming signal with gpsjam.org, per day and region. Local analysis only: aircraft stay in memory.

gpsjam publishes distinct aircraft per cell and day, which hourly counts cannot give. So this runs the same rules over raw
days on disk and counts an aircraft as bad for the day if it was bad in any hour of that cell.

usage: uv run python -m ops.gpsjam_compare RAW_ROOT GPSJAM_DIR WARMUP_DAY DAY [DAY ...]
RAW_ROOT holds raw.adsb/dt=.../hour=.../*.parquet; GPSJAM_DIR holds the YYYY-MM-DD-h3_4.csv files as YYYY-MM-DD.csv (gzip or not)."""

import csv
import gzip
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyarrow.fs import LocalFileSystem

from vigie.config import load_regions
from vigie.signals.engine import Merge
from vigie.signals.jamming import MIN_AIRCRAFT, Jamming
from vigie.signals.recompute import iter_raw


class Daily(Jamming):
    """Same rules; also remembers per (day, cell) each aircraft and whether it was bad in any hour."""

    def __init__(self, regions):
        super().__init__(regions)
        self.days = defaultdict(dict)
        self.region = {}

    def _close_hours(self, clock):
        for start in [s for s in self.hours if s + 3_720_000 <= clock]:
            day = f"{datetime.fromtimestamp(start / 1000, UTC):%Y-%m-%d}"
            for cell, planes in self.hours[start]["scored"].items():
                self.region[cell] = self.hours[start]["region"][cell]
                for hex_, (n, bad) in planes.items():
                    self.days[day, cell][hex_] = self.days[day, cell].get(hex_, False) or 2 * bad >= n
        return super()._close_hours(clock)


def gpsjam(path: Path) -> dict[str, tuple[int, int]]:
    raw = path.read_bytes()
    text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode()
    return {r["hex"]: (int(r["count_good_aircraft"]), int(r["count_bad_aircraft"])) for r in csv.DictReader(text.splitlines())}


def red(n: int, bad: int) -> bool:
    return (bad - 1) / n > 0.1  # gpsjam's published formula


def main(raw: str, jam_dir: str, warmup: str, *days: str) -> None:
    start, end = (datetime.fromisoformat(d).replace(tzinfo=UTC) for d in (warmup, days[-1]))
    sig, merge = Daily(load_regions(Path("config/regions.yaml"))), Merge(range(3))
    for rec in iter_raw(LocalFileSystem(), raw, "raw.adsb", end + timedelta(days=1), start):
        merge.push(rec)
        for r, clock in merge.release():
            sig.feed(r, clock)
    sig._close_hours(int((end + timedelta(days=2)).timestamp() * 1000))
    print("day|region|cells|agree|red_here|red_gpsjam|red_both|median_aircraft_here|median_gpsjam")
    for day in days:
        theirs, rows = gpsjam(Path(jam_dir) / f"{day}.csv"), defaultdict(list)
        for (d, cell), planes in sig.days.items():
            good, bad = theirs.get(cell, (0, 0))
            if d == day and len(planes) >= MIN_AIRCRAFT and good + bad >= MIN_AIRCRAFT:
                rows[sig.region[cell]].append((red(len(planes), sum(planes.values())), red(good + bad, bad), len(planes), good + bad))
        for region, rs in sorted(rows.items()):
            here, there, n, m = zip(*rs)
            print(day, region, len(rs), f"{sum(a == b for a, b in zip(here, there)) / len(rs):.1%}", sum(here), sum(there),
                  sum(a and b for a, b in zip(here, there)), sorted(n)[len(n) // 2], sorted(m)[len(m) // 2], sep="|")


if __name__ == "__main__":
    main(*sys.argv[1:])
