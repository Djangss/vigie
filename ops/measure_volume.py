"""Measure raw-archive volume per topic over the last N complete hours.

Lists the bucket, keeps only dt=/hour= partitions inside the window, reads row counts from
Parquet footers (no full reads) and prints a markdown table. Run on the node, inside the image:
  docker compose run --rm --no-deps -v /opt/vigie/ops:/app/ops --entrypoint /app/.venv/bin/python \
    archive ops/measure_volume.py --hours 48
"""

import argparse
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

PROJECT_END = datetime(2027, 3, 31, 23, 59, tzinfo=UTC)
PART = re.compile(r"/dt=(\d{4}-\d{2}-\d{2})/hour=(\d{2})/")


def partition_hour(path: str) -> datetime | None:
    m = PART.search(path)
    return datetime.fromisoformat(f"{m[1]}T{m[2]}:00+00:00") if m else None


def in_window(path: str, end: datetime, hours: float) -> bool:
    h = partition_hour(path)
    return h is not None and end - timedelta(hours=hours) <= h < end


def summarize(
    objects: list[tuple[str, int]], rows: dict[str, int], hours: float, base: datetime | None = None
) -> dict[str, dict[str, float]]:
    """Per topic rates. Projection = extra GB from `base` (default now) to 2027-03-31."""
    days_left = (PROJECT_END - (base or datetime.now(UTC))).total_seconds() / 86400
    size: dict[str, int] = {}
    for path, n in objects:
        topic = path.split("/")[1]
        size[topic] = size.get(topic, 0) + n
    out = {}
    for topic, n in sorted(size.items()):
        gb_day = n / 1024**3 / hours * 24
        out[topic] = {
            "msgs_per_s": rows.get(topic, 0) / (hours * 3600),
            "gb_per_day": gb_day,
            "projected_gb_to_2027_03_31": gb_day * days_left,
        }
    return out


def main() -> None:
    import pyarrow.parquet as pq
    from pyarrow.fs import FileSelector, FileType

    from vigie.__main__ import s3_filesystem
    from vigie.config import Settings

    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=48)
    a = ap.parse_args()
    s = Settings.from_env()
    fs = s3_filesystem(s)
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)  # drop the partial hour
    infos = fs.get_file_info(FileSelector(s.s3_bucket, recursive=True))
    objects = [
        (i.path, i.size) for i in infos if i.type == FileType.File and i.path.endswith(".parquet") and in_window(i.path, end, a.hours)
    ]

    def num_rows(path: str) -> int:
        with fs.open_input_file(path) as f:
            return pq.ParquetFile(f).metadata.num_rows

    rows: dict[str, int] = {}
    with ThreadPoolExecutor(16) as ex:
        for (path, _), n in zip(objects, ex.map(num_rows, [p for p, _ in objects])):
            rows[path.split("/")[1]] = rows.get(path.split("/")[1], 0) + n

    out = summarize(objects, rows, a.hours, base=end)
    start = end - timedelta(hours=a.hours)
    print(f"Window: {start:%Y-%m-%d %H:%M} to {end:%Y-%m-%d %H:%M} UTC ({a.hours:g} h complete hours), "
          f"{len(objects)} objects. Projection base: {end:%Y-%m-%d}.\n")
    print("| topic | rows | msgs/s | GB/day | GB to 2027-03-31 |")
    print("|---|---:|---:|---:|---:|")
    for t, v in out.items():
        print(f"| {t} | {rows.get(t, 0):,} | {v['msgs_per_s']:.2f} | {v['gb_per_day']:.3f} | {v['projected_gb_to_2027_03_31']:.1f} |")
    tot = sum(v["gb_per_day"] for v in out.values())
    print(f"| **total** | {sum(rows.values()):,} | {sum(v['msgs_per_s'] for v in out.values()):.2f} | {tot:.3f} | "
          f"{sum(v['projected_gb_to_2027_03_31'] for v in out.values()):.1f} |")


if __name__ == "__main__":
    main()
