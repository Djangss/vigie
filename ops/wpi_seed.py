"""Write dbt/seeds/dim_port.csv from the NGA World Port Index (UpdatedPub150.csv, downloaded by hand into ops/data/).

  uv run python ops/wpi_seed.py ops/data/UpdatedPub150.csv > dbt/seeds/dim_port.csv

Keeps only ports inside a focus-region bbox; region = first match in config order (same rule as regions_sql.region_case).
"""

import csv
import sys
from pathlib import Path

from vigie.config import Region, load_regions

ROOT = Path(__file__).parents[1]
HEADER = ["wpi_number", "port_name", "country_code", "lat", "lon", "harbor_size", "harbor_type", "region"]


def region_of(regions: list[Region], lat: float, lon: float) -> str:
    return next((r.name for r in regions if r.bbox[0] <= lat <= r.bbox[2] and r.bbox[1] <= lon <= r.bbox[3]), "outside")


def seed_csv(src: Path, regions: list[Region]) -> str:
    out = [HEADER]
    with Path(src).open(newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            try:
                lat, lon = float(r["Latitude"]), float(r["Longitude"])
            except ValueError:  # no position, cannot be tagged
                continue
            region = region_of(regions, lat, lon)
            if region != "outside":
                out.append([int(r["World Port Index Number"]), r["Main Port Name"], r["Country Code"], lat, lon,
                            r["Harbor Size"], r["Harbor Type"], region])
    return "".join(",".join(f'"{c}"' if isinstance(c, str) and "," in c else str(c) for c in row) + "\n" for row in out)


if __name__ == "__main__":
    sys.stdout.write(seed_csv(Path(sys.argv[1]), load_regions(ROOT / "config/regions.yaml")))
