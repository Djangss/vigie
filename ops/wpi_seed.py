"""Write dbt/seeds/dim_port.csv from the NGA World Port Index (UpdatedPub150.csv, downloaded by hand into ops/data/).

  uv run python ops/wpi_seed.py ops/data/UpdatedPub150.csv > dbt/seeds/dim_port.csv

The same table as republished by github.com/datasets/world-port-index (data/ports.csv) works too.
Keeps only ports inside a focus-region bbox; region = first match in config order (same rule as regions_sql.region_case).
"""

import csv
import io
import sys
from pathlib import Path

from vigie.config import Region, load_regions, region_of

ROOT = Path(__file__).parents[1]
REPUBLISHED = {"wpi_number": "World Port Index Number", "port_name": "Main Port Name", "country": "Country Code", "latitude": "Latitude",
               "longitude": "Longitude", "harbor_size": "Harbor Size", "harbor_type": "Harbor Type"}
HEADER = ["wpi_number", "port_name", "country_code", "lat", "lon", "harbor_size", "harbor_type", "region"]


def seed_csv(src: Path, regions: list[Region]) -> str:
    buf = io.StringIO()
    out = csv.writer(buf, lineterminator="\n")
    out.writerow(HEADER)
    with Path(src).open(newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            r = {REPUBLISHED.get(k, k): v for k, v in r.items()}
            try:
                lat, lon = float(r["Latitude"]), float(r["Longitude"])
            except ValueError:  # no position, cannot be tagged
                continue
            region = region_of(regions, lat, lon)
            if region != "outside":
                out.writerow([int(float(r["World Port Index Number"])), r["Main Port Name"], r["Country Code"], lat, lon,
                            r["Harbor Size"], r["Harbor Type"], region])
    return buf.getvalue()


if __name__ == "__main__":
    sys.stdout.write(seed_csv(Path(sys.argv[1]), load_regions(ROOT / "config/regions.yaml")))
