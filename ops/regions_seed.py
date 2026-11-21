"""Write dbt/seeds/dim_region.csv from config/regions.yaml. Rerun after editing the regions, then commit the CSV.

  uv run python ops/regions_seed.py
"""

from pathlib import Path

from vigie.config import load_regions

ROOT = Path(__file__).parents[1]
OUT = ROOT / "dbt/seeds/dim_region.csv"


def seed_csv(path: Path) -> str:
    rows = ["region,ais,lat_min,lon_min,lat_max,lon_max"]
    rows += [",".join([r.name, str(r.ais).lower(), *map(str, r.bbox)]) for r in load_regions(path)]
    return "\n".join(rows) + "\n"


if __name__ == "__main__":
    OUT.write_text(seed_csv(ROOT / "config/regions.yaml"))
    print(OUT)
