"""Write config/ais_schema.json: sorted keys of Message.<MessageType> over ALL raw.ais objects.

Run once on the node, inside the lake image (DuckDB is bounded by connect()'s 1GB limit):
  docker compose run --rm --no-deps -v /opt/vigie/ops:/app/ops -v /opt/vigie/config:/app/config \
    lake ops/ais_schema_baseline.py
"""

import json
from pathlib import Path

from vigie.config import Settings
from vigie.lake.catalog import connect
from vigie.lake.checks import ais_keys

OUT = Path("config/ais_schema.json")  # relative to /app: the bind mount, not the image copy


def main() -> None:
    s = Settings.from_env()
    con = connect(s)
    keys = ais_keys(con, f"s3://{s.s3_bucket}/raw.ais/*/*/*.parquet")
    OUT.write_text(json.dumps({mt: sorted(k) for mt, k in sorted(keys.items())}, indent=2) + "\n")
    print(f"{len(keys)} message types -> {OUT}: " + ", ".join(f"{mt}={len(k)}" for mt, k in sorted(keys.items())))


if __name__ == "__main__":
    main()
