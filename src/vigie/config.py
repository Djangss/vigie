import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

MAX_RADIUS_NM = 250  # adsb.fi /v3/lat/../lon/../dist limit


@dataclass(frozen=True)
class Region:
    name: str
    bbox: tuple[float, float, float, float]  # lat_min, lon_min, lat_max, lon_max
    adsb_points: tuple[tuple[float, float, int], ...]  # lat, lon, radius_nm
    ais: bool = True  # False where free AIS has no coverage: aircraft-only region


def load_regions(path: Path) -> list[Region]:
    raw = yaml.safe_load(Path(path).read_text())["regions"]
    regions = []
    for name, r in raw.items():
        lat_min, lon_min, lat_max, lon_max = (float(v) for v in r["bbox"])
        if lat_min >= lat_max or lon_min >= lon_max:
            raise ValueError(f"region {name}: inverted bbox {r['bbox']}")
        points = tuple((float(p[0]), float(p[1]), int(p[2])) for p in r.get("adsb_points") or [])
        for p in points:
            if not 0 < p[2] <= MAX_RADIUS_NM:
                raise ValueError(f"region {name}: radius {p[2]} not in 1..{MAX_RADIUS_NM}")
        regions.append(Region(name, (lat_min, lon_min, lat_max, lon_max), points, bool(r.get("ais", True))))
    return regions


def region_of(regions: list[Region], lat: float, lon: float) -> str:
    """First region (config order) whose bbox contains the point: same rule as lake/regions_sql.py."""
    return next((r.name for r in regions if r.bbox[0] <= lat <= r.bbox[2] and r.bbox[1] <= lon <= r.bbox[3]), "outside")


def _env(name: str) -> str | None:
    return os.environ.get(name) or None


@dataclass
class Settings:
    kafka_bootstrap: str = "localhost:9092"
    aisstream_api_key: str | None = None
    s3_endpoint: str | None = None
    s3_access_key: str | None = None
    s3_secret_key: str | None = None
    s3_bucket: str = "vigie--raw"
    s3_region: str | None = None
    s3_lake_bucket: str | None = None
    s3_lake_endpoint: str | None = None
    catalog_uri: str | None = None
    kuma_push: dict[str, str | None] = field(default_factory=dict)
    state_dir: Path = Path("/data/state")
    adsb_poll_s: float = 120
    mil_poll_s: float = 60
    regions_path: Path = Path("config/regions.yaml")

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()
        return cls(
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP") or d.kafka_bootstrap,
            aisstream_api_key=_env("AISSTREAM_API_KEY"),
            s3_endpoint=_env("S3_ENDPOINT"),
            s3_access_key=_env("S3_ACCESS_KEY"),
            s3_secret_key=_env("S3_SECRET_KEY"),
            s3_bucket=_env("S3_BUCKET") or d.s3_bucket,
            s3_region=_env("S3_REGION"),
            s3_lake_bucket=_env("S3_LAKE_BUCKET"),
            s3_lake_endpoint=_env("S3_LAKE_ENDPOINT"),
            catalog_uri=_env("CATALOG_URI"),
            kuma_push={k: _env(f"KUMA_PUSH_{k.upper()}") for k in (
                "ais", "adsb", "gdelt", "archive", "lake", "jamming", "darkgap", "loitering", "rendezvous", "military")},
            state_dir=Path(_env("STATE_DIR") or d.state_dir),
            adsb_poll_s=float(_env("ADSB_POLL_S") or d.adsb_poll_s),
            mil_poll_s=float(_env("MIL_POLL_S") or d.mil_poll_s),
            regions_path=Path(_env("REGIONS_PATH") or d.regions_path),
        )
