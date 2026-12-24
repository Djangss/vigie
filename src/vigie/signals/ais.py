"""What the vessel signals read from aisstream messages."""

from datetime import UTC, datetime
from typing import Any

MAX_AGE = 120_000  # ms: older fixes are late, newer than this ahead of the clock are wrong
SHIP_MMSI = range(201_000_000, 776_000_000)
POSITION_TYPES = ("PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport")  # as lake/staging_sql.py


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def ship_type(p: dict) -> tuple[str, Any] | None:
    """(MMSI, ship type as sent) from a static message, None from any other."""
    kind, mmsi = p["MessageType"], str(int(p["MetaData"]["MMSI"]))
    body = p["Message"][kind]
    if kind == "ShipStaticData":
        return mmsi, body["Type"]
    if kind == "StaticDataReport" and body["PartNumber"] is True and body["ReportB"]["Valid"] is True:
        return mmsi, body["ReportB"]["ShipType"]
    return None


def position(p: dict) -> tuple[str, int, float, float, float | None, float | None] | None:
    """(MMSI, epoch ms, lat, lon, speed, course) from a position message, None from any other."""
    kind, meta = p["MessageType"], p["MetaData"]
    if kind not in POSITION_TYPES:
        return None
    body = p["Message"][kind]
    lat, lon, sog, cog = float(body["Latitude"]), float(body["Longitude"]), body.get("Sog"), body.get("Cog")
    if not (abs(lat) <= 90 and abs(lon) <= 180):  # 91 and 181 mean "not available"
        return None
    t = int(datetime.fromisoformat(meta["time_utc"][:19]).replace(tzinfo=UTC).timestamp()) * 1000
    return str(int(meta["MMSI"])), t, lat, lon, None if sog is None else float(sog), None if cog is None else float(cog)
