"""Synthetic messages with the shape and the mix measured in docs/volume-2026-11.md. Every one carries a marker
`lt:<source>:<seq>:<due time in ms>`, first in the JSON so that a truncated message still has it."""

import json
import random
import re
from datetime import UTC, datetime
from typing import Any

MARK = re.compile(rb"lt:(ais|adsb|gdelt):(\d+):(\d+)")
RATES = {"ais": 14.05, "adsb": 9.97, "gdelt": 1.47}  # messages/s at 1x
AIS_MIX = {"PositionReport": 4142, "ShipStaticData": 2370, "StaticDataReport": 1348, "StandardClassBPositionReport": 792}
AIS_BOXES = {(54.0, 10.0, 65.0, 30.0): 7799, (31.5, 28.5, 37.0, 36.0): 678, (41.0, 28.0, 46.5, 41.5): 175}
ADSB_BOXES = {(54.0, 10.0, 65.0, 30.0): 1268, (24.0, 48.0, 30.0, 57.0): 735, (41.0, 28.0, 46.5, 41.5): 413,
              (31.5, 28.5, 37.0, 36.0): 311, (20.5, 115.5, 26.5, 124.5): 216, (0.0, -60.0, 20.0, 0.0): 6965}
N_VESSELS, N_AIRCRAFT = 3065, 1514
CORRUPT = ("not_json", "no_metadata", "unknown_type", "renamed_field", "removed_field", "wrong_type")


def mark(source: str, seq: int, t: float) -> str:
    return f"lt:{source}:{seq}:{int(t * 1000)}"


def marks(value: bytes) -> list[tuple[str, int, int]]:
    return [(s.decode(), int(n), int(t)) for s, n, t in MARK.findall(value)]


def corrupt_kind(seq: int) -> str | None:
    """While the schema is corrupt, every second AIS message is, with each kind in turn."""
    return CORRUPT[seq // 2 % len(CORRUPT)] if seq % 2 else None


def _place(rnd: random.Random, boxes: dict) -> tuple[float, float]:
    a, b, c, d = rnd.choices(list(boxes), boxes.values())[0]
    return round(rnd.uniform(a, c), 6), round(rnd.uniform(b, d), 6)


class Messages:
    def __init__(self, seed: int = 19):
        self.rnd = rnd = random.Random(seed)
        self.vessels = [(rnd.randint(201_000_000, 775_999_999), *_place(rnd, AIS_BOXES), f"VESSEL {i:05d}",
                         rnd.choice([30, 36, 52, 60, 70, 70, 71, 79, 80, 89])) for i in range(N_VESSELS)]
        self.aircraft = [(f"{rnd.randrange(16**6):06x}", *_place(rnd, ADSB_BOXES), f"FLT{i:04d}") for i in range(N_AIRCRAFT)]

    def ais(self, seq: int, t: float, corrupt: str | None = None) -> str:
        r = self.rnd
        mmsi, lat, lon, name, ship_type = r.choice(self.vessels)
        kind = r.choices(list(AIS_MIX), AIS_MIX.values())[0] if corrupt in (None, "not_json", "no_metadata") else "PositionReport"
        body: dict[str, Any] = {"MessageID": 1, "RepeatIndicator": 0, "UserID": mmsi, "Valid": True}
        if kind.endswith("PositionReport"):
            body |= {"Cog": r.randrange(3600) / 10, "CommunicationState": r.randrange(2**19), "Latitude": lat + r.uniform(-.05, .05),
                     "Longitude": lon + r.uniform(-.05, .05), "PositionAccuracy": r.random() < .5, "Raim": False,
                     "Sog": r.randrange(200) / 10, "Timestamp": r.randrange(60), "TrueHeading": r.randrange(360)}
        if kind == "PositionReport":
            body |= {"NavigationalStatus": 0, "RateOfTurn": r.randrange(-20, 20), "Spare": 0, "SpecialManoeuvreIndicator": 0}
        elif kind == "StandardClassBPositionReport":
            body |= {"AssignedMode": False, "ClassBBand": True, "ClassBDisplay": False, "ClassBDsc": True, "ClassBMsg22": True,
                     "ClassBUnit": True, "CommunicationStateIsItdma": True, "Spare1": 0, "Spare2": 0}
        elif kind == "ShipStaticData":
            body |= {"AisVersion": 0, "CallSign": f"C{mmsi % 99999}", "Destination": "GDANSK", "Dte": False, "FixType": 1,
                     "Dimension": {"A": 100, "B": 30, "C": 10, "D": 12}, "Eta": {"Day": 5, "Hour": 12, "Minute": 0, "Month": 12},
                     "ImoNumber": 9_000_000 + mmsi % 900_000, "MaximumStaticDraught": 7.4, "Name": name, "Spare": False, "Type": ship_type}
        elif kind == "StaticDataReport":
            part_b = r.random() < .5
            body |= {"PartNumber": part_b, "Reserved": 0, "ReportA": {"Name": "" if part_b else name, "Valid": not part_b},
                     "ReportB": {"CallSign": f"C{mmsi % 99999}", "Dimension": {"A": 9, "B": 3, "C": 2, "D": 2}, "FixType": 1,
                                 "ShipType": ship_type if part_b else 0, "Spare": 0, "Valid": part_b, "VendorIDModel": 1,
                                 "VendorIDName": "SRT", "VendorIDSerial": mmsi % 9999}}
        if corrupt == "renamed_field":
            body["Lat"] = body.pop("Latitude")
        elif corrupt == "removed_field":
            del body["Longitude"]
        elif corrupt == "wrong_type":
            body["Latitude"], body["Sog"] = "unknown", {"knots": body["Sog"]}
        out = {"lt": mark("ais", seq, t), "MessageType": kind, "Message": {kind: body},
               "MetaData": {"MMSI": mmsi, "MMSI_String": mmsi, "ShipName": name.ljust(20), "latitude": lat, "longitude": lon,
                            "time_utc": f"{datetime.fromtimestamp(t, UTC):%Y-%m-%d %H:%M:%S.%f}000 +0000 UTC"}}
        if corrupt == "unknown_type":
            out["MessageType"], out["Message"] = "BrandNewReport", {"BrandNewReport": body}
        elif corrupt == "no_metadata":
            del out["MetaData"]
        text = json.dumps(out, separators=(",", ":"))
        return text[: len(text) * 6 // 10] if corrupt == "not_json" else text

    def aircraft_state(self, seq: int, t: float) -> dict:
        r = self.rnd
        hex_, lat, lon, flight = r.choice(self.aircraft)
        ac = {"lt": mark("adsb", seq, t), "hex": hex_, "type": "adsb_icao", "flight": flight.ljust(8), "r": f"R-{hex_}", "t": "A320",
              "desc": "AIRBUS A-320", "alt_baro": r.randrange(1000, 40000, 25), "alt_geom": r.randrange(1000, 40000, 25),
              "gs": r.randrange(1500, 5000) / 10, "track": r.randrange(36000) / 100, "baro_rate": r.randrange(-2000, 2000, 64),
              "squawk": f"{r.randrange(8**4):04o}", "emergency": "none", "category": "A3", "nav_qnh": 1013.6,
              "nav_altitude_mcp": 36000, "lat": round(lat + r.uniform(-.3, .3), 6), "lon": round(lon + r.uniform(-.3, .3), 6),
              "seen_pos": r.randrange(3000) / 1000, "seen": r.randrange(1000) / 1000, "version": 2, "nic_baro": 1, "nac_v": 1,
              "sil_type": "perhour", "alert": 0, "spi": 0, "mlat": [], "tisb": [], "messages": r.randrange(10**6),
              "rssi": -r.randrange(300) / 10}
        if r.random() < .84:
            ac |= {"nic": 8, "rc": 186, "nac_p": r.choice([10, 10, 10, 9, 9, 8, 4, 0]), "sil": 3, "gva": 2, "sda": 2}
        return ac

    def gdelt_row(self, seq: int, t: float, corrupt: bool = False) -> str:
        r, day = self.rnd, f"{datetime.fromtimestamp(t, UTC):%Y%m%d%H%M%S}"
        row = [""] * 61
        row[0:5] = [str(1_300_000_000 + seq), day[:8], day[:6], day[:4], "2026.9"]
        row[5:8], row[15:18] = ["GOV", "GOVERNMENT", "USA"], ["MIL", "MILITARY", "RUS"]
        row[25:35] = ["1", "043", "043", "04", "1", "2.8", str(r.randrange(1, 50)), "1", str(r.randrange(1, 50)), f"{r.uniform(-9, 9):.6f}"]
        lat, lon = f"{r.uniform(-60, 70):.4f}", f"{r.uniform(-180, 180):.4f}"
        for i in (35, 43, 51):
            row[i : i + 8] = ["4", "Kyiv, Kyyiv, Misto, Ukraine", "UP", "UP12", "25542", lat, lon, "-1044367"]
        row[59], row[60] = day, f"https://news.example.org/{mark('gdelt', seq, t)}/{r.randrange(16**12):012x}"
        return "\t".join(row[:20] + row[60:] if corrupt else row)
