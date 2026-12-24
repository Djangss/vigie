"""Where commercial vessels stop as a matter of routine: near a port, or where others stopped before."""

import csv
from pathlib import Path

import h3

PORT_KM = 10
STOP_RES = 6  # cells of about 36 km2
STOP_VESSELS = 3  # this many different vessels at rest make a habitual stop, there and in the cells around
HEARD_DAYS = 20  # below this many vessel-days heard while learning, the absence of stops proves nothing

PORTS_PATH = Path("dbt/seeds/dim_port.csv")
STOPS_PATH = Path("config/ais_stops.csv")  # written by ops/ais_stops.py


class Places:
    def __init__(self, ports: list[tuple[int, float, float]], cells: dict[str, tuple[int, int]]):
        self.ports = ports  # World Port Index number, lat, lon
        self.cells = cells  # H3 cell -> vessels that stopped, vessel-days heard

    @staticmethod
    def _around(lat: float, lon: float) -> list[str]:
        return h3.grid_disk(h3.latlng_to_cell(lat, lon, STOP_RES), 1)

    def masked(self, lat: float, lon: float) -> bool:
        if any(c in self.cells and self.cells[c][0] >= STOP_VESSELS for c in self._around(lat, lon)):
            return True
        return any(abs(la - lat) < 0.1 and h3.great_circle_distance((la, lo), (lat, lon)) <= PORT_KM for _, la, lo in self.ports)

    def nearest_port(self, lat: float, lon: float) -> dict:
        km, number = min(((h3.great_circle_distance((la, lo), (lat, lon)), n) for n, la, lo in self.ports), default=(None, None))
        return {"wpi_number": number, "port_km": None if km is None else round(km, 1)}

    def confidence(self, lat: float, lon: float) -> dict:
        days = sum(self.cells[c][1] for c in self._around(lat, lon) if c in self.cells)
        known = days >= HEARD_DAYS
        return {"confidence": "normal" if known else "low", "reason": None if known else "area_rarely_observed", "vessel_days_heard": days}


def load_places() -> Places:
    with open(PORTS_PATH, newline="", encoding="utf-8") as f:
        ports = [(int(r["wpi_number"]), float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)]
    with open(STOPS_PATH, newline="") as f:
        cells = {r["cell"]: (int(r["vessels_stopped"]), int(r["vessel_days"])) for r in csv.DictReader(f)}
    if not ports or not cells:
        raise ValueError(f"{PORTS_PATH} or {STOPS_PATH} is empty: every port call would be reported")
    return Places(ports, cells)
