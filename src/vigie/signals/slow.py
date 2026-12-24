"""Shared by loitering and rendezvous: cargo ships and tankers, fix by fix. Subclasses say what a slow fix means and what
ends an observation. Silence ends nothing at once: nothing is reported from it, and an open event waits for the vessel."""

import logging
import math

import h3

from vigie.archive import Record
from vigie.config import Region, region_of
from vigie.envelope import TOPICS
from vigie.signals.ais import MAX_AGE, SHIP_MMSI, iso, position, ship_type
from vigie.signals.engine import payload
from vigie.signals.places import Places, load_places

log = logging.getLogger(__name__)

MINUTE, HOUR = 60_000, 3_600_000
SHIP_TYPES = range(70, 90)  # cargo, tanker
SLOW, MOVING = 2.0, 3.0  # knots
SOG_NONE = 102.3  # "not available"
HOLE = 60 * MINUTE  # no observation for longer than this: not continuous
FORGET = 24 * HOUR  # silent vessels, and how long a position jump discredits a vessel
JUMP_KM, JUMP_KN = 5, 60
KM_DEG = 111.2


def km(a: dict, lat: float, lon: float) -> float:
    return h3.great_circle_distance((a["lat"], a["lon"]), (lat, lon))


def drifted(a: dict, t: int, lat: float, lon: float) -> bool:
    """Close enough to have got there from `a` below the slow limit."""
    return km(a, lat, lon) / 1.852 <= SLOW * (t - a["t"]) / HOUR


class Box:
    """Bounds of the positions of one observation, as a plain dict so that it goes into the snapshot."""

    @staticmethod
    def new(lat: float, lon: float) -> dict:
        return {"box": [lat, lat, lon, lon]}

    @staticmethod
    def add(o: dict, lat: float, lon: float) -> None:
        a, b, c, d = o["box"]
        o["box"] = [min(a, lat), max(b, lat), min(c, lon), max(d, lon)]

    @staticmethod
    def centre(o: dict) -> tuple[float, float]:
        a, b, c, d = o["box"]
        return (a + b) / 2, (c + d) / 2

    @staticmethod
    def km(o: dict) -> float:
        a, b, c, d = o["box"]
        return KM_DEG * math.hypot(b - a, (d - c) * math.cos(math.radians((a + b) / 2)))


class SlowVessels:
    topic_in = TOPICS["ais"]
    topic_out: str
    rules_version: int

    def __init__(self, regions: list[Region], places: Places | None = None):
        self.regions = regions
        self.places = load_places() if places is None else places
        self.types: dict[str, int] = {}  # MMSI -> ship type, 70-89 only; no other vessel is ever stored
        # shortcut: types are never pruned, about 20 bytes a vessel; prune by last fix if snapshots pass 10 MB
        self.tracks: dict[str, dict] = {}  # MMSI -> last fix, last time under way, last jump
        self.tick = 0
        self.late = self.malformed = 0  # logged hourly, not part of the state

    def _on_slow(self, region: str, mmsi: str, t: int, lat: float, lon: float, sog: float, out: list) -> None:
        raise NotImplementedError

    def _end(self, mmsi: str, now: int, out: list, doubt: bool = False) -> None:
        """The vessel moved off, jumped or went away. Nothing about it may stay except its track."""
        raise NotImplementedError

    def feed(self, rec: Record, clock: int) -> list[tuple[bytes, dict]]:
        out: list[tuple[bytes, dict]] = []
        try:
            p = payload(rec)
            static, fix = ship_type(p), position(p)
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            self.malformed += 1
            static = fix = None
        if clock // (10 * MINUTE) > self.tick:
            self.tick = clock // (10 * MINUTE)
            self._forget(clock, out)
        if static:
            self._static(*static, clock, out)
        if fix and fix[0] in self.types:
            self._fix(clock, *fix[:5], out)
        return out

    def _static(self, mmsi: str, type_: object, clock: int, out: list) -> None:
        if type(type_) is int and type_ in SHIP_TYPES and int(mmsi) in SHIP_MMSI:
            self.types[mmsi] = type_
        elif mmsi in self.types:
            self._end(mmsi, clock, out)
            del self.types[mmsi]
            self.tracks.pop(mmsi, None)

    def _forget(self, clock: int, out: list) -> None:
        for mmsi in [m for m, tr in self.tracks.items() if clock - tr["t"] >= FORGET]:
            self._end(mmsi, clock, out)
            del self.tracks[mmsi]
        if self.tick % 6 == 0:
            log.info("%s: %d tracks; in the last hour %d late and %d malformed", iso(clock), len(self.tracks), self.late, self.malformed)
            self.late = self.malformed = 0

    def _fix(self, clock: int, mmsi: str, t: int, lat: float, lon: float, sog: float | None, out: list) -> None:
        if not clock - MAX_AGE <= t <= clock + MAX_AGE:
            self.late += 1
            return
        last = self.tracks.get(mmsi)
        if last and t <= last["t"]:
            return
        tr = self.tracks[mmsi] = {"t": t, "lat": lat, "lon": lon, "moved": last and last["moved"], "jump": last and last["jump"]}
        if last and (d := km(last, lat, lon)) > JUMP_KM and d / 1.852 > JUMP_KN * (t - last["t"]) / HOUR:
            tr["jump"] = t  # two transmitters with one MMSI, or false positions
            self._end(mmsi, t, out, doubt=True)
        if sog is None or sog >= SOG_NONE or (tr["jump"] is not None and t - tr["jump"] < FORGET):
            return
        if sog >= MOVING:
            tr["moved"] = t
        region = region_of(self.regions, lat, lon)
        if sog >= SLOW or region == "outside":
            self._end(mmsi, t, out)
        else:
            self._on_slow(region, mmsi, t, lat, lon, sog, out)

    def _where(self, o: dict) -> dict:
        lat, lon = Box.centre(o)
        return {"lat": round(lat, 5), "lon": round(lon, 5), "box_km": round(Box.km(o), 2), **self.places.nearest_port(lat, lon)}

    def dump(self) -> dict:
        return {"types": self.types, "tracks": self.tracks, "tick": self.tick}

    def load(self, state: dict) -> None:
        for k, v in state.items():
            setattr(self, k, v)
