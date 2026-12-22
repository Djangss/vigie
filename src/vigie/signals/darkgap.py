"""AIS dark gaps: a commercial vessel under way stops transmitting for two hours or more, then reappears or not.
An observation about reception. Confidence says how poorly receiver coverage explains the silence, never that the
transponder was switched off. Rules and thresholds: docs/signals-2026-12.md."""

import csv
import logging
import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import h3

from vigie.archive import Record
from vigie.config import Region, region_of
from vigie.envelope import SIGNAL_TOPICS, TOPICS
from vigie.signals.engine import payload

log = logging.getLogger(__name__)

MINUTE = 60_000
GAP = 120 * MINUTE
OUTAGE = 5 * MINUTE  # no position at all in a region for this long
MASS_SHARE, MASS_MIN, MASS_WINDOW = 0.25, 20, 30 * MINUTE  # this much of a region's fleet silent together: the feed lost a part
EXPIRE = 7 * 24 * 60 * MINUTE
MAX_AGE = 2 * MINUTE  # older fixes are late, newer than this ahead of the clock are wrong
CO_WINDOW, CO_MIN = 30 * MINUTE, 60 * MINUTE  # co-silent: went silent this close in time, for at least this long
HEARD_FROM, HEARD_TO, BUCKET = 10 * MINUTE, 60 * MINUTE, 10 * MINUTE  # neighbours heard this long after the last fix
KEEP = 240 * MINUTE  # history that evidence may still need: GAP + CO_WINDOW, with margin
MIN_FIXES, FIX_WINDOW = 5, 60 * MINUTE
SOG_MIN, SOG_MAX = 3.0, 40.0
H3_RES = 5
RATE_GOOD, RATE_EDGE = 0.05, 0.15
MANY_NEIGHBOURS = 3
CO_COUNT, CO_SHARE = 2, 0.25

COVERAGE_PATH = Path("config/ais_coverage.csv")
POSITION_TYPES = ("PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport")  # as lake/staging_sql.py


def load_coverage(path: Path) -> dict[str, float]:
    """cell -> silences of an hour or more per vessel-day; written by ops/ais_coverage.py."""
    with open(path, newline="") as f:
        return {r["cell"]: round((int(r["gaps"]) + 1) / (int(r["vessel_days"]) + 2), 4) for r in csv.DictReader(f)}


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _commercial(ship_type: Any) -> bool:  # passenger, cargo, tanker
    return type(ship_type) is int and 60 <= ship_type <= 89


class DarkGap:
    topic_in = TOPICS["ais"]
    topic_out = SIGNAL_TOPICS["ais_gap"]
    rules_version = 1  # bump on any change of rules or coverage file, with dbt var darkgap_rules_version, then recompute

    def __init__(self, regions: list[Region], coverage: dict[str, float] | None = None):
        self.regions = regions
        self.coverage = load_coverage(COVERAGE_PATH) if coverage is None else coverage
        self.commercial: dict[str, int] = {}  # MMSIs whose last static message is type 60-89; no other vessel is ever stored
        # shortcut: never pruned, about 20 bytes a vessel; prune by last fix if snapshots pass 10 MB
        self.tracks: dict[str, dict] = {}  # mmsi -> last fix, times of the last MIN_FIXES
        self.open: dict[str, dict] = {}  # mmsi -> the payload of its open gap, "start" in ms
        self.silences: list[list] = []  # ended silences of CO_MIN or more: [start, cell, mmsi]
        self.heard: dict[int, dict[str, dict]] = {}  # 10-minute bucket -> cell -> {mmsi: 1}
        self.region_last: dict[str, int] = {}  # clock of the region's last position, from any vessel
        self.mass: dict[str, list[list[int]]] = {}  # region -> time ranges in which too many vessels went silent together
        self.tick = 0
        self.late = self.malformed = 0  # logged hourly, not part of the state

    def feed(self, rec: Record, clock: int) -> list[tuple[bytes, dict]]:
        out: list[tuple[bytes, dict]] = []
        try:
            fix = self._parse(payload(rec))
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            self.malformed += 1
            fix = None
        region = region_of(self.regions, fix[2], fix[3]) if fix else "outside"
        if region != "outside":  # before any timer, or the silence of an outage would open gaps
            if self._silent(region, clock):
                self._end_outage(region, clock)
            self.region_last[region] = clock
        if clock // MINUTE > self.tick:
            self.tick = clock // MINUTE
            self._timers(clock, out)
        if fix:
            self._fix(clock, region, *fix, out)
        return out

    def _parse(self, p: dict) -> tuple[str, int, float, float, float | None, float | None] | None:
        kind, meta = p["MessageType"], p["MetaData"]
        mmsi = str(int(meta["MMSI"]))
        body = p["Message"][kind]
        if kind == "ShipStaticData":
            self._static(mmsi, body["Type"])
        elif kind == "StaticDataReport" and body["PartNumber"] is True and body["ReportB"]["Valid"] is True:
            self._static(mmsi, body["ReportB"]["ShipType"])
        if kind not in POSITION_TYPES:
            return None
        lat, lon, sog, cog = float(body["Latitude"]), float(body["Longitude"]), body.get("Sog"), body.get("Cog")
        if not (abs(lat) <= 90 and abs(lon) <= 180):  # 91 and 181 mean "not available"
            return None
        t = int(datetime.fromisoformat(meta["time_utc"][:19]).replace(tzinfo=UTC).timestamp()) * 1000
        return mmsi, t, lat, lon, None if sog is None else float(sog), None if cog is None else float(cog)

    def _static(self, mmsi: str, ship_type: Any) -> None:
        if _commercial(ship_type) and 201_000_000 <= int(mmsi) <= 775_999_999:
            self.commercial[mmsi] = 1
        elif self.commercial.pop(mmsi, None):
            self.tracks.pop(mmsi, None)  # an open gap stays, and closes at the next fix

    def _silent(self, region: str, clock: int) -> bool:
        return clock - self.region_last.get(region, clock) >= OUTAGE

    def _end_outage(self, region: str, clock: int) -> None:
        dropped = [m for m, tr in self.tracks.items() if tr["region"] == region]
        for m in dropped:  # silence that overlaps the outage proves nothing; each vessel must qualify again
            del self.tracks[m]
        for g in self.open.values():
            if g["region"] == region:
                g["end_uncertain"] = True
        log.warning("%s: no position for %d min, %d tracks reset", region, (clock - self.region_last[region]) // MINUTE, len(dropped))

    def _timers(self, clock: int, out: list) -> None:
        down = {r.name for r in self.regions if self._silent(r.name, clock)}
        self._find_mass_silence(clock, down)
        for mmsi, tr in list(self.tracks.items()):
            if clock - tr["t"] >= GAP and tr["region"] not in down:
                if clock - self.region_last[tr["region"]] < MINUTE:  # quiet region: an outage may be starting, wait for its next position
                    self._try_open(mmsi, tr, clock, out)
                if clock - tr["t"] >= KEEP:
                    del self.tracks[mmsi]
        for mmsi, g in list(self.open.items()):
            if clock - g["start"] >= EXPIRE and g["region"] not in down:
                del self.open[mmsi]
                out.append(self._event("expired", mmsi, g))
        self.silences = [s for s in self.silences if clock - s[0] < KEEP]
        for b in [b for b in self.heard if clock - b * BUCKET >= KEEP]:
            del self.heard[b]
        if self.tick % 60 == 0:
            log.info("%s: %d tracks, %d open gaps; in the last hour %d late and %d malformed", _iso(clock), len(self.tracks), len(self.open), self.late, self.malformed)
            self.late = self.malformed = 0

    def _find_mass_silence(self, clock: int, down: set[str]) -> None:
        """aisstream sometimes keeps sending but drops most vessels: the region is not silent, so the outage rule misses it."""
        end = clock - CO_MIN
        lost: dict[str, int] = {}
        heard: dict[str, int] = {}
        for tr in self.tracks.values():
            if tr["t"] >= end - MASS_WINDOW:
                d = lost if tr["t"] < end else heard
                d[tr["region"]] = d.get(tr["region"], 0) + 1
        for region, n in lost.items():
            if region in down or n < MASS_MIN or n < MASS_SHARE * (n + heard.get(region, 0)):
                continue
            spans = self.mass.setdefault(region, [])
            if spans and spans[-1][1] >= end - MASS_WINDOW:
                spans[-1][1] = end
            else:
                spans.append([end - MASS_WINDOW, end])
                log.warning("%s: %d of %d vessels silent together around %s, their gaps are ignored", region, n, n + heard.get(region, 0), _iso(end))
            for g in self.open.values():
                if g["region"] == region:
                    g["end_uncertain"] = True  # it may have come back unheard
        self.mass = {r: kept for r, spans in self.mass.items() if (kept := [s for s in spans if clock - s[1] < KEEP])}

    def _fix(self, clock: int, region: str, mmsi: str, t: int, lat: float, lon: float, sog: float | None, cog: float | None, out: list) -> None:
        if mmsi not in self.commercial and mmsi not in self.open:
            return
        if not clock - MAX_AGE <= t <= clock + MAX_AGE:
            self.late += 1
            return
        tr = self.tracks.get(mmsi)
        if tr and t <= tr["t"]:
            return
        if tr and t - tr["t"] >= GAP and not self._silent(tr["region"], clock):
            self._try_open(mmsi, tr, clock, out)  # back between two timer runs
        gap = self.open.get(mmsi)
        if gap and t > gap["start"]:
            del self.open[mmsi]
            nm = h3.great_circle_distance((gap["start_lat"], gap["start_lon"]), (lat, lon), unit="km") / 1.852
            gap |= {
                "gap_end": _iso(t), "end_lat": lat, "end_lon": lon, "end_region": region, "distance_nm": round(nm, 2),
                "implied_speed_kn": round(nm / ((t - gap["start"]) / 3_600_000), 2),
                "end_uncertain": gap["end_uncertain"] or self._silent(gap["region"], clock),
            }
            out.append(self._event("closed", mmsi, gap))
        if tr and t - tr["t"] >= CO_MIN and self._moving(tr):
            self.silences.append([tr["t"], tr["cell"], mmsi])
        if mmsi not in self.commercial or region == "outside":
            self.tracks.pop(mmsi, None)
            return
        cell = h3.latlng_to_cell(lat, lon, H3_RES)
        self.tracks[mmsi] = {"t": t, "lat": lat, "lon": lon, "sog": sog, "cog": cog, "region": region, "cell": cell,
                             "fixes": [*(tr["fixes"] if tr else []), t][-MIN_FIXES:]}
        self.heard.setdefault(t // BUCKET, {}).setdefault(cell, {})[mmsi] = 1

    @staticmethod
    def _moving(tr: dict) -> bool:
        return tr["sog"] is not None and SOG_MIN <= tr["sog"] <= SOG_MAX

    def _try_open(self, mmsi: str, tr: dict, clock: int, out: list) -> None:
        fixes = tr["fixes"]
        if mmsi in self.open or not self._moving(tr) or len(fixes) < MIN_FIXES or tr["t"] - fixes[0] > FIX_WINDOW:
            return
        spans = self.mass.get(tr["region"], [])
        if any(a <= tr["t"] < b for a, b in spans):
            return
        self.open[mmsi] = gap = {
            "start": tr["t"], "gap_start": _iso(tr["t"]), "region": tr["region"], "start_lat": tr["lat"], "start_lon": tr["lon"],
            "start_sog": tr["sog"], "start_cog": tr["cog"], **self._evidence(mmsi, tr, clock), "gap_end": None, "end_lat": None,
            "end_lon": None, "end_region": None, "distance_nm": None, "implied_speed_kn": None, "end_uncertain": any(a > tr["t"] for a, _ in spans),
        }
        out.append(self._event("opened", mmsi, gap))

    def _evidence(self, mmsi: str, tr: dict, clock: int) -> dict[str, Any]:
        t, lat, lon = tr["t"], tr["lat"], tr["lon"]
        if tr["cog"] is not None and 0 <= tr["cog"] < 360:  # where it would be after 30 min; 360 = no course
            d = tr["sog"] / 2 / 60
            lon += d * math.sin(math.radians(tr["cog"])) / math.cos(math.radians(lat))
            lat += d * math.cos(math.radians(tr["cog"]))
        near = h3.grid_disk(h3.latlng_to_cell(lat, lon, H3_RES), 1)
        heard = {m for b, cells in self.heard.items() if t + HEARD_FROM <= b * BUCKET < t + HEARD_TO for c in near for m in cells.get(c, ())}
        around = set(h3.grid_disk(tr["cell"], 1))
        co = {m for s, c, m in self.silences if abs(s - t) <= CO_WINDOW and c in around}
        co |= {m for m, o in self.tracks.items()
               if abs(o["t"] - t) <= CO_WINDOW and clock - o["t"] >= CO_MIN and self._moving(o) and o["cell"] in around}
        n, n_co = len(heard - {mmsi}), len(co - {mmsi})
        rate = self.coverage.get(tr["cell"])
        confidence, reason = self._confidence(rate, n, n_co, region_of(self.regions, lat, lon) != tr["region"])
        return {"confidence": confidence, "reason": reason, "habitual_rate": rate, "n_neighbours": n, "n_co_silent": n_co}

    @staticmethod
    def _confidence(rate: float | None, n: int, n_co: int, leaving: bool) -> tuple[str, str]:
        if leaving:
            return "low", "leaving_area"
        if rate is None:
            return "low", "coverage_unknown"
        if rate >= RATE_EDGE:
            return "low", "coverage_edge"
        if n_co >= CO_COUNT and n_co >= CO_SHARE * n:
            return "low", "co_silence"
        if n >= MANY_NEIGHBOURS:
            return ("high", "coverage_good") if rate < RATE_GOOD else ("medium", "coverage_mixed")
        return ("medium" if n and rate < RATE_GOOD else "low"), "few_neighbours"

    def _event(self, event: str, mmsi: str, gap: dict) -> tuple[bytes, dict]:
        """Every event carries the whole gap, so the last one is enough to describe it."""
        body = {k: v for k, v in gap.items() if k != "start"}
        return f"{mmsi}|{gap['gap_start']}|{event}".encode(), {"mmsi": int(mmsi), "event": event, **body, "rules_version": self.rules_version}

    def dump(self) -> dict:
        return {"commercial": self.commercial, "tracks": self.tracks, "open": self.open, "silences": self.silences,
                "heard": self.heard, "region_last": self.region_last, "mass": self.mass, "tick": self.tick}

    def load(self, state: dict) -> None:
        for k, v in state.items():
            setattr(self, k, v)
        self.heard = {int(b): cells for b, cells in self.heard.items()}  # JSON keys are strings
