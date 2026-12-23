"""Rendezvous candidates: two cargo ships or tankers slow and side by side for two hours or more, away from ports and
habitual stops. An observation about positions, not proof of a transfer. Rules and thresholds: docs/signals-2026-12.md."""

import h3

from vigie.envelope import SIGNAL_TOPICS
from vigie.signals.ais import iso
from vigie.signals.slow import HOLE, HOUR, MINUTE, Box, SlowVessels, drifted, km

DWELL = 2 * HOUR
NEAR_KM = 0.5
FRESH = 30 * MINUTE  # a neighbour's position older than this is not compared
ARRIVED = 6 * HOUR  # one of the two was under way this recently
DRIFT_KM = 0.1  # berthed pairs do not move at all
CELL_RES = 7  # edge 1.2 km: a neighbour within NEAR_KM is in the same cell or the next one


class Rendezvous(SlowVessels):
    topic_out = SIGNAL_TOPICS["rendezvous"]
    rules_version = 1  # bump on any change of rules, ports or stops file, with dbt var rendezvous_rules_version, then recompute

    def __init__(self, *args):
        super().__init__(*args)
        self.stopped: dict[str, str] = {}  # MMSI -> cell; slow vessels away from ports and habitual stops only
        self.cells: dict[str, dict[str, int]] = {}  # cell -> {MMSI: 1}
        self.pairs: dict[str, dict] = {}  # "low MMSI|high MMSI" -> its present time side by side
        self.partners: dict[str, dict[str, int]] = {}  # MMSI -> {MMSI: 1}, both ways

    def _on_slow(self, region: str, mmsi: str, t: int, lat: float, lon: float, sog: float, out: list) -> None:
        if self.places.masked(lat, lon):
            self._end(mmsi, t, out)
            return
        self._leave_cell(mmsi)
        cell = self.stopped[mmsi] = h3.latlng_to_cell(lat, lon, CELL_RES)
        self.cells.setdefault(cell, {})[mmsi] = 1
        near = {m for c in h3.grid_disk(cell, 1) for m in self.cells.get(c, ())} | self.partners.get(mmsi, {}).keys()
        for other in sorted(near - {mmsi}):
            o = self.tracks[other]
            if t - o["t"] > FRESH:
                continue
            if (d := km(o, lat, lon)) <= NEAR_KM:
                self._together(region, *sorted((mmsi, other)), t, (lat + o["lat"]) / 2, (lon + o["lon"]) / 2, d, out)
            else:
                self._part(*sorted((mmsi, other)), t, out)

    def _together(self, region: str, a: str, b: str, t: int, lat: float, lon: float, d: float, out: list) -> None:
        key = f"{a}|{b}"
        p = self.pairs.get(key)
        if p and t - p["t"] > HOLE:
            if p["open"] and drifted(p, t, lat, lon):
                p["uncertain"] = True
            else:
                self._part(a, b, t, out)
                p = None
        if p is None:
            moved = max((m for v in (a, b) if (m := self.tracks[v]["moved"]) is not None), default=None)
            if moved is None or t - moved > ARRIVED:
                return
            p = self.pairs[key] = {"start": t, "n": 0, "sum": 0.0, "min": d, **Box.new(lat, lon), "region": region, "moving": t - moved,
                                   "open": None, "uncertain": False}
            self.partners.setdefault(a, {})[b] = self.partners.setdefault(b, {})[a] = 1
        Box.add(p, lat, lon)
        p |= {"t": t, "lat": lat, "lon": lon, "n": p["n"] + 1, "sum": p["sum"] + d, "min": min(p["min"], d)}
        if not p["open"] and t - p["start"] >= DWELL and Box.km(p) >= DRIFT_KM:
            p["open"] = self.places.confidence(*Box.centre(p))
            out.append(self._event("opened", a, b, p))

    def _part(self, a: str, b: str, now: int, out: list, doubt: bool = False) -> None:
        p = self.pairs.pop(f"{a}|{b}", None)
        if p is None:
            return
        for x, y in ((a, b), (b, a)):
            del self.partners[x][y]
            if not self.partners[x]:
                del self.partners[x]
        if p["open"]:
            p["uncertain"] |= doubt or now - p["t"] > HOLE
            out.append(self._event("closed", a, b, p))

    def _leave_cell(self, mmsi: str) -> None:
        if cell := self.stopped.pop(mmsi, None):
            del self.cells[cell][mmsi]
            if not self.cells[cell]:
                del self.cells[cell]

    def _end(self, mmsi: str, now: int, out: list, doubt: bool = False) -> None:
        self._leave_cell(mmsi)
        for other in sorted(self.partners.get(mmsi, ())):
            self._part(*sorted((mmsi, other)), now, out, doubt)

    def _event(self, event: str, a: str, b: str, p: dict) -> tuple[bytes, dict]:
        """Every event carries the whole observation, so the last one is enough to describe it."""
        start = iso(p["start"])
        return f"{a}|{b}|{start}|{event}".encode(), {
            "mmsi_1": int(a), "mmsi_2": int(b), "event": event, "start_time": start, "end_time": iso(p["t"]) if event == "closed" else None,
            "region": p["region"], "ship_type_1": self.types[a], "ship_type_2": self.types[b], **self._where(p),
            "min_distance_m": round(p["min"] * 1000), "mean_distance_m": round(p["sum"] / p["n"] * 1000),
            "hours_since_moving": round(p["moving"] / HOUR, 2), "n_fixes": p["n"], **p["open"],
            "end_uncertain": p["uncertain"], "rules_version": self.rules_version,
        }

    def dump(self) -> dict:
        return {**super().dump(), "stopped": self.stopped, "cells": self.cells, "pairs": self.pairs, "partners": self.partners}
