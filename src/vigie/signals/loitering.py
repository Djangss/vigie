"""Loitering: a cargo ship or tanker drifts for six hours or more, away from ports and habitual stops.
An observation about movement; it does not say why. Rules and thresholds: docs/signals-2026-12.md."""

from vigie.envelope import SIGNAL_TOPICS
from vigie.signals.ais import iso
from vigie.signals.slow import HOLE, HOUR, Box, SlowVessels, drifted

DWELL = 6 * HOUR
BOX_KM = 2  # vessels at anchor swing less than this
SOG_MIN = 0.3  # mean; below it the box is position noise


class Loitering(SlowVessels):
    topic_out = SIGNAL_TOPICS["loitering"]
    rules_version = 1  # bump on any change of rules, ports or stops file, with dbt var loitering_rules_version, then recompute

    def __init__(self, *args):
        super().__init__(*args)
        self.dwells: dict[str, dict] = {}  # MMSI -> its present slow period

    def _on_slow(self, region: str, mmsi: str, t: int, lat: float, lon: float, sog: float, out: list) -> None:
        d = self.dwells.get(mmsi)
        if d and t - d["t"] > HOLE:
            if d["open"] and drifted(d, t, lat, lon):
                d["uncertain"] = True
            else:
                self._end(mmsi, t, out)
                d = None
        if d is None:
            d = self.dwells[mmsi] = {"start": t, "n": 0, "sog": 0.0, **Box.new(lat, lon), "region": region, "open": None, "uncertain": False}
        Box.add(d, lat, lon)
        d |= {"t": t, "lat": lat, "lon": lon, "n": d["n"] + 1, "sog": d["sog"] + sog}
        if d["open"]:
            if self.places.masked(lat, lon):
                self._end(mmsi, t, out)
        elif (t - d["start"] >= DWELL and Box.km(d) > BOX_KM and d["sog"] >= SOG_MIN * d["n"]
              and not self.places.masked(*Box.centre(d)) and not self.places.masked(lat, lon)):
            d["open"] = self.places.confidence(*Box.centre(d))
            out.append(self._event("opened", mmsi, d))

    def _end(self, mmsi: str, now: int, out: list, doubt: bool = False) -> None:
        d = self.dwells.pop(mmsi, None)
        if d and d["open"]:
            d["uncertain"] |= doubt or now - d["t"] > HOLE
            out.append(self._event("closed", mmsi, d))

    def _event(self, event: str, mmsi: str, d: dict) -> tuple[bytes, dict]:
        """Every event carries the whole observation, so the last one is enough to describe it."""
        start = iso(d["start"])
        return f"{mmsi}|{start}|{event}".encode(), {
            "mmsi": int(mmsi), "event": event, "start_time": start, "end_time": iso(d["t"]) if event == "closed" else None,
            "region": d["region"], "ship_type": self.types[mmsi], **self._where(d), "mean_sog": round(d["sog"] / d["n"], 2),
            "n_fixes": d["n"], **d["open"], "end_uncertain": d["uncertain"], "rules_version": self.rules_version,
        }

    def dump(self) -> dict:
        return {**super().dump(), "dwells": self.dwells}
