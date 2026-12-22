"""GPS interference from ADS-B integrity fields: per hour and H3 cell, how many aircraft report poor position accuracy.
An observation about aircraft receivers, not proof of jamming. Rules and thresholds: docs/signals-2026-12.md."""

import logging
from datetime import UTC, datetime
from typing import Any

import h3

from vigie.archive import Record
from vigie.config import Region, region_of
from vigie.envelope import SIGNAL_TOPICS, TOPICS
from vigie.signals.engine import payload

log = logging.getLogger(__name__)

HOUR = 3_600_000
GRACE = 120_000
GOOD_FOR = 24 * HOUR  # a bad report counts only if the aircraft reported well this recently
NACP_GOOD = 8
H3_RES = 4
MIN_AIRCRAFT = 5
PRIVACY_MASK = 4 | 8  # PIA, LADD: same rule as lake/staging_sql.py, kept in step by a test (that module needs the lake image)


def is_private(ac: dict) -> bool:
    flags = ac.get("dbFlags")
    if flags is None:
        return False
    return type(flags) is not int or flags & PRIVACY_MASK != 0  # anything but an int fails closed


def _new_hour() -> dict[str, dict]:
    # heard: region -> bitmask of 5-minute slots; region: cell -> region; seen: hex -> event times;
    # scored: cell -> hex -> [reports, bad reports]; lost: cell -> {hex: 1}
    return {"heard": {}, "region": {}, "seen": {}, "scored": {}, "lost": {}}


class Jamming:
    topic_in = TOPICS["adsb"]
    topic_out = SIGNAL_TOPICS["gps_jamming"]
    rules_version = 1  # bump on any rule change, with dbt var jamming_rules_version, then recompute

    def __init__(self, regions: list[Region]):
        self.regions = regions
        self.hours: dict[int, dict[str, dict]] = {}
        self.last_good: dict[str, int] = {}
        self.late = self.malformed = 0  # logged at each hour close, not part of the state

    def feed(self, rec: Record, clock: int) -> list[tuple[bytes, dict]]:
        out = self._close_hours(clock)
        try:
            row = self._parse(payload(rec))
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            self.malformed += 1
            return out
        if row:
            self._add(clock, *row)
        return out

    @staticmethod
    def _parse(p: dict) -> tuple[str, int, float, float, str | None, int | None, bool] | None:
        ac = p["ac"]
        if is_private(ac) or ac.get("lat") is None or ac.get("lon") is None:
            return None
        t = int(p["now"]) - round(float(ac.get("seen_pos") or 0) * 1000)
        nac = ac.get("nac_p")
        airborne = ac.get("alt_baro") != "ground"
        return (str(ac["hex"]), t, float(ac["lat"]), float(ac["lon"]), ac.get("type") if airborne else None,
                None if nac is None else int(nac), ac.get("gpsOkBefore") is not None)

    def _add(self, clock: int, hex_: str, t: int, lat: float, lon: float, kind: str | None, nac: int | None, had_gps: bool) -> None:
        start = t - t % HOUR
        if start + HOUR + GRACE <= clock or t > clock + GRACE:
            self.late += 1
            return
        region = region_of(self.regions, lat, lon)
        scored = kind == "adsb_icao" and nac is not None
        bad = scored and nac < NACP_GOOD
        if scored and not bad:
            self.last_good[hex_] = max(t, self.last_good.get(hex_, t))
        if region == "outside":
            return
        h = self.hours.setdefault(start, _new_hour())
        h["heard"][region] = h["heard"].get(region, 0) | 1 << (t - start) // 300_000  # one polling sweep takes nearly 3 min
        lost = kind == "mlat" and had_gps  # ground stations still place it, its own GPS position is gone
        if bad and (hex_ not in self.last_good or t - self.last_good[hex_] > GOOD_FOR):
            return  # never known to report well: probably its equipment
        if not (scored or lost):
            return
        cell = h3.latlng_to_cell(lat, lon, H3_RES)
        h["region"][cell] = region
        if lost:
            h["lost"].setdefault(cell, {})[hex_] = 1
            return
        seen = h["seen"].setdefault(hex_, {})
        if t in seen:  # overlapping polls return the same report several times
            return
        seen[t] = 1
        n = h["scored"].setdefault(cell, {}).setdefault(hex_, [0, 0])
        n[0] += 1
        n[1] += bad

    def _close_hours(self, clock: int) -> list[tuple[bytes, dict]]:
        out = []
        for start in sorted(s for s in self.hours if s + HOUR + GRACE <= clock):
            h = self.hours.pop(start)
            hour = datetime.fromtimestamp(start / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            for cell in sorted(h["region"]):
                result = self._result(h, cell)
                if result["n_aircraft"] + result["n_lost_gps"] >= MIN_AIRCRAFT:
                    out.append((f"{hour}|{cell}".encode(), {"hour": hour, **result}))
            self.last_good = {k: t for k, t in self.last_good.items() if t >= start + HOUR - GOOD_FOR}  # no later row can use the rest
            log.info("hour %s: %d cells emitted; since the last close %d late and %d malformed rows skipped", hour, len(out), self.late, self.malformed)
            self.late = self.malformed = 0
        return out

    def _result(self, h: dict[str, dict], cell: str) -> dict[str, Any]:
        scored, region = h["scored"].get(cell, {}), h["region"][cell]
        return {
            "cell": cell, "region": region, "n_aircraft": len(scored), "n_bad": sum(2 * b >= n for n, b in scored.values()),
            "n_lost_gps": len(h["lost"].get(cell, {}).keys() - scored.keys()),
            "minutes_heard": 5 * h["heard"][region].bit_count(), "rules_version": self.rules_version,
        }

    def dump(self) -> dict:
        return {"hours": self.hours, "last_good": self.last_good}

    def load(self, state: dict) -> None:
        self.last_good = state["last_good"]
        self.hours = {int(s): h for s, h in state["hours"].items()}
        for h in self.hours.values():
            h["seen"] = {hex_: {int(t): 1 for t in ts} for hex_, ts in h["seen"].items()}  # JSON keys are strings
