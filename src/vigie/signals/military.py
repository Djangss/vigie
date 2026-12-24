"""Military air activity: per hour and region, how many aircraft flagged as military were in the air.
A lower bound on what receivers heard, without any aircraft identifier. Rules and limits: docs/signals-2026-12.md."""

import logging

from vigie.archive import Record
from vigie.config import Region, region_of
from vigie.envelope import SIGNAL_TOPICS, TOPICS
from vigie.signals.ais import iso
from vigie.signals.engine import payload
from vigie.signals.jamming import GRACE, HOUR, is_private

log = logging.getLogger(__name__)

FEED = "/v2/mil"  # worldwide, polled every minute: it is heard even when a region is empty
MILITARY = 1  # dbFlags bit
MAX_POSITION_AGE_S = 120


class Military:
    topic_in = TOPICS["adsb"]
    topic_out = SIGNAL_TOPICS["military_air"]
    rules_version = 1  # bump on any rule change, with dbt var military_rules_version, then recompute

    def __init__(self, regions: list[Region]):
        self.regions = regions
        self.hours: dict[int, dict] = {}  # hour -> heard: bitmask of 5-minute slots, seen: region -> {hex: 1}
        self.late = self.malformed = 0  # logged at each hour close, not part of the state

    def feed(self, rec: Record, clock: int) -> list[tuple[bytes, dict]]:
        out = self._close_hours(clock)
        try:
            self._add(clock, payload(rec))
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
            self.malformed += 1
        return out

    def _hour(self, t: int, clock: int) -> dict | None:
        start = t - t % HOUR
        if start + HOUR + GRACE <= clock or t > clock + GRACE:
            self.late += 1
            return None
        return self.hours.setdefault(start, {"heard": 0, "seen": {}})

    def _add(self, clock: int, p: dict) -> None:
        if not p["url"].endswith(FEED):
            return
        now, ac = int(p["now"]), p["ac"]
        if h := self._hour(now, clock):
            h["heard"] |= 1 << now % HOUR // 300_000
        flags, age = ac.get("dbFlags"), float(ac.get("seen_pos") or 0)
        if (type(flags) is not int or not flags & MILITARY or is_private(ac) or ac.get("alt_baro") == "ground"
                or ac.get("lat") is None or ac.get("lon") is None or age > MAX_POSITION_AGE_S):
            return
        region = region_of(self.regions, float(ac["lat"]), float(ac["lon"]))
        if region != "outside" and (h := self._hour(now - round(age * 1000), clock)):
            h["seen"].setdefault(region, {})[str(ac["hex"])] = 1

    def _close_hours(self, clock: int) -> list[tuple[bytes, dict]]:
        out = []
        for start in sorted(s for s in self.hours if s + HOUR + GRACE <= clock):
            h, hour = self.hours.pop(start), iso(start)
            if not h["heard"]:  # only a position left over from the hour before an outage ended
                continue
            for r in self.regions:
                out.append((f"{hour}|{r.name}".encode(), {
                    "hour": hour, "region": r.name, "n_aircraft": len(h["seen"].get(r.name, ())),
                    "minutes_heard": 5 * h["heard"].bit_count(), "rules_version": self.rules_version,
                }))
            log.info("hour %s: since the last close %d late and %d malformed rows skipped", hour, self.late, self.malformed)
            self.late = self.malformed = 0
        return out

    def dump(self) -> dict:
        return {"hours": self.hours}

    def load(self, state: dict) -> None:
        self.hours = {int(s): h for s, h in state["hours"].items()}  # JSON keys are strings
