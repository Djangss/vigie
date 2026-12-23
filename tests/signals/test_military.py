import json
from datetime import timedelta

import pytest

from tests.signals.test_darkgap import REGIONS, T0
from vigie.archive import to_record
from vigie.envelope import make_envelope
from vigie.signals.military import Military

HOUR, MIL = 3600, "https://opendata.adsb.fi/api/v2/mil"
MED, BALTIC = (34.0, 30.0), (57.0, 19.0)
NAMES = [r.name for r in REGIONS]


def ac(hex_, s, pos=BALTIC, url=MIL, **k):
    """`s` = seconds after T0."""
    row = {"hex": hex_, "lat": pos[0], "lon": pos[1], "seen_pos": 1, "alt_baro": 20000, "dbFlags": 1, **k}
    t = T0 + timedelta(seconds=s)
    return t, make_envelope("adsb", {"url": url, "now": int(t.timestamp() * 1000), "ac": row}, t)


def elsewhere(start, stop, every=60):  # over the Atlantic: the feed is heard, no region has an aircraft
    return [ac("ae0000", s, (40.0, -40.0)) for s in range(start, stop, every)]


def run(events, sig=None):
    sig, out = sig or Military(REGIONS), []
    for i, (_, e) in enumerate(sorted(events, key=lambda e: e[0])):
        r = to_record("raw.adsb", 0, i, None, e, 0)
        out += sig.feed(r, int(r.ingested_at.timestamp() * 1000))
    return out


def counts(events):
    return {(p["hour"][11:13], p["region"]): p["n_aircraft"] for _, p in run(events) if p["n_aircraft"]}


END = elsewhere(HOUR + 121, HOUR + 122)


def test_distinct_aircraft_and_explicit_zero():
    out = run([*elsewhere(0, HOUR), ac("a", 10), ac("a", 70), ac("b", 80), ac("c", 90, MED), *END])
    assert [p["region"] for _, p in out] == NAMES
    assert {p["region"]: p["n_aircraft"] for _, p in out} == {**dict.fromkeys(NAMES, 0), "baltic": 2, "east_med": 1}
    key, first = out[0]
    assert first == {"hour": "2026-12-01T00:00:00Z", "region": "baltic", "n_aircraft": 2, "minutes_heard": 60, "rules_version": 1}
    assert key == b"2026-12-01T00:00:00Z|baltic"


@pytest.mark.parametrize("row", [
    {"alt_baro": "ground"}, {"dbFlags": 0}, {"dbFlags": 1 | 4}, {"dbFlags": 1 | 8}, {"dbFlags": "1"}, {"dbFlags": None},
    {"lat": None}, {"seen_pos": 121}, {"seen_pos": None, "lat": None}, {"url": "https://opendata.adsb.fi/api/v3/lat/57/lon/19/dist/250"},
])
def test_rows_not_counted(row):
    assert counts([*elsewhere(0, HOUR), ac("a", 100, **row), *END]) == {}


def test_outage_gives_no_row_and_no_zero():
    out = run([*elsewhere(0, HOUR), *elsewhere(4 * HOUR + 1800, 5 * HOUR), *elsewhere(5 * HOUR + 121, 5 * HOUR + 122)])
    assert sorted({(p["hour"][11:13], p["minutes_heard"]) for _, p in out}) == [("00", 60), ("04", 30)]


def test_regional_feed_does_not_count_as_heard():
    assert run([ac("a", 100, url="https://opendata.adsb.fi/api/v3/lat/57/lon/19/dist/250"), *END]) == []


def test_position_counts_in_its_own_hour():
    got = counts([*elsewhere(0, 2 * HOUR), ac("a", HOUR + 30, seen_pos=60), ac("b", HOUR + 30), *elsewhere(2 * HOUR + 121, 2 * HOUR + 122)])
    assert got == {("00", "baltic"): 1, ("01", "baltic"): 1}


def test_no_aircraft_identifier_in_results():
    out = run([*elsewhere(0, HOUR), ac("abc123", 10), *END])
    assert "abc123" not in json.dumps([(k.decode(), p) for k, p in out])


def test_bad_records_are_skipped():
    junk = [(T0, make_envelope("adsb", p, T0)) for p in (3, {}, {"url": MIL, "now": "x", "ac": {}}, {"url": None, "now": 1, "ac": {}})]
    assert counts([*junk, (T0, b"garbage"), *elsewhere(0, HOUR), ac("a", 10), ac("b", 10, seen_pos="x"), *END]) == {("00", "baltic"): 1}
