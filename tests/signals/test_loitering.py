import json

import h3
import pytest

from tests.signals.test_darkgap import HERE, MIN, REGIONS, V, T0, ais, fix, static
from vigie.archive import to_record
from vigie.envelope import make_envelope
from vigie.signals.loitering import Loitering
from vigie.signals.places import Places

HOUR = 60 * MIN
KM = 1 / 111.2
QUIET = {c: (0, 50) for c in h3.grid_disk(h3.latlng_to_cell(*HERE, 6), 8)}


def signal(ports=(), cells=None):
    return Loitering(REGIONS, Places(list(ports), QUIET if cells is None else cells))


def run(events, sig=None):
    """Feeds in ingestion order. Returns the payloads."""
    sig, out = sig if sig is not None else signal(), []
    for i, (_, e) in enumerate(sorted(events, key=lambda e: e[0])):
        r = to_record("raw.ais", 0, i, None, e, 0)
        out += [p for _, p in sig.feed(r, int(r.ingested_at.timestamp() * 1000))]
    return out


def drift(start, stop, mmsi=V, pos=HERE, kmh=0.5, sog=0.8, every=10 * MIN, type_=70):
    """Goes north at `kmh` from `pos`, counted from second 0."""
    return [static(mmsi, start, type_), *(fix(mmsi, s, (pos[0] + s / HOUR * kmh * KM, pos[1]), sog) for s in range(start, stop + 1, every))]


def test_opens_after_six_hours_not_before():
    assert run(drift(0, 6 * HOUR - 10 * MIN)) == []
    (got,) = run(drift(0, 6 * HOUR))
    assert (got["event"], got["mmsi"], got["ship_type"], got["start_time"], got["end_time"], got["region"]) == (
        "opened", V, 70, "2026-12-01T00:00:00Z", None, "baltic")
    assert got["box_km"] == pytest.approx(3.0, abs=0.01) and got["mean_sog"] == 0.8
    assert (got["confidence"], got["end_uncertain"], got["n_fixes"]) == ("normal", False, 37)
    assert got["lat"] == pytest.approx(HERE[0] + 1.5 * KM, abs=1e-4)


def test_closes_at_last_slow_fix():
    got = run([*drift(0, 8 * HOUR), fix(V, 8 * HOUR + 10 * MIN, (HERE[0] + 4 * KM, HERE[1]), 6.0)])
    assert [g["event"] for g in got] == ["opened", "closed"]
    assert (got[1]["start_time"], got[1]["end_time"], got[1]["end_uncertain"]) == ("2026-12-01T00:00:00Z", "2026-12-01T08:00:00Z", False)
    assert got[1]["box_km"] == pytest.approx(4.0, abs=0.01)


def test_opens_later_when_the_box_grows():
    (got,) = run(drift(0, 12 * HOUR, kmh=0.2))
    assert got["box_km"] == pytest.approx(2.0, abs=0.05) and got["n_fixes"] > 55


@pytest.mark.parametrize("events", [
    drift(0, 10 * HOUR, kmh=0.05),  # at anchor
    drift(0, 10 * HOUR, sog=0.1),  # position noise, no speed
    drift(0, 10 * HOUR, sog=2.0),
    drift(0, 10 * HOUR, sog=102.3),  # not available
    drift(0, 10 * HOUR, sog=None),
    drift(0, 10 * HOUR, pos=(50.0, 19.0)),  # outside the regions
    drift(0, 10 * HOUR, mmsi=2570001),
    *[drift(0, 10 * HOUR, type_=t) for t in (0, 30, 36, 37, 60, 69, 90)],
    drift(0, 10 * HOUR)[1:],  # type never heard
])
def test_ineligible(events):
    assert run(events) == []


def test_private_vessels_leave_no_trace():
    sig = signal()
    run([*drift(0, HOUR, type_=37), fix(219000002, 40 * MIN)], sig)
    assert str(V) not in json.dumps(sig.dump()) and "219000002" not in json.dumps(sig.dump())


def test_type_change_closes_and_forgets():
    sig = signal()
    got = run([*drift(0, 7 * HOUR), static(V, 7 * HOUR + 60, 37)], sig)
    assert [g["event"] for g in got] == ["opened", "closed"]
    assert str(V) not in json.dumps(sig.dump())


def test_rejected_near_port_and_habitual_stop():
    port = (1, HERE[0], HERE[1] + 0.05)
    assert run(drift(0, 10 * HOUR), signal(ports=[port])) == []
    assert run(drift(0, 10 * HOUR), signal(cells={h3.latlng_to_cell(*HERE, 6): (3, 50)})) == []
    assert len(run(drift(0, 10 * HOUR), signal(ports=[(1, HERE[0] + 0.5, HERE[1])]))) == 1


def test_drifting_into_a_port_area_closes():
    port = (1, HERE[0] + 14 * KM, HERE[1])  # reached after 8 hours
    assert [g["event"] for g in run(drift(0, 20 * HOUR), signal(ports=[port]))] == ["opened", "closed"]


def test_rarely_observed_area_is_low_confidence():
    (got,) = run(drift(0, 6 * HOUR), signal(cells={}))
    assert (got["confidence"], got["reason"], got["vessel_days_heard"]) == ("low", "area_rarely_observed", 0)


def test_hole_of_an_hour_breaks_an_unreported_dwell():
    def with_hole(m):
        return [e for e in drift(0, 7 * HOUR) if not T0.timestamp() + 3 * HOUR < e[0].timestamp() - 1 < T0.timestamp() + 3 * HOUR + m * MIN]
    assert [g["event"] for g in run(with_hole(60))] == ["opened"]
    assert run(with_hole(70)) == []


def test_outage_creates_no_signal():
    fleet = [e for i in range(50) for s, t in ((0, 4), (8, 13)) for e in drift(s * HOUR, t * HOUR, mmsi=219001000 + i)]
    assert run(fleet) == []  # 9 h slow each, never 6 h observed


def test_event_continues_after_an_outage():
    got = run([*drift(0, 7 * HOUR), *drift(12 * HOUR, 20 * HOUR), fix(V, 20 * HOUR + 60, sog=8.0)])
    assert [(g["event"], g["end_uncertain"]) for g in got] == [("opened", False), ("closed", True)]
    assert got[1]["end_time"] == "2026-12-01T20:00:00Z"


@pytest.mark.parametrize("back", [
    [fix(V, 12 * HOUR, sog=8.0)],  # returns under way
    [fix(V, 12 * HOUR, (HERE[0] + 60 * KM, HERE[1]), 0.5)],  # slow, but too far to have drifted there
    [static(219000900, 0), fix(219000900, 32 * HOUR)],  # never returns: closed when another vessel moves the clock
])
def test_end_is_uncertain_after_a_silence(back):
    got = run([*drift(0, 7 * HOUR), *back])
    assert [(g["event"], g["end_uncertain"]) for g in got] == [("opened", False), ("closed", True)]
    assert got[1]["end_time"] == "2026-12-01T07:00:00Z"


def test_jump_closes_and_quarantines_for_a_day():
    away = (HERE[0] + 1, HERE[1])
    got = run([*drift(0, 7 * HOUR), fix(V, 7 * HOUR + 60, away, 0.5), *drift(7 * HOUR + 120, 30 * HOUR)])
    assert [(g["event"], g["end_uncertain"]) for g in got] == [("opened", False), ("closed", True)]
    later = run([static(V, 0), fix(V, 0, away, 0.5), *drift(60, 32 * HOUR)])
    assert [g["start_time"] for g in later] == ["2026-12-02T00:01:00Z"]


def test_late_repeated_and_bad_records_are_skipped():
    late = [fix(V, 3 * HOUR, sog=9.0, ingested=4 * HOUR), fix(V, 4 * HOUR, sog=9.0, ingested=4 * HOUR + 30)]
    junk = [(T0, make_envelope("ais", p, T0)) for p in (3, {}, {"MessageType": "PositionReport"})]
    bad = [(T0, b"garbage"), fix(V, HOUR, (91.0, 181.0)), ais("ShipStaticData", V, 5, {})]
    assert [g["event"] for g in run([*drift(0, 6 * HOUR), *late, *junk, *bad])] == ["opened"]
