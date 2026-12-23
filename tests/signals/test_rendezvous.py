import json

import h3
import pytest

from tests.signals.test_darkgap import HERE, MIN, REGIONS, V, fix, static
from tests.signals.test_loitering import HOUR, KM, QUIET, run
from vigie.signals.places import Places
from vigie.signals.rendezvous import Rendezvous

W, X = V + 1, V + 2


def signal(ports=(), cells=None):
    return Rendezvous(REGIONS, Places(list(ports), QUIET if cells is None else cells))


def at(s, east_m=0.0, kmh=0.1, pos=HERE):
    return pos[0] + s / HOUR * kmh * KM, pos[1] + east_m / 1000 * KM / 0.5446  # cos 57


def stay(mmsi, start, stop, east_m=0.0, sog=0.3, every=10 * MIN, type_=80, **k):
    return [static(mmsi, 0, type_), *(fix(mmsi, s, at(s, east_m, **k), sog) for s in range(start, stop + 1, every))]


def arrive(mmsi, s, sog=9.0):
    return fix(mmsi, s, at(s, 1500), sog)


def pair(stop, start=30 * MIN, a={}, b={}):  # noqa: B006
    """W waits from the start, V arrives and lies 200 m from it."""
    return [*stay(W, 0, stop, 200, **b), static(V, 0, a.get("type_", 80)), arrive(V, start - 10 * MIN), *stay(V, start, stop, **a)]


def test_opens_after_two_hours_not_before():
    assert run(pair(140 * MIN), signal()) == []
    (got,) = run(pair(150 * MIN), signal())
    assert (got["event"], got["mmsi_1"], got["mmsi_2"], got["start_time"], got["end_time"]) == ("opened", V, W, "2026-12-01T00:30:00Z", None)
    assert got["mean_distance_m"] == pytest.approx(200, abs=20) and got["min_distance_m"] <= got["mean_distance_m"]
    assert (got["ship_type_1"], got["ship_type_2"], got["region"], got["confidence"]) == (80, 80, "baltic", "normal")
    assert got["box_km"] >= 0.1 and got["hours_since_moving"] == pytest.approx(0.17, abs=0.01)


@pytest.mark.parametrize("leaving", [V, W])
def test_closes_when_one_leaves(leaving):
    got = run([*pair(4 * HOUR), fix(leaving, 4 * HOUR + 5 * MIN, at(4 * HOUR), 6.0)], signal())
    assert [(g["event"], g["end_time"], g["end_uncertain"]) for g in got] == [("opened", None, False), ("closed", "2026-12-01T04:00:00Z", False)]


def test_closes_when_apart():
    got = run([*pair(4 * HOUR), fix(V, 4 * HOUR + 5 * MIN, at(4 * HOUR, -900), 1.0), fix(V, 4 * HOUR + 9 * MIN, at(4 * HOUR, -6000), 1.0)], signal())
    assert [g["event"] for g in got] == ["opened", "closed"]


@pytest.mark.parametrize("events", [
    [*stay(V, 0, 9 * HOUR), *stay(W, 0, 9 * HOUR, 200)],  # nobody arrived
    [*stay(W, 0, 12 * HOUR, 200), arrive(V, 10 * MIN), *stay(V, 7 * HOUR, 12 * HOUR)],  # arrived too long before
    pair(9 * HOUR, a={"kmh": 0.0}, b={"kmh": 0.0}),  # berthed
    pair(9 * HOUR, a={"east_m": -400}),  # 600 m
    pair(9 * HOUR, b={"sog": 2.0}),
    pair(9 * HOUR, a={"type_": 52}),  # a tug
    pair(9 * HOUR, a={"type_": 37}),
    pair(9 * HOUR, b={"type_": 60}),
])
def test_ineligible(events):
    assert run(events, signal()) == []


def test_rejected_near_port_and_habitual_stop_and_nothing_kept():
    for sig in (signal(ports=[(1, HERE[0], HERE[1] + 0.05)]), signal(cells={h3.latlng_to_cell(*HERE, 6): (3, 50)})):
        assert run(pair(9 * HOUR), sig) == []
        assert not sig.pairs and not sig.cells


def test_private_vessels_leave_no_trace():
    sig = signal()
    run(pair(3 * HOUR, a={"type_": 37}), sig)
    assert str(V) not in json.dumps(sig.dump())


def test_three_vessels_make_ordered_pairs():
    got = run([*pair(3 * HOUR), arrive(X, 10 * MIN), *stay(X, 25 * MIN, 3 * HOUR, 400)], signal())
    assert sorted((g["mmsi_1"], g["mmsi_2"]) for g in got) == [(V, W), (V, X), (W, X)]


def test_outage_creates_no_signal():
    sig = signal()
    events = [*pair(100 * MIN), *stay(V, 5 * HOUR, 6 * HOUR), *stay(W, 5 * HOUR, 6 * HOUR, 200)]
    assert run(events, sig) == []  # 5.5 h side by side, never 2 h observed


def test_partial_outage_compares_no_old_position():
    """W goes silent. V stays where W was last heard: W may have left."""
    assert run([*stay(W, 0, 40 * MIN, 200), arrive(V, 20 * MIN), *stay(V, 30 * MIN, 9 * HOUR)], signal()) == []


def test_event_continues_after_an_outage():
    events = [*pair(3 * HOUR), *stay(V, 8 * HOUR, 12 * HOUR), *stay(W, 8 * HOUR, 12 * HOUR, 200), fix(V, 12 * HOUR + 60, at(12 * HOUR), 7.0)]
    got = run(events, signal())
    assert [(g["event"], g["end_time"], g["end_uncertain"]) for g in got] == [
        ("opened", None, False), ("closed", "2026-12-01T12:00:00Z", True)]


def test_vessel_that_never_returns_closes_after_a_day():
    got = run([*pair(3 * HOUR), *stay(V, 3 * HOUR + 10 * MIN, 30 * HOUR)], signal())
    assert [(g["event"], g["end_uncertain"]) for g in got] == [("opened", False), ("closed", True)]
    assert got[1]["end_time"] <= "2026-12-01T03:30:00Z"


def test_jump_quarantines():
    assert run([static(V, 0), fix(V, 0, (HERE[0] + 1, HERE[1]), 0.1), *pair(9 * HOUR)], signal()) == []
