import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import h3
import pytest

from tests.fakes import FakeBroker, Killed, MemorySink
from vigie.archive import to_record
from vigie.config import Settings, load_regions
from vigie.envelope import make_envelope
from vigie.heartbeat import Heartbeat
from vigie.signals import ais as ais_messages
from vigie.signals import engine
from vigie.signals.darkgap import DarkGap, load_coverage
from vigie.signals.engine import run_signal

REGIONS = load_regions(Path("config/regions.yaml"))
T0 = datetime(2026, 12, 1, tzinfo=UTC)
HERE = (57.0, 19.0)  # Baltic
FAR = (59.8, 25.0)  # Baltic, 200 nm away: keeps the region alive, is nobody's neighbour
MED = (34.0, 30.0)
MIN = 60
V, OTHER = 219000001, 219000900


def ais(kind, mmsi, at, body, ingested=None):
    """`at` = seconds after T0."""
    t = T0 + timedelta(seconds=at)
    meta = {"MMSI": mmsi, "time_utc": t.strftime("%Y-%m-%d %H:%M:%S.123456789 +0000 UTC")}
    ing = T0 + timedelta(seconds=at + 1 if ingested is None else ingested)
    return ing, make_envelope("ais", {"MessageType": kind, "MetaData": meta, "Message": {kind: body}}, ing)


def static(mmsi, at=0, type_=70):
    return ais("ShipStaticData", mmsi, at, {"Type": type_})


def fix(mmsi, at, pos=HERE, sog=10.0, cog=0.0, **k):
    return ais("PositionReport", mmsi, at, {"Latitude": pos[0], "Longitude": pos[1], "Sog": sog, "Cog": cog}, **k)


def sail(mmsi, start, stop, pos=HERE, every=5 * MIN, **k):
    return [static(mmsi, start), *(fix(mmsi, s, pos, **k) for s in range(start, stop + 1, every))]


def alive(start, stop, pos=FAR, mmsi=OTHER, every=MIN):
    return [fix(mmsi, s, pos, sog=0.1) for s in range(start, stop + 1, every)]


def signal(rate=0.01, pos=HERE):
    cells = h3.grid_disk(h3.latlng_to_cell(*pos, 5), 3)
    return DarkGap(REGIONS, {} if rate is None else dict.fromkeys(cells, rate))


def feed(events, sig=None):
    """Feeds in ingestion order. Returns the payloads."""
    sig, out = sig if sig is not None else signal(), []
    for i, (_, e) in enumerate(sorted(events, key=lambda e: e[0])):
        r = to_record("raw.ais", 0, i, None, e, 0)
        out += [p for _, p in sig.feed(r, int(r.ingested_at.timestamp() * 1000))]
    return out


def test_opens_at_120_minutes_not_before():
    last = 30 * MIN
    assert feed([*sail(V, 0, last), *alive(0, last + 119 * MIN)]) == []
    (gap,) = feed([*sail(V, 0, last), *alive(0, last + 121 * MIN)])
    assert (gap["event"], gap["mmsi"], gap["gap_start"], gap["region"]) == ("opened", V, "2026-12-01T00:30:00Z", "baltic")
    assert (gap["start_lat"], gap["start_lon"], gap["gap_end"], gap["end_uncertain"]) == (*HERE, None, False)


def test_late_return_closes_just_under_two_hours():  # dbt accepts from 118 min: fixes may be MAX_AGE older than the clock
    last, back = 30 * MIN, 30 * MIN + 119 * MIN + 55
    got = feed([*sail(V, 0, last), *alive(0, last + 125 * MIN, every=10), fix(V, back, ingested=last + 121 * MIN)])
    assert [g["event"] for g in got] == ["opened", "closed"]
    assert got[1]["gap_end"] == "2026-12-01T02:29:55Z"


@pytest.mark.parametrize("events", [
    [static(V), *(fix(V, s * MIN, sog=0.2) for s in range(0, 31, 5))],
    [static(V), *(fix(V, s * MIN, sog=None) for s in range(0, 31, 5))],
    [static(V), *(fix(V, s * MIN, sog=102.3) for s in range(0, 31, 5))],
    [static(V), *(fix(V, s * MIN) for s in range(0, 31, 10))],  # 4 fixes
    [static(V), *(fix(V, s * MIN) for s in range(0, 101, 20))],  # 6 fixes, 4 in the last hour
    *[[static(V, type_=t), *(fix(V, s * MIN) for s in range(0, 31, 5))] for t in (0, 30, 36, 37, 59, 90)],
    [fix(V, s * MIN) for s in range(0, 31, 5)],  # type never heard
    sail(2570001, 0, 30 * MIN),  # not a ship MMSI
])
def test_ineligible_vessels(events):
    sig = signal()
    assert feed([*events, *alive(0, 300 * MIN)], sig) == []


def test_private_vessels_leave_no_trace():
    sig = signal()
    feed([static(V, type_=37), *(fix(V, s * MIN) for s in range(0, 31, 5)), fix(219000002, 40 * MIN)], sig)
    assert str(V) not in json.dumps(sig.dump()) and "219000002" not in json.dumps(sig.dump())


def test_global_outage_opens_no_gap():
    fleet = [e for i in range(500) for e in sail(219001000 + i, 0, 30 * MIN)]
    back = (30 + 227) * MIN
    again = [e for i in range(400) for e in sail(219001000 + i, back + i % 60, back + 40 * MIN)]  # 100 never return
    assert feed([*fleet, *again, *alive(back, back + 100 * MIN)]) == []


def test_regional_outage_opens_no_gap():
    med = 219000500
    events = [*sail(V, 0, 30 * MIN), *sail(med, 0, 30 * MIN, MED), *alive(0, 30 * MIN), *alive(0, 400 * MIN, (32.0, 29.0), OTHER + 1)]
    out = feed([*events, *alive(300 * MIN, 400 * MIN)])  # the Baltic is silent from 30 to 300, the Med never
    assert [g["mmsi"] for g in out] == [med]


def test_partial_outage_opens_no_gap():
    """The feed keeps running but loses 60 of 200 vessels over a quarter of an hour, as on 2026-12-19."""
    kept = [e for i in range(140) for e in sail(219001000 + i, 0, 460 * MIN)]
    lost = [e for i in range(60) for e in sail(219002000 + i, i % 5 * MIN, (180 + i % 15) * MIN)]
    before = sail(V, 0, 30 * MIN)  # a real silence, open when the feed breaks
    just_before = sail(V + 1, 0, 150 * MIN)  # opens after the feed broke
    out = feed([*kept, *lost, *before, *just_before, fix(V, 450 * MIN), *alive(0, 460 * MIN)])
    assert [(g["mmsi"], g["event"], g["end_uncertain"]) for g in out] == [
        (V, "opened", False), (V + 1, "opened", True), (V, "closed", True)]


def test_many_vessels_silent_are_not_a_partial_outage_below_a_quarter():
    kept = [e for i in range(140) for e in sail(219001000 + i, 0, 330 * MIN)]
    lost = [e for i in range(40) for e in sail(219002000 + i, i % 5 * MIN, (180 + i % 15) * MIN)]
    assert len(feed([*kept, *lost, *alive(0, 330 * MIN)])) == 40


def test_gap_due_in_the_first_minutes_of_an_outage_does_not_open():
    """Due at 122 min; the feed stops at 121 min for 30 min. Only a record without position keeps the clock running."""
    log = [*sail(V, 0, 2 * MIN, every=30), *alive(0, 121 * MIN), *(static(V + 9, t * MIN, 70) for t in range(121, 151)), *alive(151 * MIN, 400 * MIN)]
    assert feed(log) == []


def test_open_gap_survives_outage_as_uncertain():
    events = [*sail(V, 0, 30 * MIN), *alive(0, 200 * MIN), *alive(260 * MIN, 300 * MIN), fix(V, 290 * MIN)]
    opened, closed = feed(events)
    assert (opened["event"], opened["end_uncertain"]) == ("opened", False)
    assert (closed["event"], closed["end_uncertain"], closed["gap_end"]) == ("closed", True, "2026-12-01T04:50:00Z")


def test_vessel_that_ends_the_outage_closes_its_gap_as_uncertain():
    out = feed([*sail(V, 0, 30 * MIN), *alive(0, 200 * MIN), fix(V, 260 * MIN)])
    assert [(g["event"], g["end_uncertain"]) for g in out] == [("opened", False), ("closed", True)]


def test_four_minute_hole_is_not_an_outage():
    (gap,) = feed([*sail(V, 0, 30 * MIN), *alive(0, 60 * MIN), *alive(64 * MIN, 152 * MIN)])
    assert gap["event"] == "opened"


def neighbours(n, first=100):
    """Vessels that keep sailing beside V, heard all along."""
    return [e for i in range(n) for e in sail(219000000 + first + i, 0, 160 * MIN)]


def silent_with(n, at=35 * MIN):
    return [e for i in range(n) for e in sail(219000200 + i, 0, at)]


@pytest.mark.parametrize("rate, extra, course, confidence, reason", [
    (0.049, neighbours(3), 0.0, "high", "coverage_good"),
    (0.049, neighbours(2), 0.0, "medium", "few_neighbours"),
    (0.049, [], 0.0, "low", "few_neighbours"),
    (0.05, neighbours(3), 0.0, "medium", "coverage_mixed"),
    (0.05, neighbours(2), 0.0, "low", "few_neighbours"),
    (0.15, neighbours(3), 0.0, "low", "coverage_edge"),
    (None, neighbours(3), 0.0, "low", "coverage_unknown"),
    (0.01, [*neighbours(8), *silent_with(2)], 0.0, "low", "co_silence"),
    (0.01, [*neighbours(9), *silent_with(2)], 0.0, "high", "coverage_good"),  # 2 of 9 is under 25 %
    (0.01, [*neighbours(3), *silent_with(1)], 0.0, "high", "coverage_good"),
])
def test_confidence_table(rate, extra, course, confidence, reason):
    out = feed([*sail(V, 0, 30 * MIN, cog=course), *extra, *alive(0, 151 * MIN)], signal(rate))
    (gap,) = [g for g in out if g["mmsi"] == V]
    assert (gap["confidence"], gap["reason"]) == (confidence, reason)
    assert gap["habitual_rate"] == rate


def test_leaving_area():
    edge = (53.52, 19.0)  # 10 kn south for 30 min leaves the Baltic box
    out = feed([*sail(V, 0, 30 * MIN, edge, cog=180.0), *alive(0, 151 * MIN)], signal(pos=edge))
    assert (out[0]["confidence"], out[0]["reason"]) == ("low", "leaving_area")
    out = feed([*sail(V, 0, 30 * MIN, edge, cog=360.0), *alive(0, 151 * MIN)], signal(pos=edge))  # 360 = no course
    assert out[0]["reason"] == "few_neighbours"


def test_vessel_back_after_an_hour_still_counts_as_co_silent():
    back = [fix(219000200 + i, 100 * MIN) for i in range(2)]
    out = feed([*sail(V, 0, 30 * MIN), *neighbours(3), *silent_with(2), *back, *alive(0, 151 * MIN)])
    assert (out[0]["n_co_silent"], out[0]["reason"]) == (2, "co_silence")


def test_evidence_fixed_at_opening():
    late = [e for i in range(5) for e in sail(219000300 + i, 160 * MIN, 200 * MIN)]
    opened, closed = feed([*sail(V, 0, 30 * MIN), *neighbours(1), *late, *alive(0, 200 * MIN), fix(V, 199 * MIN)])[:2]
    keys = ("confidence", "reason", "habitual_rate", "n_neighbours", "n_co_silent")
    assert closed["event"] == "closed" and opened["n_neighbours"] == 1
    assert [opened[k] for k in keys] == [closed[k] for k in keys]


def test_close_and_expire():
    pos = (HERE[0] + 1, HERE[1])
    _, closed = feed([*sail(V, 0, 30 * MIN), *alive(0, 330 * MIN), fix(V, 330 * MIN, pos)])
    assert (closed["event"], closed["gap_end"], closed["end_lat"], closed["end_lon"]) == ("closed", "2026-12-01T05:30:00Z", *pos)
    assert closed["distance_nm"] == pytest.approx(60, abs=0.2) and closed["implied_speed_kn"] == pytest.approx(12, abs=0.1)
    _, expired = feed([*sail(V, 0, 30 * MIN), *alive(0, 8 * 24 * 60 * MIN, every=4 * MIN)])
    assert (expired["event"], expired["gap_end"], expired["distance_nm"]) == ("expired", None, None)


def test_type_change_still_closes():
    out = feed([*sail(V, 0, 30 * MIN), *alive(0, 200 * MIN), static(V, 190 * MIN, type_=37), fix(V, 195 * MIN)])
    assert [g["event"] for g in out] == ["opened", "closed"]


def test_return_between_two_timer_runs_is_a_gap():
    last = 30 * MIN
    out = feed([*sail(V, 0, last), *alive(0, last + 119 * MIN), fix(V, last + 120 * MIN)])
    assert [g["event"] for g in out] == ["opened", "closed"]


def test_old_and_repeated_fixes_ignored():
    stale = [fix(V, 25 * MIN, ingested=140 * MIN), fix(V, 30 * MIN, ingested=141 * MIN)]
    assert [g["event"] for g in feed([*sail(V, 0, 30 * MIN), *stale, *alive(0, 151 * MIN)])] == ["opened"]
    few = [static(V), *(fix(V, 30 * MIN, ingested=30 * MIN + i) for i in range(6))]
    assert feed([*few, *alive(0, 200 * MIN)]) == []


def test_bad_records_are_skipped():
    junk = [(T0, make_envelope("ais", p, T0)) for p in (3, {}, {"MessageType": "PositionReport", "MetaData": {"MMSI": V, "time_utc": "x"}})]
    bad = [fix(V, 60, (None, None)), fix(V, 61, (91.0, 181.0)), (T0, b"garbage")]
    assert len(feed([*junk, *bad, *sail(V, 0, 30 * MIN), *alive(0, 151 * MIN)])) == 1


def test_message_types_match_staging():
    sql = pytest.importorskip("vigie.lake.staging_sql")
    assert ais_messages.POSITION_TYPES == sql.POSITION_TYPES


def test_shipped_coverage_file():
    cov = load_coverage(Path("config/ais_coverage.csv"))
    assert len(cov) > 500 and all(r > 0 for r in cov.values())
    assert all(h3.get_resolution(c) == 5 for c in cov)


def make_log(seed=5):
    """12 vessels, four of which go silent (one for good), and a 20-minute outage, over 3 partitions."""
    r, rows = random.Random(seed), []
    for i in range(12):
        m, pos = 219000100 + i, (57.0 + i / 100, 19.0)
        rows.append(static(m, i))
        for s in range(0, 560 * MIN, 5 * MIN):
            if (i < 3 and 60 * MIN < s < (200 + 20 * i) * MIN) or (i == 3 and s > 90 * MIN) or 420 * MIN < s < 440 * MIN:
                continue
            rows.append(fix(m, s + r.randint(0, 60), pos, ingested=s + 62 + i / 100))
    log = {0: [], 1: [], 2: []}
    for j, (_, v) in enumerate(sorted(rows, key=lambda e: e[0])):
        log[j % 3].append((len(log[j % 3]), v, 0))
    return log


async def test_replay_and_restart_identical(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)

    async def run(broker, d, sink, fresh=True, **kw):
        with pytest.raises(Killed):
            await run_signal(Settings(state_dir=d), signal(), sink, Heartbeat(None), broker.consumer(**kw), fresh)
        return [(k, json.loads(v)["payload"]) for _, k, v in sink.sent]

    log = make_log()
    want = await run(FakeBroker(log), tmp_path / "a", MemorySink())
    assert sorted(p["event"] for _, p in want) == ["closed"] * 3 + ["opened"] * 4
    r = random.Random(0)
    assert await run(FakeBroker(log), tmp_path / "b", MemorySink(), chunks=lambda: r.randint(0, 40)) == want
    broker, sink = FakeBroker(log), MemorySink()
    for i in range(sum(map(len, log.values())) // 20 + 1):  # kills before, during and after every open gap
        await run(broker, tmp_path / "c", sink, fresh=i == 0, kill_after=20, chunks=lambda: 7)
    assert await run(broker, tmp_path / "c", sink, fresh=False) == want
