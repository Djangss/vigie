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
from vigie.signals import engine
from vigie.signals.engine import run_signal
from vigie.signals.jamming import Jamming, is_private

REGIONS = load_regions(Path("config/regions.yaml"))
T0 = datetime(2026, 12, 1, 12, tzinfo=UTC)
HERE = (55.0, 15.0)  # Baltic
FAR = (48.0, 2.0)  # in no region


def env(hex_, at, nac=9, pos=HERE, ingested=None, **ac):
    """One aircraft row; `at` = seconds after T0 of the position, `ingested` = seconds after T0 of the poll."""
    ing = T0 + timedelta(seconds=at + 1 if ingested is None else ingested)
    now = int(ing.timestamp() * 1000)
    body = {"hex": hex_, "type": "adsb_icao", "alt_baro": 30000, "lat": pos[0], "lon": pos[1], "nac_p": nac,
            "seen_pos": round((ing - T0).total_seconds() - at, 3), **ac}
    return make_envelope("adsb", {"url": "u", "now": now, "ac": {k: v for k, v in body.items() if v is not ...}}, ing)


def feed(envs, sig=None, close_at=2 * 3600):
    """Feeds in order, then a record late enough to close the hour. Returns the payloads."""
    sig, out = sig or Jamming(REGIONS), []
    for i, e in enumerate([*envs, env("tick", close_at, pos=FAR)]):
        r = to_record("raw.adsb", 0, i, None, e, 0)
        out += [p for _, p in sig.feed(r, int(r.ingested_at.timestamp() * 1000))]
    return out


def good(n, at=60, prefix="g", **k):
    return [env(f"{prefix}{i}", at, **k) for i in range(n)]


def test_counts_and_payload():
    (cell,) = feed([*good(4), env("b", 60), env("b", 70, nac=0), env("b", 80, nac=0)])
    assert cell == {"hour": "2026-12-01T12:00:00Z", "cell": h3.latlng_to_cell(*HERE, 4), "region": "baltic", "n_aircraft": 5,
                    "n_bad": 1, "n_lost_gps": 0, "minutes_heard": 5, "rules_version": 1}


def test_duplicate_report_counted_once():
    # bad 1 of 3 distinct reports; its bad row arrives three times
    rows = [env("b", 60), env("b", 65), *[env("b", 70, nac=0, ingested=72 + i) for i in range(3)]]
    assert feed([*good(4), *rows])[0]["n_bad"] == 0


def test_ground_null_and_mlat_rows_ignored():
    rows = [env("a", 60, alt_baro="ground"), env("b", 60, nac=...), env("c", 60, nac=None), env("d", 60, type="mlat"),
            env("e", 60, type="adsb_icao_nt"), env("f", 60, lat=...)]
    assert feed([*good(4), *rows]) == []
    assert feed([*good(5), *rows])[0]["n_aircraft"] == 5


@pytest.mark.parametrize("age_s, n", [(24 * 3600 - 60, 5), (24 * 3600 + 60, 4)])
def test_bad_needs_good_report_within_24h(age_s, n):
    out = feed([env("b", 600 - age_s), *good(5), env("b", 600, nac=0)])
    last = [c for c in out if c["hour"] == "2026-12-01T12:00:00Z"][0]
    assert (last["n_aircraft"], last["n_bad"]) == ((6, 1) if n == 5 else (5, 0))


def test_half_bad_is_bad():
    half = [env("b", 60), env("b", 70, nac=7)]
    assert feed([*good(4), *half])[0]["n_bad"] == 1
    assert feed([*good(4), *half, env("b", 80)])[0]["n_bad"] == 0


def lost(n, prefix="l"):
    return [env(f"{prefix}{i}", 60, type="mlat", nac=0, gpsOkBefore=1.0) for i in range(n)]


def test_emission_counts_lost_gps():
    (c,) = feed([*good(2), *lost(3)])
    assert (c["n_aircraft"], c["n_lost_gps"]) == (2, 3)
    assert feed([*good(2), *lost(2)]) == []
    (c,) = feed([*good(5), *lost(1, prefix="g")])  # g0 is seen both ways
    assert (c["n_aircraft"], c["n_lost_gps"]) == (5, 0)


def test_good_report_outside_region_counts():
    assert feed([env("b", 10, pos=FAR), *good(4), env("b", 60, nac=0)])[0]["n_bad"] == 1
    assert feed([*good(5, pos=FAR)]) == []


@pytest.mark.parametrize("late_s, n", [(119, 6), (121, 5)])
def test_late_row_dropped_after_grace(late_s, n):
    assert feed([*good(5), env("z", 3590, ingested=3600 + late_s)])[0]["n_aircraft"] == n


def test_row_from_the_future_dropped():
    assert feed([*good(5), env("z", 7000, ingested=60)], close_at=4 * 3600)[0]["n_aircraft"] == 5


def test_minutes_heard_is_region_wide():
    elsewhere = [env("x", 60 * m, pos=(60.0, 25.0)) for m in range(10, 40)]
    (c,) = feed([*good(5), *elsewhere, *[env("y", 60 * m, pos=(34.0, 30.0)) for m in range(40, 50)]])
    assert c["minutes_heard"] == 35  # 5-minute slots: 00 and 10 to 35


def test_normal_polling_hears_the_whole_hour():  # one sweep takes over 156 s, so whole minutes are always missing
    (c,) = feed([*good(5), *[env("x", s) for s in range(0, 3600, 160)]])
    assert c["minutes_heard"] == 60


@pytest.mark.parametrize("ac", [{}, *({"dbFlags": v} for v in (0, 1, 4, 8, 12, "x", None))])
def test_privacy_matches_staging(ac):
    duckdb = pytest.importorskip("duckdb")
    from vigie.lake.staging_sql import _private

    value = json.dumps({"payload": {"ac": {"hex": "a", **ac}}})
    assert is_private(ac) == duckdb.execute(f"SELECT {_private()} FROM (SELECT $1 AS value)", [value]).fetchone()[0]


def test_private_aircraft_leave_no_trace():
    sig = Jamming(REGIONS)
    assert feed([*good(4), env("private", 60, dbFlags=8), *lost(0)], sig) == []
    assert "private" not in json.dumps(sig.dump())


def test_no_hex_in_payload():
    out = feed([*good(5, prefix="abc12"), *lost(2, prefix="def34")])
    assert out and "abc12" not in json.dumps(out) and "def34" not in json.dumps(out)


def test_bad_records_are_skipped():
    sig = Jamming(REGIONS)
    junk = [make_envelope("adsb", p, T0) for p in ({"url": "u", "now": None, "ac": None}, {"now": 1, "ac": {"hex": "a", "nac_p": "?"}}, 3)]
    assert feed([*junk, b"garbage", *good(5)], sig)[0]["n_aircraft"] == 5


def make_log(seed=3):
    """Two hours of 14 aircraft over two cells, some jammed, some lost, over 3 partitions."""
    r, log = random.Random(seed), {0: [], 1: [], 2: []}
    for s in range(0, 9000, 60):
        for a in range(14):
            jam = a % 4 == 0 and 1800 < s < 5400
            kw = {"type": "mlat", "gpsOkBefore": 1.0} if a == 5 and s > 3000 else {}
            v = env(f"h{a}", s - r.randint(0, 50), nac=0 if jam else 9, pos=(55.0, 15.0) if a % 2 else (60.0, 25.0), ingested=s + a / 100, **kw)
            log[a % 3].append((len(log[a % 3]), v, 0))
    return log


async def test_replay_and_restart_identical(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)

    async def run(broker, d, sink, fresh=True, **kw):
        with pytest.raises(Killed):
            await run_signal(Settings(state_dir=d), Jamming(REGIONS), sink, Heartbeat(None), broker.consumer(**kw), fresh)
        return [(k, json.loads(v)["payload"]) for _, k, v in sink.sent]

    log = make_log()
    want = await run(FakeBroker(log), tmp_path / "a", MemorySink())
    assert len(want) >= 4 and any(p["n_bad"] for _, p in want) and any(p["n_lost_gps"] for _, p in want)
    r = random.Random(0)
    assert await run(FakeBroker(log), tmp_path / "b", MemorySink(), chunks=lambda: r.randint(0, 40)) == want
    broker, sink = FakeBroker(log), MemorySink()
    for i in range(sum(map(len, log.values())) // 50 + 1):  # a kill at every 50th record of one continuous run
        await run(broker, tmp_path / "c", sink, fresh=i == 0, kill_after=50, chunks=lambda: 17)
    assert await run(broker, tmp_path / "c", sink, fresh=False) == want
