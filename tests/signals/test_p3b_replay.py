"""Loitering, rendezvous and military through the real engine: replayed, killed and recomputed runs agree."""

import json
import random

import pytest
from pyarrow.fs import LocalFileSystem

from tests.fakes import FakeBroker, Killed, MemorySink
from tests.signals import test_loitering as lo
from tests.signals import test_military as mi
from tests.signals import test_rendezvous as rv
from tests.signals.test_darkgap import MIN, REGIONS, T0, V, fix
from vigie.archive import to_record, write_batch
from vigie.config import Settings
from vigie.heartbeat import Heartbeat
from vigie.signals import engine
from vigie.signals.engine import run_signal
from vigie.signals.military import Military
from vigie.signals.recompute import recompute

H = 3600


def drifting():  # opened and closed, open across an outage, jumping, still open at the end
    away = (lo.HERE[0] + 1, lo.HERE[1])
    return [*lo.drift(0, 8 * H, V), fix(V, 8 * H + 60, sog=9.0), *lo.drift(0, 7 * H, V + 1), *lo.drift(12 * H, 16 * H, V + 1), fix(V + 1, 17 * H, sog=9.0),
            *lo.drift(0, 7 * H, V + 2), fix(V + 2, 7 * H + 60, away, 0.5), *lo.drift(5 * H, 18 * H, V + 3)]


def meeting():
    return [*rv.pair(3 * H), *rv.stay(V, 8 * H, 10 * H), *rv.stay(rv.W, 8 * H, 10 * H, 200), fix(V, 10 * H + 60, rv.at(10 * H), 7.0),
            rv.arrive(rv.X, 8 * H - 5 * MIN), *rv.stay(rv.X, 8 * H, 11 * H, 400), *rv.stay(rv.W, 10 * H + 600, 11 * H, 200)]


def flying():
    r = random.Random(1)
    rows = [mi.ac(f"h{r.randrange(9)}", s, r.choice([mi.MED, mi.BALTIC, (40.0, -40.0)])) for s in range(0, 5 * H, 40)]
    return [e for e in rows if not 1.5 * H < (e[0] - T0).total_seconds() < 3.2 * H]


CASES = {"loitering": (lo.signal, drifting, 7), "rendezvous": (rv.signal, meeting, 5), "military": (lambda: Military(REGIONS), flying, 15)}


def make_log(events, seed=2):
    r, log = random.Random(seed), {0: [], 1: [], 2: []}
    for _, v in sorted(events, key=lambda e: e[0]):
        log[p := r.randrange(3)].append((len(log[p]), v, 0))
    return log


async def run(broker, d, signal, sink, fresh=True, **kw):
    with pytest.raises(Killed):
        await run_signal(Settings(state_dir=d), signal, sink, Heartbeat(None), broker.consumer(**kw), fresh)
    return [(k, json.loads(v)["payload"]) for _, k, v in sink.sent]


@pytest.mark.parametrize("name", CASES)
async def test_replay_restart_and_recompute_identical(tmp_path, monkeypatch, name):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)
    make, events, at_least = CASES[name]
    log, r = make_log(events()), random.Random(0)
    want = await run(FakeBroker(log), tmp_path / "a", make(), MemorySink())
    assert len(want) >= at_least
    assert await run(FakeBroker(log), tmp_path / "b", make(), MemorySink(), chunks=lambda: r.randint(0, 40)) == want

    broker, sink = FakeBroker(log), MemorySink()
    for i in range(sum(map(len, log.values())) // 20 + 1):
        await run(broker, tmp_path / "c", make(), sink, fresh=i == 0, kill_after=20, chunks=lambda: 7)
    assert await run(broker, tmp_path / "c", make(), sink, fresh=False) == want

    fs, topic, sink = LocalFileSystem(), make().topic_in, MemorySink()
    recs = sorted((to_record(topic, p, o, None, v, ts) for p, rows in log.items() for o, v, ts in rows), key=lambda x: (x.ingested_at, x.partition, x.offset))
    write_batch(fs, str(tmp_path / "raw"), recs)
    end = recs[-1].ingested_at.replace(minute=0, second=0, microsecond=0)
    await recompute(Settings(state_dir=tmp_path / "d", s3_bucket=str(tmp_path / "raw")), fs, make(), sink, [0, 1, 2], end)
    assert 0 < len(sink.sent) and await run(FakeBroker(log), tmp_path / "d", make(), sink, fresh=False) == want
