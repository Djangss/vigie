import json
import random
from datetime import UTC, datetime, timedelta

import pytest

from tests.fakes import FakeBroker, Killed, MemorySink
from vigie.archive import Record
from vigie.config import Settings
from vigie.envelope import make_envelope
from vigie.heartbeat import Heartbeat
from vigie.signals import engine
from vigie.signals.engine import Merge, SnapshotError, payload, read_snapshot, run_signal, snapshot_path, write_snapshot

T0 = datetime(2026, 12, 1, tzinfo=UTC)


class Counter:
    """Emits a running count every 5th record: any lost, repeated or reordered record changes the output."""

    topic_in, topic_out, rules_version = "raw.x", "signal.x", 1

    def __init__(self):
        self.n, self.acc, self.bad = 0, 0, 0

    def feed(self, rec, clock):
        try:
            v = payload(rec)["i"]
        except (ValueError, KeyError, TypeError):
            self.bad += 1
            return []
        self.n, self.acc = self.n + 1, (self.acc * 31 + v + clock) % 1_000_003
        return [(str(self.n).encode(), {"n": self.n, "acc": self.acc})] if self.n % 5 == 0 else []

    def dump(self):
        return {"n": self.n, "acc": self.acc, "bad": self.bad}

    def load(self, s):
        self.n, self.acc, self.bad = s["n"], s["acc"], s["bad"]


def make_log(n=120, seed=1):
    r, log = random.Random(seed), {0: [], 1: [], 2: []}
    for i in range(n):
        p = r.choice([0, 0, 0, 1, 2])
        ts = T0 + timedelta(milliseconds=100 * (i // 3))  # ties across partitions
        log[p].append((len(log[p]), make_envelope("x", {"i": i}, ts), 0))
    return log


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)


async def run(broker, tmp_path, sink=None, signal=None, hb=None, fresh=True, **kw):
    sink, signal = sink or MemorySink(), signal or Counter()
    with pytest.raises(Killed):
        await run_signal(Settings(state_dir=tmp_path), signal, sink, hb or Heartbeat(None), broker.consumer(**kw), fresh)
    return sink, signal


def results(sink):
    return [(t, k, json.loads(v)["payload"]) for t, k, v in sink.sent]


async def test_release_order_ignores_poll_interleaving(tmp_path):
    outs = []
    for seed in range(20):
        r = random.Random(seed)
        sink, _ = await run(FakeBroker(make_log()), tmp_path / str(seed), chunks=lambda r=r: r.randint(0, 7))
        outs.append(results(sink))
    assert outs[0] and all(o == outs[0] for o in outs)


def rec(p, o, s):
    return Record("raw.x", p, o, None, b"", T0 + timedelta(seconds=s))


def test_nothing_released_past_slowest_partition():
    m = Merge([0, 1])
    for o in range(3):
        m.push(rec(0, o, o))
    assert list(m.release()) == []
    m.push(rec(1, 0, 1))
    # the tie at second 1 goes to partition 0; then partition 1 is empty and may still send second 1
    assert [(r.partition, r.offset) for r, _ in m.release()] == [(0, 0), (0, 1), (1, 0)]
    assert {p: o for p, (o, _) in m.positions().items()} == {0: 2, 1: 1}


def test_sort_time_never_goes_backwards():
    m = Merge([0, 1])
    for r in (rec(0, 0, 10), rec(0, 1, 5), rec(1, 0, 7), rec(1, 1, 20), rec(0, 2, 30)):
        m.push(r)
    clocks = [c for _, c in m.release()]
    assert clocks == sorted(clocks) and len(clocks) == 4


async def test_restart_with_buffered_records(tmp_path):
    want = results((await run(FakeBroker(make_log()), tmp_path / "ref"))[0])
    for kill in range(1, 120, 7):
        broker, sink, d = FakeBroker(make_log()), MemorySink(), tmp_path / str(kill)
        await run(broker, d, sink, kill_after=kill)
        await run(broker, d, sink, fresh=False)
        assert results(sink) == want, kill


async def test_crash_between_flush_and_snapshot(tmp_path, monkeypatch):
    want = results((await run(FakeBroker(make_log()), tmp_path / "ref"))[0])
    broker, sink, real, calls = FakeBroker(make_log()), MemorySink(), engine.write_snapshot, []

    def dies(*a):
        calls.append(1)
        if len(calls) == 6:
            raise Killed
        real(*a)

    monkeypatch.setattr(engine, "write_snapshot", dies)
    await run(broker, tmp_path / "c", sink)
    await run(broker, tmp_path / "c", sink, fresh=False)
    got = results(sink)
    assert len(got) > len(want)  # some were sent twice
    dedup = {}
    for _, k, p in got:
        assert dedup.setdefault(k, p) == p  # and always with the same payload
    assert dedup == {k: p for _, k, p in want}


def test_snapshot_write_is_atomic(tmp_path, monkeypatch):
    path, c, m = tmp_path / "s.json.gz", Counter(), Merge([0])
    c.n = 7
    write_snapshot(path, c, m)
    c.n = 8
    monkeypatch.setattr(engine.os, "fsync", lambda fd: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(OSError):
        write_snapshot(path, c, m)
    back = Counter()
    read_snapshot(path, back)
    assert back.n == 7


async def test_unreadable_snapshot_fails(tmp_path):
    path = snapshot_path(Settings(state_dir=tmp_path), Counter())
    path.write_bytes(b"\x1f\x8bnot gzip")
    with pytest.raises(SnapshotError, match="recompute"):
        read_snapshot(path, Counter())


async def start(broker, tmp_path, signal=None, fresh=False):
    await run_signal(Settings(state_dir=tmp_path), signal or Counter(), MemorySink(), Heartbeat(None), broker.consumer(), fresh)


async def test_expired_offset_fails(tmp_path):
    broker = FakeBroker(make_log())
    await run(broker, tmp_path, kill_after=20)
    broker.begin = {0: 60}
    with pytest.raises(SnapshotError, match="retention.*recompute"):
        await start(broker, tmp_path)


async def test_snapshot_ahead_of_topic_fails(tmp_path):  # topic recreated: its offsets restarted
    await run(FakeBroker(make_log()), tmp_path)
    with pytest.raises(SnapshotError, match="recompute"):
        await start(FakeBroker(make_log(20)), tmp_path)


async def test_rules_version_mismatch_fails(tmp_path):
    broker, newer = FakeBroker(make_log()), Counter()
    await run(broker, tmp_path, kill_after=20)
    newer.rules_version = 2
    with pytest.raises(SnapshotError, match="recompute"):
        await start(broker, tmp_path, newer)


async def test_missing_snapshot_needs_fresh(tmp_path):
    with pytest.raises(SnapshotError, match="--fresh"):
        await start(FakeBroker(make_log()), tmp_path)


async def test_malformed_record_is_skipped(tmp_path):
    log = make_log(30)
    ts = int(T0.timestamp() * 1000)
    good = log[0]
    log[0] = [(i, v, t) for i, (_, v, t) in enumerate(
        [good[0], (0, b"garbage", ts), (0, b"[1]", ts), (0, b'{"ingested_at": "2026-12-01T00:00:00Z"}', ts), (0, b"\xff\xfe", ts), *good[1:]])]
    _, sig = await run(FakeBroker(log), tmp_path)
    assert sig.bad == 4 and sig.n > 15


async def test_partition_ahead_is_paused(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "MAX_BUFFER", 10)
    want = results((await run(FakeBroker(make_log()), tmp_path / "ref", chunks=lambda: 1))[0])
    made, broker = [], FakeBroker(make_log())
    factory = broker.consumer(chunks=lambda: 9)

    def keep(*a):
        made.append(factory(*a))
        return made[0]

    sink = MemorySink()
    with pytest.raises(Killed):
        await run_signal(Settings(state_dir=tmp_path / "p"), Counter(), sink, Heartbeat(None), keep, True)
    assert made[0].paused_ever and results(sink) == want


async def test_heartbeat_on_records_not_results(tmp_path):
    hb = Heartbeat(None)
    sink, _ = await run(FakeBroker({0: make_log(6)[0][:3]}), tmp_path, MemorySink([0]), hb=hb)
    assert not sink.sent and hb._active


async def test_commit_follows_snapshot(tmp_path):
    broker = FakeBroker(make_log())
    await run(broker, tmp_path, kill_after=50)
    merge = read_snapshot(snapshot_path(Settings(state_dir=tmp_path), Counter()), Counter())
    assert broker.committed == {p: o for p, (o, _) in merge.positions().items()}
