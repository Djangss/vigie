import json
import random
from datetime import timedelta
from pathlib import Path

import pytest
from pyarrow.fs import LocalFileSystem

from tests.fakes import FakeBroker, Killed, MemorySink
from tests.signals.test_jamming import REGIONS, T0, env
from vigie.archive import to_record, write_batch
from vigie.config import Settings
from vigie.heartbeat import Heartbeat
from vigie.signals import engine
from vigie.signals.engine import SnapshotError, run_signal
from vigie.signals.jamming import Jamming
from vigie.signals.recompute import recompute

FS = LocalFileSystem()
HANDOVER = T0 + timedelta(hours=3)


def make_log(hours=5, seed=3):
    r, log = random.Random(seed), {0: [], 1: [], 2: []}
    for i in range(hours * 360):
        log[(p := r.randrange(3))].append((len(log[p]), env(f"h{i % 8}", 10 * i, nac=0 if r.random() < 0.3 else 9), 0))
    log[1].append((len(log[1]), b"not json", int((T0 + timedelta(hours=hours)).timestamp() * 1000)))
    return log


def archive(root, log, size=70, skip=lambda r: False):
    recs = [r for p, rows in log.items() for o, v, ts in rows if not skip(r := to_record("raw.adsb", p, o, None, v, ts))]
    recs.sort(key=lambda r: (r.ingested_at, r.partition, r.offset))
    batches = [recs[i:i + size] for i in range(0, len(recs), size)]
    for b in [*batches, batches[1]]:  # one batch written twice, as after a failed commit
        write_batch(FS, str(root), b)


def results(sink):
    return [(k, json.loads(v)["payload"]) for _, k, v in sink.sent]


async def live(tmp, log, sink=None, fresh=True):
    sink = sink or MemorySink()
    with pytest.raises(Killed):
        await run_signal(Settings(state_dir=tmp), Jamming(REGIONS), sink, Heartbeat(None), FakeBroker(log).consumer(chunks=lambda: 50), fresh)
    return results(sink)


async def rerun(tmp, root, end, sink):
    return await recompute(Settings(state_dir=tmp, s3_bucket=str(root)), FS, Jamming(REGIONS), sink, [0, 1, 2], end)


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(engine, "SNAPSHOT_S", 0)


async def test_recompute_equals_live(tmp_path):
    log, sink = make_log(), MemorySink()
    want = await live(tmp_path / "live", log)
    archive(tmp_path / "raw", log)
    counts = await rerun(tmp_path / "re", tmp_path / "raw", T0 + timedelta(hours=9), sink)
    assert len(want) >= 4 and results(sink) == want
    assert counts == {"records": sum(map(len, log.values())), "results": len(want)}


async def test_live_resumes_after_recompute(tmp_path):
    log, sink = make_log(), MemorySink()
    archive(tmp_path / "raw", log)  # already holds hours after the hand-over: they are left to the live service
    await rerun(tmp_path / "s", tmp_path / "raw", HANDOVER, sink)
    n = len(sink.sent)
    assert 0 < n < len(await live(tmp_path / "live", log))
    assert await live(tmp_path / "s", log, sink, fresh=False) == await live(tmp_path / "live2", log)


async def test_missing_archive_records_fail(tmp_path):
    log = make_log()
    archive(tmp_path / "raw", log, skip=lambda r: r.partition == 1 and r.offset == 40)
    with pytest.raises(SnapshotError, match="offsets 40 to 40"):
        await rerun(tmp_path / "s", tmp_path / "raw", HANDOVER, MemorySink())
    assert not list(Path(tmp_path).glob("s/*"))


async def test_missing_first_records_fail(tmp_path):
    archive(tmp_path / "raw", make_log(), skip=lambda r: r.partition == 1 and r.offset < 40)
    with pytest.raises(SnapshotError, match="offsets 0 to 39"):
        await rerun(tmp_path / "s", tmp_path / "raw", HANDOVER, MemorySink())


async def test_empty_archive_fails(tmp_path):
    (tmp_path / "raw/raw.adsb").mkdir(parents=True)
    with pytest.raises(SnapshotError, match="no raw.adsb objects"):
        await rerun(tmp_path / "s", tmp_path / "raw", HANDOVER, MemorySink())
