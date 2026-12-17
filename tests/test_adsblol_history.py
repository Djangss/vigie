import gzip
import io
import json
import tarfile
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ops.adsblol_history import convert, downsample, iter_points, iter_traces, keep, release_day, write_hours
from vigie.archive import SCHEMA
from vigie.config import load_regions

FIX = Path(__file__).parent / "fixtures/trace_full_sample.json.gz"
REGIONS = load_regions(Path(__file__).parents[1] / "config/regions.yaml")
R16, R17 = "v2026.11.16-planes-readsb-prod-0", "v2026.11.17-planes-readsb-prod-0"
D17 = datetime(2026, 11, 17, tzinfo=UTC)
END = datetime(2026, 11, 17, 12, tzinfo=UTC)


@pytest.fixture
def traces():
    return json.loads(gzip.open(FIX, "rt").read())


def pts(trace, release=R17):
    return list(iter_points(trace, release))


def test_details_carried_forward(traces):
    p = pts(traces[0])
    assert p[1]["ac"]["flight"] == "EJA210  " and p[1]["ac"]["squawk"] == "7327"  # point 2 has null details
    assert p[1]["url"] == f"adsblol-history://{R17}" and p[0]["now"] == 1794873600500


def test_details_null_at_trace_start():
    # real traces often open with null details: fields stay None until the first details object
    t = {"icao": "4007f1", "timestamp": 1794873600.0, "trace": [
        [0, 55.0, 15.0, 30000, 1, 1, 0, 0, None, "adsb_icao", 30500, 0, None, None],
        [10, 55.0, 15.0, 30000, 1, 1, 0, 0, {"flight": "SAS1  "}, "adsb_icao", 30500, 0, None, None]]}
    p = pts(t)
    assert p[0]["ac"]["flight"] is None and p[0]["ac"]["squawk"] is None
    assert p[1]["ac"]["flight"] == "SAS1  "


def test_geometric_alt_flag():
    # flags & 8: p[3] is geometric altitude, never put in alt_baro; "ground" stays
    t = {"icao": "4007f1", "timestamp": 1794873600.0, "trace": [
        [0, 55.0, 15.0, 31000, 1, 1, 8, 0, None, "adsb_icao", None, 0, None, None],
        [10, 55.0, 15.0, 31000, 1, 1, 12, 0, None, "adsb_icao", 31100, 0, None, None],
        [20, 55.0, 15.0, "ground", 1, 1, 8, 0, None, "adsb_icao", None, 0, None, None],
        [30, 55.0, 15.0, 30000, 1, 1, 4, 0, None, "adsb_icao", 30500, 0, None, None]]}
    ac = [p["ac"] for p in pts(t)]
    assert [a["alt_baro"] for a in ac] == [None, None, "ground", 30000]
    assert [a["alt_geom"] for a in ac] == [31000, 31100, None, 30500]


def test_corrupt_member_skipped(traces, tmp_path):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, data in [("traces/dc/trace_full_c080dc.json", gzip.compress(json.dumps(traces[0]).encode())[:40]),
                           ("traces/f1/trace_full_a1baf1.json", gzip.compress(json.dumps(traces[1]).encode()))]:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    raw = buf.getvalue()
    (tmp_path / "x.tar.aa").write_bytes(raw[:4096])
    (tmp_path / "x.tar.ab").write_bytes(raw[4096:])
    bad = []
    out = list(iter_traces(str(tmp_path / "x.tar.*"), bad))
    assert [t["icao"] for t in out] == [traces[1]["icao"]] and bad == ["traces/dc/trace_full_c080dc.json"]


def test_ground_altitude_kept(traces):
    assert pts(traces[0])[2]["ac"]["alt_baro"] == "ground"


def test_keep_circle_and_mil(traces):
    p = pts(traces[0])
    assert keep(p[0], REGIONS) and not keep(p[4], REGIONS)  # last point is over Spain
    far = {"icao": "ae1234", "dbFlags": 1, "timestamp": 1794873600.0, "trace": [[0, 40.0, -3.0, 30000, 1, 1, 4, 0, None, "x", 0]]}
    m = pts(far)[0]
    assert keep(m, REGIONS) and m["url"].endswith("/v2/mil")
    assert not pts(traces[0])[0]["url"].endswith("/v2/mil")


def test_downsample_60s(traces):
    # dt 0.5 and 30 share bucket 0; "ground" at 65 and 100 share bucket 1; the far point is bucket 50
    assert [p["now"] for p in downsample(pts(traces[0]))] == [1794873600500, 1794873665000, 1794876600000]


def test_offsets_deterministic(traces, tmp_path):
    a = write_hours(convert(traces, R17, D17, END, REGIONS), tmp_path / "a", R17)
    b = write_hours(convert(traces, R17, D17, END, REGIONS), tmp_path / "b", R17)
    ra, rb = pq.read_table(a[0]), pq.read_table(b[0])
    assert ra.schema == SCHEMA and ra.equals(rb)
    assert a[0].relative_to(tmp_path / "a") == Path(f"history.adsb/dt=2026-11-17/hour=00/adsblol-{R17}.parquet")


def test_no_ownop(traces, tmp_path):
    assert "ownOp" in traces[0]
    (path,) = write_hours(convert(traces, R17, D17, END, REGIONS), tmp_path, R17)
    assert "ownOp" not in "".join(pq.read_table(path)["value"].to_pylist())


def test_window_half_open(traces):
    t0 = 1794873600  # point at +30s is 00:00:30
    end = datetime.fromtimestamp(t0 + 30, UTC)
    out = list(convert(traces[:1], R17, D17, end, REGIONS))
    assert [p["now"] for p in out] == [1794873600500]  # point at exactly --end excluded


def test_two_releases_no_offset_overlap(tmp_path):
    def tr(ts):  # one aircraft pointing across midnight: 23:59:00 on the 16th .. 00:01:00 on the 17th
        return [{"icao": "4007f1", "dbFlags": 0, "timestamp": ts, "trace": [[0, 55.0, 15.0, 1, 1, 1, 4, 0, None, "x", 0], [120, 55.0, 15.0, 1, 1, 1, 4, 0, None, "x", 0]]}]

    start, end = datetime(2026, 11, 16, 23, tzinfo=UTC), END
    t16 = 1794873600 - 60
    p16 = write_hours(convert(tr(t16), R16, start, end, REGIONS), tmp_path, R16)
    p17 = write_hours(convert(tr(t16), R17, start, end, REGIONS), tmp_path, R17)
    r16 = pq.read_table(p16[0]).to_pylist()
    r17 = pq.read_table(p17[0]).to_pylist()
    assert [r["partition"] for r in r16 + r17] == [20261116, 20261117]
    assert {(r["partition"], r["offset"]) for r in r16}.isdisjoint({(r["partition"], r["offset"]) for r in r17})
    assert release_day(R17) == D17
