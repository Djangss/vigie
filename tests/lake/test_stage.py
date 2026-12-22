import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from pyarrow.fs import LocalFileSystem

from vigie.archive import Record, object_path, write_batch
from vigie.config import Settings, load_regions
from vigie.envelope import make_envelope
from vigie.lake.catalog import connect, ensure_namespaces
from vigie.lake.stage import ensure_tables, raw_glob, stage_hour, trailing_hours

REGIONS = load_regions(Path(__file__).parents[2] / "config/regions.yaml")
H = datetime(2026, 11, 20, 12, tzinfo=UTC)
TS = H + timedelta(minutes=30)


def ais(i, mt="PositionReport"):
    return {"MessageType": mt, "MetaData": {"MMSI": i, "latitude": 55.0, "longitude": 15.0, "time_utc": "2026-11-20 12:11:36.5 +0000 UTC"},
            "Message": {mt: {"Latitude": 55.0, "Longitude": 15.0, "Sog": 1.0, "Cog": 2.0, "TrueHeading": 3, "NavigationalStatus": 0}}}


def adsb(hex_, flags=None):
    a = {"hex": hex_, "lat": 55.0, "lon": 15.0, "seen_pos": 1.0}
    if flags is not None:
        a["dbFlags"] = flags
    return {"url": "https://x/v3/lat/1/lon/2/dist/250", "now": 1795209126000, "ac": a}


def put(root, topic, payloads, start=0, ts=TS):
    recs = [Record(topic, 0, start + i, b"k", make_envelope(topic, p, ts), ts) for i, p in enumerate(payloads)]
    write_batch(LocalFileSystem(), str(root), recs)


@pytest.fixture
def con(tmp_path):
    c = duckdb.connect(str(tmp_path / "t.db"))
    c.execute("SET TimeZone = 'UTC'; CREATE SCHEMA staged")
    ensure_tables(c, "staged", REGIONS)
    return c


def run(con, root, topic="raw.ais"):
    return stage_hour(con, topic, H, str(root), "staged", REGIONS)


def test_trailing_hours():
    got = trailing_hours(datetime(2026, 11, 20, 18, 20, tzinfo=UTC))
    assert got == [datetime(2026, 11, 20, h, tzinfo=UTC) for h in range(17, 11, -1)]


def test_raw_glob_matches_object_path():
    assert raw_glob("s3://b", "raw.ais", TS) == object_path("s3://b", "raw.ais", TS, "x").replace("x.parquet", "*.parquet")


def test_stage_idempotent(con, tmp_path):
    put(tmp_path, "raw.ais", [ais(i) for i in range(10)])
    assert run(con, tmp_path) == {"ais_position": 10, "ais_static": 0}
    assert run(con, tmp_path) == {"ais_position": 0, "ais_static": 0}
    assert con.execute("SELECT count(*) FROM staged.ais_position").fetchone()[0] == 10


def test_restage_inserts_only_new_offsets(con, tmp_path):
    put(tmp_path, "raw.ais", [ais(i) for i in range(10)])
    run(con, tmp_path)
    put(tmp_path, "raw.ais", [ais(i) for i in range(8, 15)], start=8)  # offsets 8, 9 already staged
    assert run(con, tmp_path)["ais_position"] == 5


def test_stage_empty_hour(con, tmp_path):
    assert run(con, tmp_path) == {"ais_position": 0, "ais_static": 0}
    assert con.execute("SELECT raw_unique, staged FROM staged.stage_log").fetchall() == [(0, 0)]


def test_stage_log_balances(con, tmp_path):
    put(tmp_path, "raw.adsb", [adsb("a1"), adsb("a2", 1), adsb("a3", 4), adsb("a4", 8), {"url": "u", "now": 1, "ac": {}}])
    assert run(con, tmp_path, "raw.adsb") == {"adsb_state": 2}
    r = con.execute("SELECT raw_unique, staged, excluded_privacy, skipped_type, ingest_hour FROM staged.stage_log").fetchone()
    assert r[:4] == (5, 2, 2, 1) and r[0] == r[1] + r[2] + r[3]
    assert r[4] == H


def test_antijoin_scoped_to_ingest_hour(con, tmp_path):
    prev = H - timedelta(hours=1)
    put(tmp_path, "raw.ais", [ais(i) for i in range(5)], ts=prev + timedelta(minutes=30))
    stage_hour(con, "raw.ais", prev, str(tmp_path), "staged", REGIONS)
    put(tmp_path, "raw.ais", [ais(i) for i in range(5)])  # same (partition, offset), hour H
    assert run(con, tmp_path)["ais_position"] == 5


def test_stage_log_balances_after_restage(con, tmp_path):
    put(tmp_path, "raw.adsb", [adsb("a1"), adsb("a2", 4)])
    run(con, tmp_path, "raw.adsb")
    put(tmp_path, "raw.adsb", [adsb("a3"), adsb("a4", 8), {"url": "u", "now": 1, "ac": {}}], start=2)
    run(con, tmp_path, "raw.adsb")
    r = con.execute("SELECT raw_unique, staged, excluded_privacy, skipped_type FROM staged.stage_log ORDER BY run_at DESC LIMIT 1").fetchone()
    assert r == (5, 2, 2, 1)
    assert con.execute("SELECT count(*) FROM staged.adsb_state WHERE ingest_hour = ?", [H]).fetchone()[0] == r[1]


def test_stage_log_balances_ais_two_tables(con, tmp_path):
    static = {"MessageType": "ShipStaticData", "MetaData": {"MMSI": 7, "time_utc": "2026-11-20 12:11:36.5 +0000 UTC"},
              "Message": {"ShipStaticData": {"Name": "A", "Type": 70}}}
    put(tmp_path, "raw.ais", [ais(1), ais(2), static, ais(3, "SomethingNew")])
    assert run(con, tmp_path) == {"ais_position": 2, "ais_static": 1}
    assert con.execute("SELECT raw_unique, staged, excluded_privacy, skipped_type FROM staged.stage_log").fetchone() == (4, 3, 0, 1)


def test_connect_requires_settings():
    with pytest.raises(ValueError, match="s3_lake_bucket"):
        connect(Settings())


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("VIGIE_IT"), reason="VIGIE_IT not set")
def test_stage_hour_live():
    s = Settings.from_env()
    con = connect(s)
    hour, schema = datetime(2026, 11, 19, 12, tzinfo=UTC), "lake.staged_it"
    ensure_namespaces(con)
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.staged_it")
    try:
        ensure_tables(con, schema, REGIONS)
        for topic in ("raw.ais", "raw.adsb", "raw.gdelt"):
            g = raw_glob(f"s3://{s.s3_bucket}", topic, hour)
            ins = stage_hour(con, topic, hour, f"s3://{s.s3_bucket}", schema, REGIONS)
            r = con.execute(f"SELECT raw_unique, staged, excluded_privacy, skipped_type FROM {schema}.stage_log WHERE topic = ? ", [topic]).fetchone()
            # independent check: per-object offset intervals, merged per partition
            iv = con.execute(f'SELECT partition, min("offset"), max("offset") FROM read_parquet(\'{g}\', filename = true) GROUP BY filename, partition ORDER BY 1, 2').fetchall()
            expected, last = 0, {}
            for p, lo, hi in iv:
                lo = max(lo, last.get(p, lo - 1) + 1)
                if hi >= lo:
                    expected += hi - lo + 1
                    last[p] = hi
            assert r[0] == r[1] + r[2] + r[3]
            assert r[0] == expected
            assert stage_hour(con, topic, hour, f"s3://{s.s3_bucket}", schema, REGIONS) == dict.fromkeys(ins, 0)
        shares = con.execute(f"SELECT count(name), count(call_sign), count(ship_type), count(imo) FROM {schema}.ais_static").fetchone()
        assert all(shares)  # Task 2 JSON paths hit real rows
    finally:
        for t in ("ais_position", "ais_static", "adsb_state", "gdelt_event", "stage_log"):
            con.execute(f"DROP TABLE IF EXISTS {schema}.{t}")
        con.execute("DROP SCHEMA IF EXISTS lake.staged_it")


def test_history_privacy_excluded(con, tmp_path):
    import gzip
    import json

    from ops.adsblol_history import convert, write_hours
    from vigie.lake.checks import reconciles

    traces = json.loads(gzip.open(Path(__file__).parents[1] / "fixtures/trace_full_sample.json.gz", "rt").read())
    rel, day = "v2026.11.17-planes-readsb-prod-0", datetime(2026, 11, 17, tzinfo=UTC)
    write_hours(convert(traces, rel, day, day + timedelta(hours=12), REGIONS), tmp_path, rel)
    stage_hour(con, "history.adsb", day, str(tmp_path), "staged", REGIONS)
    hexes = {r[0] for r in con.execute("SELECT hex FROM staged.adsb_history").fetchall()}
    ladd = next(t["icao"] for t in traces if t["dbFlags"] & 8)
    assert ladd not in hexes and hexes
    r = con.execute("SELECT raw_unique, staged, excluded_privacy, skipped_type FROM staged.stage_log WHERE topic = 'history.adsb'").fetchone()
    assert r[0] == r[1] + r[2] + r[3] and r[2] > 0
    assert reconciles(con, "history.adsb", day, schema="staged")
