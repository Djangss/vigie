import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from pyarrow.fs import LocalFileSystem

from vigie.archive import Record, write_batch
from vigie.envelope import make_envelope
from vigie.lake.checks import ais_schema_drift, minute_gaps, no_duplicate_offsets, reconciles, volume_ok
from vigie.lake.stage import LOG_COLS

H = datetime(2026, 11, 21, 21, tzinfo=UTC)


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("SET TimeZone = 'UTC'; CREATE SCHEMA staged")
    c.execute("CREATE TABLE staged.a (ingested_at TIMESTAMPTZ, ingest_hour TIMESTAMPTZ, src_partition INT, src_offset BIGINT)")
    c.execute("CREATE TABLE staged.b (ingested_at TIMESTAMPTZ, ingest_hour TIMESTAMPTZ, src_partition INT, src_offset BIGINT)")
    c.execute(f"CREATE TABLE staged.stage_log ({LOG_COLS})")
    return c


def fill(con, minutes, table="a", hour=H):
    for m in minutes:
        con.execute(f"INSERT INTO staged.{table} VALUES (?, ?, 0, ?)", [hour + timedelta(minutes=m, seconds=5), hour, m])


NOW = H + timedelta(hours=8)  # H is final: H + 6h <= NOW


def gaps(con, tables="staged.a", hour=H, now=NOW):
    return minute_gaps(con, tables, hour, topic="raw.ais", schema="staged", now=now)


def persisted(con):
    return con.execute("SELECT count(*) FROM staged.source_gap").fetchone()[0] if con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_name = 'source_gap'").fetchone() else 0


def test_minute_gaps_finds_drill_shape(con):
    fill(con, [*range(12), *range(21, 60)])
    assert gaps(con) == [(H + timedelta(minutes=12), H + timedelta(minutes=20))]
    assert con.execute("SELECT topic, gap_start, gap_end FROM staged.source_gap").fetchall() == [("raw.ais", H + timedelta(minutes=12), H + timedelta(minutes=20))]
    gaps(con)  # idempotent on (topic, gap_start)
    assert con.execute("SELECT count(*) FROM staged.source_gap").fetchone()[0] == 1


def test_minute_gaps_young_hour_reported_not_persisted(con):
    fill(con, [*range(12), *range(21, 60)])
    g = gaps(con, now=H + timedelta(hours=5, minutes=20))  # tick before the last re-stage of H
    assert g == [(H + timedelta(minutes=12), H + timedelta(minutes=20))]
    assert persisted(con) == 0


def test_minute_gaps_final_hour_persisted_once(con):
    fill(con, [*range(12), *range(21, 60)])
    gaps(con, now=H + timedelta(hours=6, minutes=20))  # the tick that stages H for the last time
    assert persisted(con) == 1
    gaps(con)
    assert persisted(con) == 1


def test_minute_gaps_persist_at_last_trailing_tick(con):
    from vigie.lake.stage import trailing_hours

    tick = H + timedelta(hours=6, minutes=20)
    assert trailing_hours(tick)[-1] == H  # this tick is the last re-stage of H, so it must persist
    fill(con, [*range(12), *range(21, 60)])
    gaps(con, now=tick)
    assert persisted(con) == 1


def test_minute_gaps_ignores_short_hole(con):
    fill(con, [*range(10), *range(14, 60)])  # 4 minutes
    assert gaps(con) == []


def test_minute_gaps_empty_hour(con):
    assert gaps(con) == [(H, H + timedelta(minutes=59))]


def test_minute_gaps_union_of_tables(con):
    fill(con, range(0, 30), "a")
    fill(con, range(30, 60), "b")
    assert gaps(con, ("staged.a", "staged.b")) == []


def log(con, topic, hour, raw, staged=None, excl=0, skipped=0):
    con.execute("INSERT INTO staged.stage_log VALUES (?, ?, ?, ?, ?, ?, now())", [topic, hour, raw, raw if staged is None else staged, excl, skipped])


@pytest.mark.parametrize("today,days,ok", [(24_000, 7, False), (26_000, 7, True), (1, 2, True)])
def test_volume_ok_thresholds(con, today, days, ok):
    for d in range(1, days + 1):
        log(con, "raw.adsb", H - timedelta(days=d), 50_000)
    log(con, "raw.adsb", H, today)
    assert volume_ok(con, "raw.adsb", H, schema="staged") is ok


def test_volume_ok_without_stage_log_row(con):
    assert volume_ok(con, "raw.adsb", H, schema="staged") is True


def test_reconciles_detects_missing_rows(con):
    fill(con, range(9), "a")
    log(con, "raw.ais", H, 10)  # says 10 staged, table holds 9
    assert reconciles(con, "raw.ais", H, schema="staged", tables=["a"]) is False
    fill(con, [9], "a")
    log(con, "raw.ais", H, 10)  # latest row wins
    assert reconciles(con, "raw.ais", H, schema="staged", tables=["a"]) is True


def test_reconciles_detects_unbalanced_log(con):
    fill(con, range(9), "a")
    log(con, "raw.ais", H, 10, staged=9)
    assert reconciles(con, "raw.ais", H, schema="staged", tables=["a"]) is False


def test_no_duplicate_offsets(con):
    fill(con, range(5))
    assert no_duplicate_offsets(con, "staged.a", H) is True
    fill(con, [3])
    assert no_duplicate_offsets(con, "staged.a", H) is False


def put(root, payloads):
    ts = H + timedelta(minutes=30)
    recs = [Record("raw.ais", 0, i, b"k", make_envelope("raw.ais", p, ts), ts) for i, p in enumerate(payloads)]
    write_batch(LocalFileSystem(), str(root), recs)


def test_schema_drift_new_key_and_type(con, tmp_path):
    base = {"PositionReport": ["Cog", "Sog"]}
    pr = {"MessageType": "PositionReport", "Message": {"PositionReport": {"Cog": 1, "Sog": 2, "Brand": 3}}}
    nt = {"MessageType": "Weather", "Message": {"Weather": {"Temp": 1}}}
    ok = {"MessageType": "PositionReport", "Message": {"PositionReport": {"Cog": 1}}}
    put(tmp_path, [pr, nt, ok])
    assert ais_schema_drift(con, H, base, str(tmp_path)) == {"PositionReport": ["Brand"], "Weather": ["Temp"]}
    assert ais_schema_drift(con, H, {**base, "Weather": ["Temp"]}, str(tmp_path)) == {"PositionReport": ["Brand"]}


def test_schema_drift_empty_hour(con, tmp_path):
    assert ais_schema_drift(con, H, {}, str(tmp_path)) == {}


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("VIGIE_IT"), reason="VIGIE_IT not set")
def test_source_gap_live_iceberg():
    """Run on the node in the lake container (see tests/lake/test_catalog.py header): -k source_gap_live."""
    from vigie.config import Settings
    from vigie.lake.catalog import connect

    con = connect(Settings.from_env())
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.checks_it")
    try:
        con.execute("DROP TABLE IF EXISTS lake.checks_it.source_gap")
        # empty hour: one gap HH:00-HH:59; the second call must not add a row
        con.execute("CREATE TABLE lake.checks_it.t (ingested_at TIMESTAMPTZ)")
        r1 = minute_gaps(con, "lake.checks_it.t", H, topic="raw.ais", schema="lake.checks_it", now=NOW)
        r2 = minute_gaps(con, "lake.checks_it.t", H, topic="raw.ais", schema="lake.checks_it", now=NOW)
        assert r1 == r2 == [(H, H + timedelta(minutes=59))]
        assert con.execute("SELECT count(*) FROM lake.checks_it.source_gap").fetchone()[0] == 1
    finally:
        for t in ("source_gap", "t"):
            con.execute(f"DROP TABLE IF EXISTS lake.checks_it.{t}")
        con.execute("DROP SCHEMA IF EXISTS lake.checks_it")
