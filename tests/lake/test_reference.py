from datetime import date

import duckdb
import pytest
from pyarrow.fs import LocalFileSystem

from vigie.lake.reference import load_snapshot, parse_fred, parse_opensanctions, put_once

D = date(2026, 11, 21)
HDR = '"type","caption","imo","risk","countries","flag","mmsi","id","url","datasets","aliases"\n'


def test_put_once_refuses_existing(tmp_path):
    fs, p = LocalFileSystem(), str(tmp_path / "a.csv")
    assert put_once(fs, p, b"one") is True
    assert put_once(fs, p, b"two") is False
    assert (tmp_path / "a.csv").read_bytes() == b"one"


def test_opensanctions_ids_parsed():
    txt = HDR + ('"VESSEL","X","IMO9427366","r","pa","pa","273111111;273222222","id1","u1","d",""\n'
                 '"VESSEL","Y","","r","pa","pa","","id2","u2","d",""\n')
    rows = parse_opensanctions(txt, D)
    assert [(r["entity_id"], r["imo"], r["mmsi"]) for r in rows] == [
        ("id1", 9427366, 273111111), ("id1", 9427366, 273222222), ("id2", None, None)]


def test_opensanctions_multi_imo_split():
    txt = HDR + '"VESSEL","X","IMO9123456;IMO9234567","r","pa","pa","273111111","id1","u1","d",""\n'
    assert [r["imo"] for r in parse_opensanctions(txt, D)] == [9123456, 9234567]


def test_fred_missing_value_skipped():
    txt = "observation_date,DCOILBRENTEU\n1987-06-15,\n1987-06-16,.\n2026-11-16,92.90\n"
    assert parse_fred(txt, "DCOILBRENTEU") == [{"series_id": "DCOILBRENTEU", "obs_date": date(2026, 11, 16), "value": 92.9}]


def test_reference_rerun_same_day(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path}/c.db' AS lake; CREATE SCHEMA lake.reference")
    rows = parse_fred("observation_date,S\n2026-11-16,1.5\n2026-11-17,2.5\n", "S")
    assert load_snapshot(con, "price_series", rows, D) == 2
    assert load_snapshot(con, "price_series", rows, D) == 0
    assert load_snapshot(con, "price_series", rows, date(2026, 11, 22)) == 2
    assert con.execute("SELECT count(*) FROM lake.reference.price_series").fetchone() == (4,)


def test_upload_history_write_once(tmp_path):
    from vigie.lake.upload_history import upload

    f = tmp_path / "in/history.adsb/dt=2026-11-17/hour=00/adsblol-r.parquet"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"pq")
    (tmp_path / "in/raw.adsb").mkdir()
    (tmp_path / "in/raw.adsb/x.parquet").write_bytes(b"live")  # outside the prefix: never uploaded
    bucket = tmp_path / "bucket"
    (bucket / "history.adsb/dt=2026-11-17/hour=00").mkdir(parents=True)  # local fs needs parents; S3 has none
    assert upload(LocalFileSystem(), tmp_path / "in", str(bucket)) == {"uploaded": 1, "already present": 0}
    assert upload(LocalFileSystem(), tmp_path / "in", str(bucket)) == {"uploaded": 0, "already present": 1}
    assert (bucket / "history.adsb/dt=2026-11-17/hour=00/adsblol-r.parquet").read_bytes() == b"pq"
    assert not (bucket / "raw.adsb").exists()
