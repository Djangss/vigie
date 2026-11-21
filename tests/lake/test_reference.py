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
