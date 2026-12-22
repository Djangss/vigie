import json
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from pyarrow.fs import LocalFileSystem

from vigie.archive import Record, write_batch
from vigie.config import load_regions
from vigie.envelope import make_envelope
from vigie.lake.regions_sql import region_case
from vigie.lake.staging_sql import TABLES, excluded_sql, raw_unique_sql, select_sql

REGIONS = load_regions(Path(__file__).parents[2] / "config/regions.yaml")
TS = datetime(2026, 11, 20, 12, 30, tzinfo=UTC)


def raw(tmp_path, topic, payloads, dup_first=False):
    recs = [Record(topic, 0, i, b"k", make_envelope(topic, p, TS), TS) for i, p in enumerate(payloads)]
    if dup_first:
        recs.append(recs[0])
    write_batch(LocalFileSystem(), str(tmp_path), recs)
    return f"{tmp_path}/{topic}/**/*.parquet"


def run(sql):
    c = duckdb.connect()
    cur = c.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def staged(table, glob):
    return run(select_sql(table, glob, REGIONS))


def pos(mmsi=1, mt="PositionReport", lat=55.0, lon=15.0):
    return {"MessageType": mt, "MetaData": {"MMSI": mmsi, "latitude": lat, "longitude": lon,
            "time_utc": "2026-11-20 21:11:36.54977102 +0000 UTC"},
            "Message": {mt: {"UserID": mmsi, "Latitude": lat, "Longitude": lon, "Sog": 1.5, "Cog": 90.0,
                             "TrueHeading": 80, "NavigationalStatus": 0}}}


def ac(hex_, flags=None, **kw):
    a = {"hex": hex_, "flight": "ABC123 ", "r": "N1", "t": "B738", "lat": 55.0, "lon": 15.0,
         "alt_baro": 3000, "seen_pos": 1.5, "ownOp": "SECRET"}
    if flags is not None:
        a["dbFlags"] = flags
    a.update(kw)
    return {"url": "https://opendata.adsb.fi/api/v3/lat/55.0/lon/15.0/dist/250", "now": 1795209126000, "ac": a}


def test_region_case():
    sql = f"SELECT {region_case(REGIONS, '58.0', '20.0')}, {region_case(REGIONS, '0', '0')}"
    assert list(run(sql)[0].values()) == ["baltic", "outside"]


def test_ais_position_dedup(tmp_path):
    g = raw(tmp_path, "raw.ais", [pos(mmsi=42)], dup_first=True)
    rows = staged("ais_position", g)
    assert len(rows) == 1
    r = rows[0]
    assert (r["mmsi"], r["lat"], r["region"]) == (42, 55.0, "baltic")
    assert r["event_time"] == datetime(2026, 11, 20, 21, 11, 36, tzinfo=UTC)
    assert (r["src_partition"], r["src_offset"]) == (0, 0)


def test_ais_static_trims_and_nulls_imo(tmp_path):
    p = {"MessageType": "ShipStaticData", "MetaData": {"MMSI": 7, "time_utc": "2026-11-20 21:11:36.5 +0000 UTC"},
         "Message": {"ShipStaticData": {"ImoNumber": 0, "Name": "ANNA@@  ", "CallSign": "AB12@@@",
                                        "Type": 70, "Destination": "RIGA  ", "Dimension": {"A": 1, "B": 2, "C": 3, "D": 4}}}}
    r = staged("ais_static", raw(tmp_path, "raw.ais", [p]))[0]
    assert (r["name"], r["call_sign"], r["imo"], r["ship_type"], r["dim_d"]) == ("ANNA", "AB12", None, 70, 4)


def static_report(mmsi, part_b):
    return {"MessageType": "StaticDataReport", "MetaData": {"MMSI": mmsi, "time_utc": "2026-11-20 21:11:36.5 +0000 UTC"},
            "Message": {"StaticDataReport": {
                "PartNumber": part_b, "UserID": mmsi, "Valid": True,
                "ReportA": {"Name": "BOAT@@ " if not part_b else "", "Valid": not part_b},
                "ReportB": {"CallSign": "CS1@@" if part_b else "", "ShipType": 37 if part_b else 0, "Valid": part_b,
                            "Dimension": {"A": 5 if part_b else 0, "B": 0, "C": 0, "D": 0}}}}}


def test_ais_static_report_parts(tmp_path):
    g = raw(tmp_path, "raw.ais", [static_report(1, False), static_report(2, True)])
    a, b = sorted(staged("ais_static", g), key=lambda r: r["mmsi"])
    assert (a["name"], a["call_sign"], a["ship_type"], a["dim_a"]) == ("BOAT", None, None, None)
    assert (b["name"], b["call_sign"], b["ship_type"], b["dim_a"]) == (None, "CS1", 37, 5)


def test_adsb_nonnumeric_dbflags_fails_closed(tmp_path):
    g = raw(tmp_path, "raw.adsb", [ac("a", "x"), ac("b", 0)])
    assert [r["hex"] for r in staged("adsb_state", g)] == ["b"]
    assert run(excluded_sql("adsb_state", g)) == [{"excluded_privacy": 1, "skipped_type": 0}]


def test_ais_unknown_type_skipped(tmp_path):
    g = raw(tmp_path, "raw.ais", [{"MessageType": "AidsToNavigationReport", "MetaData": {}, "Message": {}}])
    assert staged("ais_position", g) == [] and staged("ais_static", g) == []
    assert run(excluded_sql("ais_position", g)) == [{"excluded_privacy": 0, "skipped_type": 1}]


def test_adsb_privacy_flags_excluded(tmp_path):
    g = raw(tmp_path, "raw.adsb", [ac("a", 8), ac("b", 4), ac("c", 9), ac("d", 1), ac("e")])
    rows = {r["hex"]: r for r in staged("adsb_state", g)}
    assert set(rows) == {"d", "e"}
    assert rows["d"]["military"] is True and rows["e"]["military"] is False
    assert run(excluded_sql("adsb_state", g)) == [{"excluded_privacy": 3, "skipped_type": 0}]
    assert rows["d"]["feed"] == "point" and rows["d"]["flight"] == "ABC123"
    assert rows["d"]["event_time"] == datetime.fromtimestamp(1795209126 - 1.5, UTC)


def test_adsb_mil_feed(tmp_path):
    p = ac("m", 1)
    p["url"] = "https://opendata.adsb.fi/api/v2/mil"
    assert staged("adsb_state", raw(tmp_path, "raw.adsb", [p]))[0]["feed"] == "mil"


def test_adsb_alt_baro_ground(tmp_path):
    r = staged("adsb_state", raw(tmp_path, "raw.adsb", [ac("g", alt_baro="ground")]))[0]
    assert r["alt_baro_ft"] is None and r["on_ground"] is True


def test_adsb_no_ownop_column(tmp_path):
    g = raw(tmp_path, "raw.adsb", [ac("a")])
    assert "ownop" not in {k.lower() for k in staged("adsb_state", g)[0]}


def test_gdelt_columns(tmp_path):
    row = [str(i) for i in range(61)]
    row[0], row[28], row[56], row[57], row[59], row[60] = "123", "04", "59.5", "24.7", "20261120120000", "http://x"
    r = staged("gdelt_event", raw(tmp_path, "raw.gdelt", [{"file": "f", "row": row}]))[0]
    assert (r["global_event_id"], r["event_root_code"], r["lat"], r["source_url"]) == (123, "04", 59.5, "http://x")
    assert r["event_time"] == datetime(2026, 11, 20, 12, 0, tzinfo=UTC) and r["region"] == "baltic"


def test_raw_unique_counts_distinct_offsets(tmp_path):
    g = raw(tmp_path, "raw.ais", [pos(1), pos(2)], dup_first=True)
    assert run(raw_unique_sql(g)) == [{"n": 2}]


@pytest.mark.parametrize("topic,payloads", [
    ("raw.ais", [pos(1), pos(2, "StandardClassBPositionReport"),
                 {"MessageType": "ShipStaticData", "MetaData": {"MMSI": 3}, "Message": {"ShipStaticData": {}}},
                 {"MessageType": "AidsToNavigationReport", "MetaData": {}, "Message": {}},
                 static_report(4, False), static_report(5, True)]),
    ("raw.adsb", [ac("a", 8), ac("b", 1), ac("c"), ac("z", "x"), {"url": "u", "now": None, "ac": None, "body": {}}]),
])
def test_balance(tmp_path, topic, payloads):
    g = raw(tmp_path, topic, payloads, dup_first=True)
    tabs = [t for t, tp in TABLES.items() if tp == topic]
    n = sum(len(staged(t, g)) for t in tabs)
    ex = run(excluded_sql(tabs[0], g))[0]
    assert n + ex["excluded_privacy"] + ex["skipped_type"] == run(raw_unique_sql(g))[0]["n"] == len(payloads)


def test_history_select_same_columns(tmp_path):
    g = raw(tmp_path, "raw.adsb", [ac("a")])
    h = raw(tmp_path / "h", "history.adsb", [ac("a")])
    assert list(staged("adsb_history", h)[0]) == list(staged("adsb_state", g)[0])
    assert TABLES["adsb_history"] == "history.adsb"


def test_history_ground_staged(tmp_path):
    p = ac("g", alt_baro="ground")
    p["url"] = "adsblol-history://v2026.11.17-planes-readsb-prod-0"
    r = staged("adsb_history", raw(tmp_path, "history.adsb", [p]))[0]
    assert r["alt_baro_ft"] is None and r["on_ground"] is True and r["feed"] == "point"
