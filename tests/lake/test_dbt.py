"""dbt modeled layer against a local DuckDB file standing in for lake.staged (target `local`, no network)."""

import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("dbt")

from ops.regions_seed import seed_csv  # noqa: E402
from ops.wpi_seed import seed_csv as wpi_csv  # noqa: E402
from vigie.config import load_regions  # noqa: E402
from vigie.lake.stage import ensure_tables  # noqa: E402

ROOT = Path(__file__).parents[2]
DBT = ROOT / "dbt"
T0 = datetime(2026, 11, 20, 12, tzinfo=UTC)

COLUMNS = {
    "dim_vessel": "vessel_sk mmsi imo name call_sign ship_type dim_a dim_b dim_c dim_d valid_from valid_to is_current",
    "dim_aircraft": "aircraft_sk hex registration type_code description military valid_from valid_to is_current",
    "fct_vessel_position": "mmsi event_time lat lon sog cog true_heading nav_status region ingest_hour",
    "fct_aircraft_state": "hex event_time feed lat lon alt_baro_ft on_ground gs track squawk nic nac_p sil gva gps_ok_before region ingest_hour source",
    "fct_gdelt_event": "global_event_id event_time event_code event_root_code quad_class goldstein num_mentions avg_tone actor1_country actor2_country lat lon region source_url",
    "dim_sanctioned_vessel": "imo mmsi caption flag entity_type risk datasets is_sanctioned snapshot_date",
    "fct_price": "series_id obs_date value",
    "fct_gps_jamming": "hour cell region n_aircraft n_bad n_lost_gps minutes_heard partial score level rules_version",
    "fct_ais_gap": "mmsi gap_start gap_end status duration_min region start_lat start_lon start_sog start_cog end_lat end_lon end_region distance_nm implied_speed_kn end_uncertain confidence reason habitual_rate n_neighbours n_co_silent rules_version",
    "fct_loitering": "mmsi start_time end_time status duration_min region ship_type lat lon box_km mean_sog n_fixes wpi_number port_km end_uncertain confidence reason vessel_days_heard rules_version",
    "fct_rendezvous": "mmsi_1 mmsi_2 start_time end_time status duration_min region ship_type_1 ship_type_2 lat lon box_km min_distance_m mean_distance_m hours_since_moving n_fixes wpi_number port_km end_uncertain confidence reason vessel_days_heard rules_version",
    "fct_military_activity": "hour region n_aircraft minutes_heard partial rules_version",
    "dim_port": "wpi_number port_name country_code lat lon harbor_size harbor_type region",
    "dim_region": "region ais lat_min lon_min lat_max lon_max",
}


REGIONS = [r.name for r in load_regions(ROOT / "config/regions.yaml")]


def t(minutes: int) -> datetime:
    return T0 + timedelta(minutes=minutes)


def _rows(con, table: str, rows: list[dict]) -> None:
    for i, r in enumerate(rows):
        r = {"ingest_hour": T0, "ingested_at": r.get("event_time", T0), "src_partition": 0, "src_offset": i, "region": "baltic", **r}
        con.execute(f"INSERT INTO staged.{table} ({', '.join(r)}) VALUES ({', '.join('?' for _ in r)})", list(r.values()))


SHIP = {"imo": 9000001, "call_sign": "CALL1", "ship_type": 70, "dim_a": 100, "dim_b": 20, "dim_c": 10, "dim_d": 10}


def make_source(path: Path) -> None:
    con = duckdb.connect(str(path))
    con.execute("SET TimeZone = 'UTC'; CREATE SCHEMA staged")
    ensure_tables(con, schema="staged", regions=load_regions(ROOT / "config/regions.yaml"))
    _rows(con, "ais_static", [
        # MMSI 1: name A, A, B -> 2 versions
        {"mmsi": 1, "event_time": t(0), "name": "ALPHA", "destination": "RIGA", **SHIP},
        {"mmsi": 1, "event_time": t(10), "name": "ALPHA", "destination": "RIGA", **SHIP},
        {"mmsi": 1, "event_time": t(20), "name": "BRAVO", "destination": "RIGA", **SHIP},
        # MMSI 2: only destination and draught change -> 1 version
        {"mmsi": 2, "event_time": t(0), "name": "CHARLIE", "destination": "KIEL", "draught": 5.0, **SHIP},
        {"mmsi": 2, "event_time": t(10), "name": "CHARLIE", "destination": "GDANSK", "draught": 7.5, **SHIP},
        # MMSI 3: Class B StaticDataReport part A (name) / part B (call sign, type) alternating -> 1 version
        {"mmsi": 3, "event_time": t(0), "name": "DELTA"},
        {"mmsi": 3, "event_time": t(1), "call_sign": "CALL3", "ship_type": 37},
        {"mmsi": 3, "event_time": t(2), "name": "DELTA"},
        {"mmsi": 3, "event_time": t(3), "call_sign": "CALL3", "ship_type": 37},
        # MMSI 4: no identity at all -> no version; NULL event_time row dropped
        {"mmsi": 4, "event_time": t(0), "destination": "OSLO"},
        {"mmsi": 1, "event_time": None, "name": "ZULU"},
    ])
    _rows(con, "ais_position", [
        {"mmsi": 1, "event_time": t(0), "lat": 55.0, "lon": 15.0, "sog": 10.0},
        {"mmsi": 1, "event_time": t(0), "lat": 55.0, "lon": 15.0, "sog": 10.0},  # same report from a re-read
        {"mmsi": 1, "event_time": t(1), "lat": 55.1, "lon": 15.1, "sog": 10.0},
    ])
    ac = {"registration": "SE-ABC", "type_code": "A320", "description": "AIRBUS A-320", "military": False}
    _rows(con, "adsb_state", [
        # same state from two overlapping point circles and the mil feed -> one fact row
        {"hex": "abc123", "event_time": t(0), "feed": "point", "flight": "SAS1", "lat": 55.0, "lon": 15.0, **ac},
        {"hex": "abc123", "event_time": t(0), "feed": "point", "flight": "SAS1", "lat": 55.0, "lon": 15.0, **ac},
        {"hex": "abc123", "event_time": t(0), "feed": "mil", "flight": "SAS1", "lat": 55.0, "lon": 15.0, **ac},
        # only flight changes -> still 1 version
        {"hex": "abc123", "event_time": t(2), "feed": "point", "flight": "SAS2", "lat": 55.2, "lon": 15.2, **ac},
        # re-registration -> 2nd version
        {"hex": "abc123", "event_time": t(4), "feed": "point", "flight": "SAS2", "lat": 55.3, "lon": 15.3, **{**ac, "registration": "SE-XYZ"}},
        # no identity: military false and nothing else -> ignored
        {"hex": "def456", "event_time": t(0), "feed": "point", "military": False, "lat": 55.0, "lon": 15.0},
    ])
    # gap window (seed adsb_history_window): history replaces live inside it, live is kept outside it
    w = datetime(2026, 11, 17, 0, 10, tzinfo=UTC)
    wh = w.replace(minute=0)
    _rows(con, "adsb_state", [{"hex": "live01", "event_time": w, "ingest_hour": wh, "feed": "point", "lat": 55.0, "lon": 15.0, **ac}])
    _rows(con, "adsb_history", [
        {"hex": "hist01", "event_time": w, "ingest_hour": wh, "feed": "point", "lat": 55.0, "lon": 15.0, **ac},
        {"hex": "hist02", "event_time": t(0), "feed": "point", "lat": 55.0, "lon": 15.0, **ac},
    ])
    _rows(con, "gdelt_event", [
        {"global_event_id": 10, "event_time": t(0), "event_code": "190", "lat": 55.0, "lon": 15.0},
        {"global_event_id": 10, "event_time": t(0), "event_code": "190", "lat": 55.0, "lon": 15.0},  # republished
        {"global_event_id": 11, "event_time": t(15), "event_code": "042", "lat": 55.0, "lon": 15.0},
    ])
    jam = {"hour": T0, "region": "baltic", "n_lost_gps": 0, "minutes_heard": 60, "rules_version": 1}
    _rows(con, "signal_gps_jamming", [
        {"cell": "under10", "n_aircraft": 100, "n_bad": 10, **jam},
        {"cell": "at10", "n_aircraft": 100, "n_bad": 11, **jam},
        {"cell": "at25", "n_aircraft": 100, "n_bad": 26, **jam},
        {"cell": "one_bad", "n_aircraft": 5, "n_bad": 1, **jam},
        {"cell": "few", "n_aircraft": 4, "n_bad": 4, **jam, "n_lost_gps": 3},
        {"cell": "none", "n_aircraft": 0, "n_bad": 0, **jam, "n_lost_gps": 5, "minutes_heard": 55},
        {"cell": "at10", "n_aircraft": 100, "n_bad": 11, **jam},  # sent twice around a restart
        {"cell": "redone", "n_aircraft": 6, "n_bad": 0, **jam},
        {"cell": "redone", "n_aircraft": 9, "n_bad": 0, **jam, "ingested_at": t(60)},  # a recompute replaces it
        {"cell": "at10", "n_aircraft": 7, "n_bad": 7, **jam, "rules_version": 0},  # older rules: not shown
    ])
    gap = {"start_lat": 55.0, "start_lon": 15.0, "start_sog": 11.0, "start_cog": 90.0, "confidence": "high", "reason": "coverage_good",
           "habitual_rate": 0.01, "n_neighbours": 9, "n_co_silent": 0, "end_uncertain": False, "rules_version": 1}
    end = {"gap_end": t(150), "end_lat": 55.5, "end_lon": 15.0, "end_region": "baltic", "distance_nm": 30.0, "implied_speed_kn": 12.0}
    _rows(con, "signal_ais_gap", [
        {"mmsi": 1, "event": "closed", "gap_start": t(0), **gap, **end, "ingested_at": t(151)},
        {"mmsi": 1, "event": "opened", "gap_start": t(0), **gap, "ingested_at": t(400)},  # sent again later by a recompute
        {"mmsi": 1, "event": "closed", "gap_start": t(0), **gap, **end, "ingested_at": t(150)},  # sent twice around a restart
        {"mmsi": 1, "event": "opened", "gap_start": t(300), **gap, "ingested_at": t(420)},
        {"mmsi": 3, "event": "closed", "gap_start": t(0), **gap, **end, "gap_end": t(119), "ingested_at": t(121)},  # its last fix arrived late
        {"mmsi": 2, "event": "opened", "gap_start": t(0), **gap, "ingested_at": t(120)},
        {"mmsi": 2, "event": "expired", "gap_start": t(0), **gap, "ingested_at": t(7 * 1440)},
        {"mmsi": 3, "event": "opened", "gap_start": t(0), **gap, "rules_version": 0, "ingested_at": t(120)},  # older rules: not shown
    ])
    seen = {"lat": 55.0, "lon": 15.0, "box_km": 3.0, "n_fixes": 90, "wpi_number": 1, "port_km": 40.0, "confidence": "normal",
            "vessel_days_heard": 50, "end_uncertain": False, "rules_version": 1, "start_time": t(0)}
    _rows(con, "signal_loitering", [
        {"mmsi": 1, "event": "closed", **seen, "end_time": t(480), "port_km": 9.0, "ingested_at": t(481)},
        {"mmsi": 1, "event": "opened", **seen, "ingested_at": t(900)},  # sent again later by a recompute
        {"mmsi": 2, "event": "opened", **seen, "ingested_at": t(360)},
        {"mmsi": 3, "event": "opened", **seen, "rules_version": 0, "ingested_at": t(360)},  # older rules: not shown
    ])
    pair = {"mmsi_1": 1, "mmsi_2": 2, "min_distance_m": 40, "mean_distance_m": 60, **seen}
    _rows(con, "signal_rendezvous", [
        {"event": "closed", **pair, "end_time": t(180), "ingested_at": t(181)},
        {"event": "opened", **pair, "ingested_at": t(900)},
        {"event": "opened", **pair, "mmsi_2": 3, "ingested_at": t(120)},
        {"event": "opened", **pair, "mmsi_2": 4, "rules_version": 0, "ingested_at": t(120)},
    ])
    _rows(con, "signal_military_air", [
        *({"hour": T0, "region": r, "n_aircraft": 2, "minutes_heard": 60, "rules_version": 1} for r in REGIONS),
        {"hour": T0, "region": "baltic", "n_aircraft": 5, "minutes_heard": 55, "rules_version": 1, "ingested_at": t(60)},  # recomputed
        {"hour": T0, "region": "baltic", "n_aircraft": 9, "minutes_heard": 60, "rules_version": 0, "ingested_at": t(90)},
    ])
    con.execute("CREATE SCHEMA reference")
    con.execute("CREATE TABLE reference.sanctioned_vessel (snapshot_date DATE, entity_id VARCHAR, entity_type VARCHAR, caption VARCHAR,"
                " imo BIGINT, mmsi BIGINT, flag VARCHAR, countries VARCHAR, risk VARCHAR, datasets VARCHAR, url VARCHAR)")
    con.execute("""INSERT INTO reference.sanctioned_vessel VALUES
        ('2026-11-19', 'e1', 'VESSEL', 'OLD', 9000001, 111, 'pa', NULL, 'sanction', 'x', NULL),
        ('2026-11-20', 'e1', 'VESSEL', 'NEW', 9000001, 111, 'pa', NULL, 'sanction', 'x', NULL),
        ('2026-11-20', 'e2', 'VESSEL', 'NOID', NULL, NULL, 'pa', NULL, 'sanction', 'x', NULL),
        ('2026-11-20', 'e3', 'ORGANIZATION', 'ACME', 9000009, NULL, 'pa', NULL, 'sanction', 'x', NULL),
        ('2026-11-20', 'e4', 'VESSEL', 'DETAINED', 9000004, 444, 'pa', NULL, 'mare.detained;reg.warn', 'x', NULL),
        ('2026-11-20', 'e5', 'VESSEL', 'EMPTYRISK', 9000005, 555, 'pa', NULL, '', 'x', NULL),
        ('2026-11-20', 'e6', 'VESSEL', 'SANCTIONED', 9000006, 666, 'pa', NULL, 'mare.shadow;sanction', 'x', NULL)""")
    con.execute("CREATE TABLE reference.price_series (snapshot_date DATE, series_id VARCHAR, obs_date DATE, value DOUBLE)")
    con.execute("""INSERT INTO reference.price_series VALUES
        ('2026-11-19', 'S', '2026-11-18', 1.0),
        ('2026-11-20', 'S', '2026-11-18', 2.0), ('2026-11-20', 'S', '2026-11-19', 3.0)""")
    con.close()


def env_for(tmp: Path) -> dict[str, str]:
    return {**os.environ, "DBT_TARGET": "local", "DBT_SOURCE_PATH": str(tmp / "src.duckdb"),
            "DBT_BUILD_PATH": str(tmp / ".build" / "modeled.duckdb"), "DBT_TARGET_PATH": str(tmp / "target"),
            "DBT_LOG_PATH": str(tmp / "logs"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}


def dbt(tmp: Path, *args: str) -> subprocess.CompletedProcess:
    exe = Path(sys.executable).parent / "dbt"
    return subprocess.run([str(exe), *args, "--project-dir", str(DBT), "--profiles-dir", str(DBT)],
                          env=env_for(tmp), capture_output=True, text=True)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("dbt")
    make_source(tmp / "src.duckdb")
    (tmp / ".build").mkdir()
    r = dbt(tmp, "build")
    assert r.returncode == 0, r.stdout[-4000:]
    return tmp, r


@pytest.fixture(scope="module")
def db(built):
    con = duckdb.connect(str(built[0] / ".build" / "modeled.duckdb"), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    yield con
    con.close()


def test_build_runs_tests(built):
    out = built[1].stdout
    assert "scd2_no_overlap" in out and "unique_dim_vessel_vessel_sk" in out


def test_interfaces(db):
    for model, cols in COLUMNS.items():
        got = [r[0] for r in db.execute(f"DESCRIBE {model}").fetchall()]
        assert got == cols.split(), model


def test_dim_vessel_scd2(db):
    rows = db.execute("SELECT name, valid_from, valid_to, is_current FROM dim_vessel WHERE mmsi = 1 ORDER BY valid_from").fetchall()
    assert rows == [("ALPHA", t(0), t(20), False), ("BRAVO", t(20), None, True)]


def test_dim_vessel_sk(db):
    sk = db.execute("SELECT vessel_sk FROM dim_vessel WHERE mmsi = 1 AND name = 'ALPHA'").fetchone()[0]
    assert sk == db.execute("SELECT md5('1' || ?::TIMESTAMPTZ::VARCHAR)", [t(0)]).fetchone()[0]


def test_dim_vessel_ignores_destination_change(db):
    assert db.execute("SELECT count(*), bool_and(is_current) FROM dim_vessel WHERE mmsi = 2").fetchone() == (1, True)


def test_dim_vessel_merges_partial_reports(db):
    assert db.execute("SELECT name, call_sign, ship_type, valid_from FROM dim_vessel WHERE mmsi = 3").fetchall() == [
        ("DELTA", "CALL3", 37, t(0))]


def test_dim_vessel_skips_identityless(db):
    assert db.execute("SELECT count(*) FROM dim_vessel WHERE mmsi = 4").fetchone()[0] == 0


def test_dim_aircraft_no_ownop(db):
    cols = [r[0].lower() for r in db.execute("DESCRIBE dim_aircraft").fetchall()]
    assert "ownop" not in cols and "own_op" not in cols


def test_dim_aircraft_scd2(db):
    rows = db.execute("SELECT registration, valid_from, valid_to FROM dim_aircraft WHERE hex = 'abc123' ORDER BY valid_from").fetchall()
    assert rows == [("SE-ABC", t(0), t(4)), ("SE-XYZ", t(4), None)]


def test_facts_dedupe(db):
    assert db.execute("SELECT count(*) FROM fct_vessel_position").fetchone()[0] == 2
    assert db.execute("SELECT feed FROM fct_aircraft_state WHERE hex = 'abc123' AND event_time = ?", [t(0)]).fetchall() == [("mil",)]
    assert db.execute("SELECT count(*) FROM fct_aircraft_state WHERE hex IN ('abc123', 'def456')").fetchone()[0] == 4
    assert db.execute("SELECT count(*) FROM fct_gdelt_event").fetchone()[0] == 2


def test_fct_one_source_per_hour(db):
    mixed = db.execute("SELECT ingest_hour FROM fct_aircraft_state GROUP BY 1 HAVING count(DISTINCT source) > 1").fetchall()
    assert mixed == []
    by_hex = dict(db.execute("SELECT hex, source FROM fct_aircraft_state WHERE hex IN ('live01', 'hist01', 'hist02', 'abc123')").fetchall())
    assert by_hex == {"hist01": "history", "abc123": "live"}  # live01 is inside the window, hist02 outside it
    dims = {r[0] for r in db.execute("SELECT hex FROM dim_aircraft").fetchall()}
    assert "hist01" in dims and "live01" not in dims and "hist02" not in dims


def test_dim_region_seed(db):
    assert db.execute("SELECT count(*) FROM dim_region").fetchone()[0] == len(load_regions(ROOT / "config/regions.yaml"))
    assert (DBT / "seeds/dim_region.csv").read_text() == seed_csv(ROOT / "config/regions.yaml")


def test_dim_sanctioned_vessel_latest_snapshot(db):
    assert db.execute("SELECT caption, snapshot_date FROM dim_sanctioned_vessel WHERE caption IN ('OLD', 'NEW')").fetchall() == [("NEW", date(2026, 11, 20))]


def test_dim_sanctioned_vessel_vessels_only_and_flag(db):
    got = dict(db.execute("SELECT caption, is_sanctioned FROM dim_sanctioned_vessel").fetchall())
    assert got == {"NEW": True, "DETAINED": False, "EMPTYRISK": False, "SANCTIONED": True}  # no ACME (organisation), no NOID


def test_fct_price_latest_snapshot(db):
    assert db.execute("SELECT obs_date, value FROM fct_price ORDER BY 1").fetchall() == [(date(2026, 11, 18), 2.0), (date(2026, 11, 19), 3.0)]


def test_loitering_and_rendezvous_last_state(db):
    assert db.execute("SELECT mmsi, end_time, status, duration_min FROM fct_loitering ORDER BY 1").fetchall() == [
        (1, t(480), "closed", 480), (2, None, "open", None)]
    assert db.execute("SELECT mmsi_1, mmsi_2, end_time, status, duration_min FROM fct_rendezvous ORDER BY 1, 2").fetchall() == [
        (1, 2, t(180), "closed", 180), (1, 3, None, "open", None)]


def test_military_last_hour_wins(db):
    got = db.execute("SELECT region, n_aircraft, partial FROM fct_military_activity").fetchall()
    assert sorted(got) == sorted((r, 5, True) if r == "baltic" else (r, 2, False) for r in REGIONS)


def test_no_motive_in_the_modeled_columns(db):
    names = " ".join(COLUMNS[t] for t in ("fct_loitering", "fct_rendezvous", "fct_military_activity"))
    assert not any(w in names for w in ("suspicious", "illicit", "illegal", "motive", "intent", "sanction", "smuggl"))


def test_dim_port_seed_committed(db):
    assert db.execute("SELECT count(*) FROM dim_port").fetchone()[0] == len((DBT / "seeds/dim_port.csv").read_text().splitlines()) - 1


def test_wpi_seed_regions_and_filter():
    out = wpi_csv(ROOT / "tests/fixtures/wpi_sample.csv", load_regions(ROOT / "config/regions.yaml")).splitlines()
    assert out == ["wpi_number,port_name,country_code,lat,lon,harbor_size,harbor_type,region",
                   "31170,GDANSK,PL,54.3994,18.6747,L,CN,baltic",
                   "52900,BANDAR ABBAS,IR,27.1833,56.2833,L,CN,hormuz_gulf"]  # Rotterdam is outside every bbox: dropped


def test_wpi_seed_reads_the_republished_header(tmp_path):
    src = tmp_path / "p.csv"
    src.write_text("wpi_number,port_name,country,latitude,longitude,harbor_size,harbor_type\n31170.0,GDANSK,Poland,54.3994,18.6747,Large,Coastal\n")
    assert wpi_csv(src, load_regions(ROOT / "config/regions.yaml")).splitlines()[1:] == ["31170,GDANSK,Poland,54.3994,18.6747,Large,Coastal,baltic"]


def test_wpi_seed_quotes_port_name(tmp_path):
    src = tmp_path / "p.csv"
    src.write_text('World Port Index Number,Region Name,Main Port Name,Country Code,Latitude,Longitude,Harbor Size,Harbor Type\n'
                   '1,x,"PORT ""A"", BAY",PL,54.0,18.0,S,CN\n')
    out = wpi_csv(src, load_regions(ROOT / "config/regions.yaml"))
    import csv, io
    assert list(csv.reader(io.StringIO(out)))[1][1] == 'PORT "A", BAY' and "\r" not in out


def test_scd2_no_overlap(tmp_path):
    tmp = tmp_path
    make_source(tmp / "src.duckdb")
    (tmp / ".build").mkdir()
    assert dbt(tmp, "build").returncode == 0
    con = duckdb.connect(str(tmp / ".build" / "modeled.duckdb"))
    try:  # stretch the closed first version of MMSI 1 past the second's start: overlap, still one current
        con.execute("UPDATE dim_vessel SET valid_to = ? WHERE mmsi = 1 AND name = 'ALPHA'", [t(30)])
        con.execute("CHECKPOINT")
    finally:
        con.close()
    r = dbt(tmp, "test", "--select", "scd2_no_overlap")
    assert r.returncode != 0 and "FAIL" in r.stdout, r.stdout[-2000:]


def test_source_untouched(tmp_path):
    """The source is attached read-only (as lake.* is in prod): a build leaves it exactly as it was."""
    make_source(tmp_path / "src.duckdb")
    (tmp_path / ".build").mkdir()

    def snapshot():
        con = duckdb.connect(str(tmp_path / "src.duckdb"), read_only=True)
        try:
            return {t: con.execute(f"SELECT count(*) FROM staged.{t}").fetchone()[0] for (t,) in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'staged' ORDER BY 1").fetchall()}
        finally:
            con.close()
    before = snapshot()
    assert dbt(tmp_path, "build").returncode == 0
    assert snapshot() == before


def test_dagster_swaps_file_only_on_success(tmp_path, monkeypatch):
    pytest.importorskip("dagster")
    from dagster import materialize

    from vigie.lake.defs import DBT_RESOURCE, modeled

    make_source(tmp_path / "src.duckdb")
    for k in ("DBT_TARGET", "DBT_SOURCE_PATH", "DBT_BUILD_PATH", "DBT_LOG_PATH"):
        monkeypatch.setenv(k, env_for(tmp_path)[k])
    final = tmp_path / "modeled.duckdb"

    assert materialize([modeled], resources={"dbt": DBT_RESOURCE}).success
    assert final.exists() and not (tmp_path / ".build" / "modeled.duckdb").exists()
    before = final.read_bytes()

    con = duckdb.connect(str(tmp_path / "src.duckdb"))
    con.execute("DROP TABLE staged.gdelt_event")  # next build fails
    con.close()
    assert not materialize([modeled], resources={"dbt": DBT_RESOURCE}, raise_on_error=False).success
    assert final.read_bytes() == before


def test_dagster_failed_dbt_test_keeps_previous_file(tmp_path, monkeypatch):
    """A failing dbt test (models all build) raises too, and the previous modeled file stays."""
    pytest.importorskip("dagster")
    from dagster import materialize
    from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

    from vigie.lake.defs import DBT_RESOURCE, build_modeled, modeled

    make_source(tmp_path / "src.duckdb")
    for k in ("DBT_TARGET", "DBT_SOURCE_PATH", "DBT_BUILD_PATH", "DBT_LOG_PATH"):
        monkeypatch.setenv(k, env_for(tmp_path)[k])
    final = tmp_path / "modeled.duckdb"
    assert materialize([modeled], resources={"dbt": DBT_RESOURCE}).success
    before = final.read_bytes()

    proj = tmp_path / "proj"  # same project plus a singular test that fails on any vessel row
    shutil.copytree(DBT, proj, ignore=shutil.ignore_patterns("target", "logs"))
    (proj / "tests" / "always_fails.sql").write_text("select * from {{ ref('dim_vessel') }}\n")
    project = DbtProject(project_dir=proj)
    project.preparer.prepare(project)
    asset = dbt_assets(manifest=project.manifest_path, project=project, name="modeled")(build_modeled)
    bad = DbtCliResource(project_dir=project, profiles_dir=str(proj), dbt_executable=DBT_RESOURCE.dbt_executable)
    res = materialize([asset], resources={"dbt": bad}, raise_on_error=False)
    assert not res.success
    assert any("always_fails" in str(e.event_specific_data) for e in res.all_events if e.event_type_value == "STEP_FAILURE")
    assert final.read_bytes() == before


def test_jamming_levels(db):
    got = {c: (lv, None if sc is None else round(sc, 2), p) for c, lv, sc, p in db.execute(
        "SELECT cell, level, score, partial FROM fct_gps_jamming").fetchall()}
    assert got == {"under10": ("normal", 0.09, False), "at10": ("elevated", 0.1, False), "at25": ("high", 0.25, False),
                   "one_bad": ("normal", 0.0, False), "few": ("insufficient", 0.75, False), "none": ("insufficient", None, True),
                   "redone": ("normal", 0.0, False)}


def test_duplicate_signal_rows_collapse(db):
    assert db.execute("SELECT cell, n_aircraft FROM fct_gps_jamming WHERE cell IN ('at10', 'redone') ORDER BY 1").fetchall() == [("at10", 100), ("redone", 9)]


def test_gap_events_fold_to_one_row(db):
    got = db.execute("SELECT mmsi, gap_start, gap_end, status, duration_min FROM fct_ais_gap ORDER BY 1, 2").fetchall()
    assert got == [(1, t(0), t(150), "closed", 150), (1, t(300), None, "open", None), (2, t(0), None, "expired", None), (3, t(0), t(119), "closed", 119)]


def test_expired_gap_has_no_end(db):
    assert db.execute("SELECT status, gap_end, end_lat, end_region, distance_nm FROM fct_ais_gap WHERE mmsi = 2").fetchall() == [("expired", None, None, None, None)]
