"""Signal results travel the same archive -> staging path as the raw feeds."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from tests.lake.test_stage import H, con, put, run  # noqa: F401  (con is a fixture)
from vigie.lake.checks import no_duplicate_offsets, reconciles
from vigie.lake.staging_sql import SIGNALS, TABLES
from vigie.signals.darkgap import DarkGap
from vigie.signals.jamming import Jamming
from vigie.signals.loitering import Loitering
from vigie.signals.military import Military
from vigie.signals.rendezvous import Rendezvous

JAM = {"hour": "2026-11-20T11:00:00Z", "cell": "841f1ddffffffff", "region": "baltic", "n_aircraft": 12, "n_bad": 3, "n_lost_gps": 1,
       "minutes_heard": 60, "rules_version": 1}

GAP = {"mmsi": 219000001, "event": "closed", "gap_start": "2026-11-20T09:00:00Z", "region": "baltic", "start_lat": 55.0, "start_lon": 15.0,
       "start_sog": 11.5, "start_cog": None, "confidence": "high", "reason": "coverage_good", "habitual_rate": 0.02, "n_neighbours": 9,
       "n_co_silent": 1, "gap_end": "2026-11-20T11:30:00Z", "end_lat": 55.3, "end_lon": 15.0, "end_region": "baltic", "distance_nm": 18.0,
       "implied_speed_kn": 7.2, "end_uncertain": False, "rules_version": 1}


def test_jamming_rows_staged_once(con, tmp_path):  # noqa: F811
    put(tmp_path, "signal.gps_jamming", [JAM, {**JAM, "cell": "841f1d1ffffffff"}, {"no": "cell"}])
    assert run(con, tmp_path, "signal.gps_jamming") == {"signal_gps_jamming": 2}
    assert run(con, tmp_path, "signal.gps_jamming") == {"signal_gps_jamming": 0}
    cur = con.execute("SELECT * FROM staged.signal_gps_jamming ORDER BY src_offset LIMIT 1")
    row = dict(zip([d[0] for d in cur.description], cur.fetchone()))
    assert {k: row[k] for k in JAM} == {**JAM, "hour": datetime(2026, 11, 20, 11, tzinfo=UTC)}
    assert reconciles(con, "signal.gps_jamming", H, "staged")


def test_gap_rows_staged_once(con, tmp_path):  # noqa: F811
    opened = {**GAP, "event": "opened", "gap_end": None, "end_lat": None}
    put(tmp_path, "signal.ais_gap", [opened, GAP, {"no": "mmsi"}])
    assert run(con, tmp_path, "signal.ais_gap") == {"signal_ais_gap": 2}
    assert run(con, tmp_path, "signal.ais_gap") == {"signal_ais_gap": 0}
    cur = con.execute("SELECT * FROM staged.signal_ais_gap ORDER BY src_offset")
    first, row = (dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall())
    times = {"gap_start": datetime(2026, 11, 20, 9, tzinfo=UTC), "gap_end": datetime(2026, 11, 20, 11, 30, tzinfo=UTC)}
    assert {k: row[k] for k in GAP} == {**GAP, **times}
    assert (first["event"], first["gap_end"], first["end_lat"]) == ("opened", None, None)
    assert reconciles(con, "signal.ais_gap", H, "staged")


def p3b_payloads() -> dict[str, dict]:
    """One event of each P3b signal, made by the engine itself: its fields must be the staged columns."""
    from tests.signals import test_loitering as lo
    from tests.signals import test_military as mi
    from tests.signals import test_rendezvous as re

    h = lo.HOUR
    return {
        "signal_loitering": lo.run([*lo.drift(0, 8 * h), lo.fix(lo.V, 8 * h + 600, lo.HERE, 6.0)])[-1],
        "signal_rendezvous": re.run([*re.pair(4 * h), re.arrive(re.V, 4 * h + 300)], re.signal())[-1],
        "signal_military_air": mi.run([mi.ac("a", 10), *mi.END])[0][1],
    }


@pytest.mark.parametrize("table", ["signal_loitering", "signal_rendezvous", "signal_military_air"])
def test_p3b_rows_staged_once(con, tmp_path, table):  # noqa: F811
    sent = p3b_payloads()[table]
    assert list(sent) == list(SIGNALS[table])
    topic = TABLES[table]
    put(tmp_path, topic, [sent, {"no": "key"}])
    assert run(con, tmp_path, topic) == {table: 1}
    assert run(con, tmp_path, topic) == {table: 0}
    cur = con.execute(f"SELECT * FROM staged.{table}")
    row = dict(zip([d[0] for d in cur.description], cur.fetchone()))
    assert {k: row[k].strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(row[k], datetime) else row[k] for k in sent} == sent
    assert reconciles(con, topic, H, "staged")


@pytest.mark.parametrize("topic", [TABLES[t] for t in SIGNALS])
def test_hour_without_signal_passes_staging(con, tmp_path, topic):  # noqa: F811
    run(con, tmp_path, topic)
    table = topic.replace(".", "_")
    assert reconciles(con, topic, H, "staged") and no_duplicate_offsets(con, f"staged.{table}", H)


def test_full_recompute_fits_one_hour(con, tmp_path):  # noqa: F811
    # a recompute lands in the hour it ran in: 40 days of cells, under the daemon's DuckDB budget
    from pyarrow.fs import LocalFileSystem

    from vigie.archive import Record, write_batch
    from vigie.envelope import make_envelope

    ts, n = H + timedelta(minutes=30), 400_000
    con.execute("SET memory_limit = '1GB'")
    batch = [Record("signal.gps_jamming", 0, i, b"k", b"", ts) for i in range(n)]
    for r in batch:
        r.value = make_envelope("signal.gps_jamming", {**JAM, "cell": f"{r.offset:015x}"}, ts)
    for i in range(0, n, 10_000):
        write_batch(LocalFileSystem(), str(tmp_path), batch[i:i + 10_000])
    assert run(con, tmp_path, "signal.gps_jamming") == {"signal_gps_jamming": n}


def test_dbt_rules_version_matches_engine():
    got = yaml.safe_load((Path(__file__).parents[2] / "dbt/dbt_project.yml").read_text())["vars"]
    assert got["jamming_rules_version"] == Jamming.rules_version
    assert got["darkgap_rules_version"] == DarkGap.rules_version
    assert got["loitering_rules_version"] == Loitering.rules_version
    assert got["rendezvous_rules_version"] == Rendezvous.rules_version
    assert got["military_rules_version"] == Military.rules_version
