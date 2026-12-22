"""Signal results travel the same archive -> staging path as the raw feeds."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from tests.lake.test_stage import H, con, put, run  # noqa: F401  (con is a fixture)
from vigie.lake.checks import no_duplicate_offsets, reconciles
from vigie.signals.jamming import Jamming

JAM = {"hour": "2026-11-20T11:00:00Z", "cell": "841f1ddffffffff", "region": "baltic", "n_aircraft": 12, "n_bad": 3, "n_lost_gps": 1,
       "minutes_heard": 60, "rules_version": 1}


def test_jamming_rows_staged_once(con, tmp_path):  # noqa: F811
    put(tmp_path, "signal.gps_jamming", [JAM, {**JAM, "cell": "841f1d1ffffffff"}, {"no": "cell"}])
    assert run(con, tmp_path, "signal.gps_jamming") == {"signal_gps_jamming": 2}
    assert run(con, tmp_path, "signal.gps_jamming") == {"signal_gps_jamming": 0}
    cur = con.execute("SELECT * FROM staged.signal_gps_jamming ORDER BY src_offset LIMIT 1")
    row = dict(zip([d[0] for d in cur.description], cur.fetchone()))
    assert {k: row[k] for k in JAM} == {**JAM, "hour": datetime(2026, 11, 20, 11, tzinfo=UTC)}
    assert reconciles(con, "signal.gps_jamming", H, "staged")


@pytest.mark.parametrize("topic", ["signal.gps_jamming"])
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
