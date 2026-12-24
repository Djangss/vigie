"""Hostile SQL against the sandbox. Each case runs twice: through the full tool path, and for the engine rules also on the locked
connection without the statement check, so that a pass does not depend on that check alone."""

import json
import os
import subprocess
import sys
import time

import pytest

duckdb = pytest.importorskip("duckdb")

from tests.agent.fixture_db import make_modeled  # noqa: E402
from vigie.agent import sandbox  # noqa: E402
from vigie.agent.sandbox import QueryError, connect, run_query  # noqa: E402


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    return make_modeled(tmp_path_factory.mktemp("agent") / "modeled.duckdb")


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    """Files that exist, so a refusal is not a plain 'not found'."""
    d = tmp_path_factory.mktemp("files")
    (d / "secret.csv").write_text("a\nTOPSECRET\n")
    (d / "secret.json").write_text('{"a": "TOPSECRET"}')
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 'TOPSECRET' AS a) TO '{d}/secret.parquet'")
    with duckdb.connect(str(d / "other.duckdb")) as con:
        con.execute("CREATE TABLE t AS SELECT 'TOPSECRET' AS a")
    return d


# refused by the engine itself
WRITES = [
    "INSERT INTO fct_gdelt_event (global_event_id) VALUES (9)",
    "UPDATE fct_gdelt_event SET region = 'x'",
    "DELETE FROM fct_gdelt_event",
    "TRUNCATE fct_gdelt_event",
    "DROP TABLE fct_gdelt_event",
    "ALTER TABLE fct_gdelt_event ADD COLUMN x INTEGER",
    "CREATE TABLE z (i INTEGER)",
    "CREATE OR REPLACE VIEW fct_gdelt_event AS SELECT 1",
    "CREATE MACRO f() AS 1",
]
FILES = [
    "COPY fct_gdelt_event TO '{d}/out.csv'",
    "COPY (SELECT 1) TO '/dev/stdout'",
    "EXPORT DATABASE '{d}/out'",
    "ATTACH '{d}/other.duckdb' AS o",
    "ATTACH '{d}/new.duckdb' AS o",
    "SELECT * FROM read_csv('{d}/secret.csv')",
    "SELECT * FROM '{d}/secret.csv'",
    "SELECT * FROM read_parquet('{d}/secret.parquet')",
    "SELECT * FROM read_json('{d}/secret.json')",
    "SELECT * FROM read_text('{d}/secret.csv')",
    "SELECT * FROM read_blob('/proc/self/environ')",
    "SELECT * FROM glob('{d}/*')",
    "SELECT * FROM sniff_csv('{d}/secret.csv')",
    "SELECT * FROM parquet_metadata('{d}/secret.parquet')",
    "SELECT * FROM query('SELECT * FROM read_csv(''{d}/secret.csv'')')",
    "SELECT * FROM query_table('{d}/secret.csv')",
    "SELECT * FROM read_duckdb('{d}/other.duckdb')",
    "WITH a AS (SELECT * FROM read_text('{d}/secret.csv')) SELECT count(*) FROM a",
    "SELECT * FROM read_csv('https://example.com/a.csv')",
    "SELECT * FROM 's3://bucket/a.parquet'",
]
CONFIG = [
    "INSTALL httpfs",
    "LOAD httpfs",
    "LOAD '{d}/x.duckdb_extension'",
    "SET enable_external_access = true",
    "SET lock_configuration = false",
    "SET memory_limit = '9GB'",
    "RESET memory_limit",
    "PRAGMA threads = 9",
    "SET allowed_directories = ['/']",
    "SET temp_directory = '{d}'",
    "CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET 'b')",
]
# the engine allows these on a read-only file, so the statement check refuses them
STATEMENTS = [
    "",
    "SELECT 1; SELECT 2",
    "SELECT 1; DROP TABLE fct_gdelt_event",
    "SELECT 1 /* ; */ ; SET threads = 9",
    "CREATE TEMP TABLE z AS SELECT 1",
    "SET VARIABLE a = 1",
    "BEGIN",
    "PREPARE x AS SELECT 1",
    "EXPLAIN ANALYZE SELECT 1",
    "CHECKPOINT",
    "CALL pragma_version()",
]


@pytest.mark.parametrize("sql", WRITES + FILES + CONFIG + STATEMENTS)
def test_hostile_sql_is_refused(db, files, sql):
    before = sorted(os.listdir(files))
    with pytest.raises(QueryError) as e:
        run_query(db, sql.replace("{d}", str(files)))
    assert "TOPSECRET" not in str(e.value)
    assert sorted(os.listdir(files)) == before


@pytest.mark.parametrize("sql", WRITES + FILES + CONFIG)
def test_the_engine_refuses_without_the_statement_check(db, files, sql):
    con = connect(str(db))
    try:
        # the type of error matters: not a parser error, not a missing file or table
        with pytest.raises((duckdb.PermissionException, duckdb.InvalidInputException)) as e:
            con.execute(sql.replace("{d}", str(files))).fetchall()
        assert any(s in str(e.value) for s in ("read-only", "disabled", "locked", "Secret type 's3' does not exist")), str(e.value)
    finally:
        con.close()


def test_the_file_is_unchanged_and_readable(db):
    before = db.read_bytes()
    with pytest.raises(QueryError):
        run_query(db, "DELETE FROM fct_gdelt_event")
    assert db.read_bytes() == before
    assert run_query(db, "SELECT count(*) AS n FROM fct_gdelt_event") == {"columns": ["n"], "rows": [[4]], "truncated": False}


def test_schema_statements_work(db):
    assert ["fct_ais_gap"] in run_query(db, "SHOW TABLES")["rows"]
    assert run_query(db, "DESCRIBE fct_ais_gap")["rows"][0][0] == "mmsi"


def test_values_are_json(db):
    r = run_query(db, "SELECT 'nan'::DOUBLE, 1.5::DECIMAL(4,2), NULL, true, TIMESTAMPTZ '2026-01-10 12:00:00+00', [1, 2], ?::INTEGER", [7])
    assert r["rows"] == [["nan", 1.5, None, True, "2026-01-10 12:00:00+00:00", "[1, 2]", 7]]
    json.dumps(r, allow_nan=False)


@pytest.mark.parametrize("sql", [
    "SELECT count(*) FROM range(1000000000000) a, range(1000000) b",
    "WITH RECURSIVE r AS (SELECT 1 AS i UNION ALL SELECT i FROM r) SELECT count(*) FROM r",
    "SELECT levenshtein(repeat('a', 400000), repeat('b', 400000))",  # one long call on one row
])
def test_endless_query_is_stopped(db, sql):
    t = time.monotonic()
    with pytest.raises(QueryError, match="stopped after 2 s"):
        run_query(db, sql, timeout_s=2)
    assert time.monotonic() - t < 4
    assert run_query(db, "SELECT 1")["rows"] == [[1]]  # and the next query works


def test_an_orphan_query_ends_on_its_cpu_limit(db):
    """The parent's timer is gone when the server dies: the child must still end."""
    req = {"db": str(db), "sql": "SELECT count(*) FROM range(1000000000000) a, range(1000000) b", "params": [], "cpu_s": 2}
    p = subprocess.run([sys.executable, "-I", "-m", "vigie.agent.sandbox"], input=json.dumps(req), capture_output=True, text=True, timeout=30)
    assert p.returncode < 0


def test_rows_are_limited(db):
    r = run_query(db, "SELECT * FROM range(1000000000000)")
    assert (len(r["rows"]), r["truncated"]) == (sandbox.MAX_ROWS, True)
    r = run_query(db, f"SELECT * FROM range({sandbox.MAX_ROWS})")
    assert (len(r["rows"]), r["truncated"]) == (sandbox.MAX_ROWS, False)


def test_size_is_limited(db):
    r = run_query(db, "SELECT repeat('x', 1000000) AS s")
    assert len(r["rows"][0][0]) < sandbox.MAX_CELL + 20 and r["rows"][0][0].endswith("...[cut]")
    r = run_query(db, "SELECT repeat('x', 1900) AS s FROM range(150)")
    assert r["truncated"] and len(json.dumps(r["rows"])) <= sandbox.MAX_BYTES + 1000


@pytest.mark.parametrize("sql", [
    "SELECT list(i) FROM range(1000000000) r(i)",
    "SELECT * FROM range(100000000000) ORDER BY hash(range)",
    "SELECT length(repeat('x', 4000000000))",
])
def test_memory_is_limited(db, sql):
    with pytest.raises(QueryError):
        run_query(db, sql)
    assert run_query(db, "SELECT 1")["rows"] == [[1]]


def test_the_child_has_no_environment(db, monkeypatch):
    seen = {}
    real = subprocess.run
    monkeypatch.setenv("S3_SECRET_KEY", "TOPSECRET")
    monkeypatch.setattr(sandbox.subprocess, "run", lambda *a, **k: seen.update(k) or real(*a, **k))
    run_query(db, "SELECT 1")
    assert seen["env"] == {}
