"""Needs the live stack: catalog up, warehouse bootstrapped (ops/lake_bootstrap.sh), S3 keys in env.
Run on the node, in /opt/vigie/deploy:
docker compose --profile tools run --rm --no-deps -e VIGIE_IT=1 -v /opt/vigie/tests:/app/tests:ro \
  -v /opt/vigie/src:/app/src:ro --entrypoint sh lake \
  -c "uv run --frozen --group lake --group dev pytest tests/lake -m integration -v"
"""

import os
from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("duckdb")  # lake group only

from vigie.config import Settings
from vigie.lake.catalog import connect, ensure_namespaces

pytestmark = [pytest.mark.integration, pytest.mark.skipif(not os.environ.get("VIGIE_IT"), reason="VIGIE_IT not set")]


def test_roundtrip():
    s = Settings.from_env()
    con = connect(s)
    ensure_namespaces(con)
    schemas = {r[0] for r in con.execute("SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'lake'").fetchall()}
    assert {"staged", "modeled"} <= schemas
    con.execute("DROP TABLE IF EXISTS lake.staged._spike")
    con.execute("CREATE TABLE lake.staged._spike (id INT, ts TIMESTAMPTZ)")
    try:
        con.execute("INSERT INTO lake.staged._spike VALUES (1, now()), (2, now()), (3, now())")
        assert con.execute("SELECT count(*) FROM lake.staged._spike").fetchone()[0] == 3
        # the raw secret (fsn1) and the lake secret (nbg1) both work in one connection
        day = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y-%m-%d")
        raw = f"s3://{s.s3_bucket}/raw.adsb/dt={day}/hour=12/*.parquet"
        assert con.execute(f"SELECT count(*) FROM read_parquet('{raw}')").fetchone()[0] > 0
    finally:
        con.execute("DROP TABLE lake.staged._spike")
