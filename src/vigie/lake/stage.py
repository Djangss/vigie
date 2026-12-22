"""Idempotent hourly staging: raw archive Parquet -> Iceberg staged tables, plus a stage_log row per run."""

import tempfile
from datetime import datetime, timedelta

import duckdb

from vigie.config import Region, Settings, load_regions
from vigie.lake.staging_sql import TABLES, excluded_sql, raw_unique_sql, select_sql

LOG_COLS = "topic VARCHAR, ingest_hour TIMESTAMPTZ, raw_unique BIGINT, staged BIGINT, excluded_privacy BIGINT, skipped_type BIGINT, run_at TIMESTAMPTZ"
GAP_COLS = "topic VARCHAR, gap_start TIMESTAMPTZ, gap_end TIMESTAMPTZ, detected_at TIMESTAMPTZ"  # source_gap, filled by checks.minute_gaps


def raw_glob(root: str, topic: str, hour: datetime) -> str:
    """Same layout as archive.object_path; `root` carries its scheme (s3://bucket or a local dir)."""
    return f"{root}/{topic}/dt={hour:%Y-%m-%d}/hour={hour:%H}/*.parquet"


def trailing_hours(now: datetime, n: int = 6) -> list[datetime]:
    top = now.replace(minute=0, second=0, microsecond=0)
    return [top - timedelta(hours=i) for i in range(1, n + 1)]


def _ts(hour: datetime) -> str:
    return f"TIMESTAMPTZ '{hour:%Y-%m-%d %H}:00:00+00'"


def ensure_tables(con: duckdb.DuckDBPyConnection, schema: str = "lake.staged", regions: list[Region] | None = None) -> None:
    regions = regions if regions is not None else load_regions(Settings.from_env().regions_path)
    with tempfile.TemporaryDirectory() as d:
        # empty Parquet with the raw schema: column types come from select_sql itself, no second DDL to keep in sync
        con.execute(
            "COPY (SELECT NULL::TIMESTAMPTZ AS ingested_at, NULL::VARCHAR AS key, NULL::VARCHAR AS value, "
            f"NULL::INTEGER AS partition, NULL::BIGINT AS \"offset\" WHERE false) TO '{d}/e.parquet' (FORMAT parquet)"
        )
        for t in TABLES:
            if not con.execute("SELECT 1 FROM information_schema.tables WHERE table_schema = split_part(?, '.', -1) AND table_name = ?", [schema, t]).fetchone():
                con.execute(f"CREATE TABLE {schema}.{t} AS {select_sql(t, f'{d}/e.parquet', regions)} LIMIT 0")
                try:
                    con.execute(f"ALTER TABLE {schema}.{t} SET PARTITIONED BY (hour(ingest_hour))")
                except duckdb.Error:  # plain DuckDB tables (unit tests) have no partitioning
                    if schema.startswith("lake."):
                        raise
    con.execute(f"CREATE TABLE IF NOT EXISTS {schema}.stage_log ({LOG_COLS})")
    con.execute(f"CREATE TABLE IF NOT EXISTS {schema}.source_gap ({GAP_COLS})")  # a dbt test reads it


def stage_hour(
    con: duckdb.DuckDBPyConnection, topic: str, hour: datetime, raw_root: str,
    schema: str = "lake.staged", regions: list[Region] | None = None,
) -> dict[str, int]:
    tables = [t for t, tp in TABLES.items() if tp == topic]
    g = raw_glob(raw_root, topic, hour)
    inserted = dict.fromkeys(tables, 0)
    unique = excl = skipped = 0
    if con.execute("SELECT count(*) FROM glob(?)", [g]).fetchone()[0]:  # read_parquet errors on an empty glob
        regions = regions if regions is not None else load_regions(Settings.from_env().regions_path)
        h = _ts(hour)
        for t in tables:
            inserted[t] = con.execute(
                f"INSERT INTO {schema}.{t} SELECT * FROM ({select_sql(t, g, regions)}) s WHERE ingest_hour = {h} "
                f"AND NOT EXISTS (SELECT 1 FROM {schema}.{t} x WHERE x.ingest_hour = {h} "
                "AND x.src_partition = s.src_partition AND x.src_offset = s.src_offset)"
            ).fetchone()[0]
        unique = con.execute(raw_unique_sql(g)).fetchone()[0]
        excl, skipped = con.execute(excluded_sql(tables[0], g)).fetchone()
    staged = sum(con.execute(f"SELECT count(*) FROM {schema}.{t} WHERE ingest_hour = {_ts(hour)}").fetchone()[0] for t in tables)
    con.execute(f"INSERT INTO {schema}.stage_log VALUES (?, {_ts(hour)}, ?, ?, ?, ?, now())", [topic, unique, staged, excl, skipped])
    return inserted
