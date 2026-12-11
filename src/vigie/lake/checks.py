"""Data-quality checks on staged tables. Pure functions over a DuckDB connection; defs.py wraps them as asset checks."""

import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from vigie.lake.stage import _ts, raw_glob
from vigie.lake.staging_sql import TABLES

AIS_BASELINE = Path(__file__).parents[3] / "config/ais_schema.json"
GAP_COLS = "topic VARCHAR, gap_start TIMESTAMPTZ, gap_end TIMESTAMPTZ, detected_at TIMESTAMPTZ"


def load_ais_baseline(path: Path = AIS_BASELINE) -> dict[str, list[str]]:
    return json.loads(path.read_text())


def topic_tables(topic: str, schema: str = "lake.staged") -> list[str]:
    return [f"{schema}.{t}" for t, tp in TABLES.items() if tp == topic]


def minute_gaps(
    con: duckdb.DuckDBPyConnection, table: str | list[str] | tuple[str, ...], hour: datetime, min_gap_min: int = 5,
    topic: str | None = None, schema: str = "lake.staged", now: datetime | None = None,
) -> list[tuple[datetime, datetime]]:
    """Runs of >= min_gap_min consecutive empty minutes (by ingested_at); end is the last empty minute, inclusive.
    With `topic`, each gap is recorded in {schema}.source_gap, once per (topic, gap_start), but only for a final hour
    (from the tick that re-stages it for the last time, now >= hour + 6h): a late object may still fill a younger gap and rows are never updated."""
    tables = [table] if isinstance(table, str) else list(table)
    src = " UNION ALL ".join(f"SELECT ingested_at FROM {t}" for t in tables)
    h = _ts(hour)
    present = {m for (m,) in con.execute(
        f"SELECT DISTINCT date_part('minute', ingested_at) FROM ({src}) WHERE ingested_at >= {h} AND ingested_at < {h} + INTERVAL 1 HOUR").fetchall()}
    gaps, start = [], None
    for m in range(61):  # 60 is a sentinel that closes a run reaching :59
        if m < 60 and m not in present:
            start = m if start is None else start
        elif start is not None:
            if m - start >= min_gap_min:
                gaps.append((hour + timedelta(minutes=start), hour + timedelta(minutes=m - 1)))
            start = None
    if topic and hour + timedelta(hours=6) <= (now or datetime.now(UTC)):  # H+6h:20 is the last trailing re-stage of H (later ones only if H never staged, #9)
        con.execute(f"CREATE TABLE IF NOT EXISTS {schema}.source_gap ({GAP_COLS})")
        for s, e in gaps:
            con.execute(
                f"INSERT INTO {schema}.source_gap SELECT ?, ?, ?, now() WHERE NOT EXISTS "
                f"(SELECT 1 FROM {schema}.source_gap WHERE topic = ? AND gap_start = ?)", [topic, s, e, topic, s])
    return gaps


def has_stage_log(con: duckdb.DuckDBPyConnection, topic: str, hour: datetime, schema: str = "lake.staged") -> bool:
    return con.execute(f"SELECT 1 FROM {schema}.stage_log WHERE topic = ? AND ingest_hour = ? LIMIT 1", [topic, hour]).fetchone() is not None


def volume_ok(con: duckdb.DuckDBPyConnection, topic: str, hour: datetime, schema: str = "lake.staged") -> bool:
    """raw_unique >= 50% of the median of the same hour-of-day over the previous 7 days; passes with < 3 prior days."""
    q = (f"SELECT raw_unique FROM {schema}.stage_log WHERE topic = ? AND ingest_hour = ? "
         "ORDER BY run_at DESC LIMIT 1")
    cur = con.execute(q, [topic, hour]).fetchone()
    if cur is None:  # nothing to compare; reconciles (blocking) already fails a missing row
        return True
    prior = [r[0] for d in range(1, 8) if (r := con.execute(q, [topic, hour - timedelta(days=d)]).fetchone())]
    if len(prior) < 3:
        return True
    prior.sort()
    n = len(prior)
    median = prior[n // 2] if n % 2 else (prior[n // 2 - 1] + prior[n // 2]) / 2
    return cur[0] >= 0.5 * median


def reconciles(con: duckdb.DuckDBPyConnection, topic: str, hour: datetime, schema: str = "lake.staged", tables: list[str] | None = None) -> bool:
    """Latest stage_log row balances, and its `staged` equals the rows really in the staged tables."""
    row = con.execute(
        f"SELECT raw_unique, staged, excluded_privacy, skipped_type FROM {schema}.stage_log WHERE topic = ? AND ingest_hour = ? "
        "ORDER BY run_at DESC LIMIT 1", [topic, hour]).fetchone()
    if row is None:
        return False
    raw, staged, excl, skipped = row
    names = [f"{schema}.{t}" for t in tables] if tables is not None else topic_tables(topic, schema)
    actual = sum(con.execute(f"SELECT count(*) FROM {t} WHERE ingest_hour = {_ts(hour)}").fetchone()[0] for t in names)
    return raw == staged + excl + skipped and staged == actual


def no_duplicate_offsets(con: duckdb.DuckDBPyConnection, table: str, hour: datetime) -> bool:
    return con.execute(
        f"SELECT count(*) FROM (SELECT 1 FROM {table} WHERE ingest_hour = {_ts(hour)} "
        "GROUP BY src_partition, src_offset HAVING count(*) > 1)").fetchone()[0] == 0


def ais_keys(con: duckdb.DuckDBPyConnection, glob: str) -> dict[str, set[str]]:
    """DISTINCT (MessageType, key of Message.<MessageType>) over raw Parquet; a type with no body still appears."""
    t = "json_extract_string(value, '$.payload.MessageType')"
    rows = con.execute(
        f"SELECT DISTINCT mt, unnest(coalesce(json_keys(value, '$.payload.Message.' || mt), [NULL::VARCHAR])) "
        f"FROM (SELECT value, {t} AS mt FROM read_parquet(?)) WHERE mt IS NOT NULL", [glob]).fetchall()
    out: dict[str, set[str]] = defaultdict(set)
    for mt, k in rows:
        out[mt] |= {k} if k else set()
    return out


def ais_schema_drift(con: duckdb.DuckDBPyConnection, hour: datetime, baseline: dict[str, list[str]], raw_root: str) -> dict[str, list[str]]:
    g = raw_glob(raw_root, "raw.ais", hour)
    if not con.execute("SELECT count(*) FROM glob(?)", [g]).fetchone()[0]:
        return {}
    drift = {}
    for mt, keys in ais_keys(con, g).items():
        new = sorted(keys - set(baseline.get(mt, [])))
        if new or mt not in baseline:
            drift[mt] = new
    return drift
