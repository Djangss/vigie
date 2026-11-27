"""Reference sources: parse OpenSanctions maritime and FRED CSVs, archive them write-once, load dated snapshots."""

import csv
import io
from datetime import date

import pyarrow as pa
from pyarrow.fs import FileSystem, FileType

SCHEMAS = {
    "sanctioned_vessel": pa.schema([
        ("snapshot_date", pa.date32()), ("entity_id", pa.string()), ("entity_type", pa.string()), ("caption", pa.string()),
        ("imo", pa.int64()), ("mmsi", pa.int64()), ("flag", pa.string()), ("countries", pa.string()),
        ("risk", pa.string()), ("datasets", pa.string()), ("url", pa.string())]),
    "price_series": pa.schema([
        ("snapshot_date", pa.date32()), ("series_id", pa.string()), ("obs_date", pa.date32()), ("value", pa.float64())]),
}
DDL_TYPES = {pa.date32(): "DATE", pa.int64(): "BIGINT", pa.string(): "VARCHAR", pa.float64(): "DOUBLE"}


def put_once(fs: FileSystem, path: str, data: bytes) -> bool:
    """Write `path` unless it exists. Raw is immutable: never overwrites.
    shortcut: check-then-write is not atomic, fine for one daily writer; upgrade if writers can race."""
    if fs.get_file_info(path).type != FileType.NotFound:
        return False
    with fs.open_output_stream(path) as f:
        f.write(data)
    return True


def _int(s: str) -> int | None:
    s = "".join(c for c in s if c.isdigit())
    return int(s) if s else None


def parse_opensanctions(csv_text: str, snapshot_date: date) -> list[dict]:
    """One row per (IMO, MMSI) pair (multi-valued fields split on ';'); a missing value is kept once as NULL."""
    rows = []
    for r in csv.DictReader(io.StringIO(csv_text)):
        imos = [i for i in (_int(x) for x in r["imo"].split(";")) if i] or [None]
        mmsis = [m for m in (_int(x) for x in r["mmsi"].split(";")) if m] or [None]
        for i, m in ((i, m) for i in imos for m in mmsis):
            rows.append({"snapshot_date": snapshot_date, "entity_id": r["id"], "entity_type": r["type"], "caption": r["caption"],
                         "imo": i, "mmsi": m, "flag": r["flag"], "countries": r["countries"],
                         "risk": r["risk"], "datasets": r["datasets"], "url": r["url"]})
    return rows


def parse_fred(csv_text: str, series_id: str) -> list[dict]:
    """Columns are observation_date,<series_id>; missing values are empty or '.'."""
    return [{"series_id": series_id, "obs_date": date.fromisoformat(r[0]), "value": float(r[1])}
            for r in list(csv.reader(io.StringIO(csv_text)))[1:] if len(r) > 1 and r[1].strip() not in ("", ".")]


def load_snapshot(con, table: str, rows: list[dict], snapshot_date: date) -> int:
    """Create lake.reference.<table> if absent; insert only when snapshot_date is absent (no DELETE/MERGE on Iceberg)."""
    schema = SCHEMAS[table]
    cols = ", ".join(f"{f.name} {DDL_TYPES[f.type]}" for f in schema)
    con.execute(f"CREATE TABLE IF NOT EXISTS lake.reference.{table} ({cols})")
    if con.execute(f"SELECT 1 FROM lake.reference.{table} WHERE snapshot_date = ? LIMIT 1", [snapshot_date]).fetchone():
        return 0
    if not rows:
        return 0
    batch = pa.Table.from_pylist([{**r, "snapshot_date": snapshot_date} for r in rows], schema=schema)
    con.register("_snap", batch)  # one INSERT = one Iceberg commit
    try:
        con.execute(f"INSERT INTO lake.reference.{table} SELECT * FROM _snap")
    finally:
        con.unregister("_snap")
    return len(rows)
