"""Iceberg table maintenance (ADR 0002): DuckDB compacts, pyiceberg expires snapshots, `sweep` deletes unreferenced files."""

import logging
from datetime import UTC, datetime, timedelta

from pyarrow.fs import FileSelector, FileSystem, FileType, S3FileSystem
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.table import Table

from vigie.config import Settings
from vigie.lake.catalog import connect

log = logging.getLogger(__name__)

KEEP_SNAPSHOTS = timedelta(days=7)
MIN_ORPHAN_AGE = timedelta(days=3)


def _bare(path: str) -> str:
    """s3://bucket/key and file:///dir -> pyarrow FileSystem paths (bucket/key, /dir)."""
    return path.split("://", 1)[-1]


def sweep(fs: FileSystem, location: str, referenced: set[str], now: datetime,
          min_age: timedelta = MIN_ORPHAN_AGE, dry_run: bool = False, data_files: set[str] | None = None) -> dict[str, int]:
    """Delete files under `location` that no live metadata references and that are older than `min_age`.

    `data_files` (the referenced data/delete files) is given when the table has a current snapshot:
    it must be non-empty and fully present in the listing, else the referenced set is incomplete."""
    if not referenced:
        raise ValueError(f"empty referenced set for {location}: refusing to sweep")
    refs = {_bare(p) for p in referenced}
    files = [f for f in fs.get_file_info(FileSelector(_bare(location), recursive=True)) if f.type == FileType.File]
    listed = {f.path for f in files}
    if not refs & listed:  # paths not comparable (scheme/prefix mismatch): everything would look orphaned
        raise ValueError(f"no referenced file found under {location}: refusing to sweep")
    if data_files is not None:
        if not data_files:
            raise ValueError(f"table at {location} has a snapshot but no referenced data file: refusing to sweep")
        missing = {_bare(p) for p in data_files} - listed
        if missing:
            raise ValueError(f"{len(missing)} referenced data files not listed under {location}: refusing to sweep")
    doomed = [f for f in files if f.path not in refs and f.mtime < now - min_age]
    for f in doomed if not dry_run else ():
        fs.delete_file(f.path)
    return {"kept": len(files) - len(doomed), "deleted": len(doomed), "deleted_bytes": sum(f.size for f in doomed)}


def referenced_files(tbl: Table) -> tuple[set[str], set[str]]:
    """(every file any retained snapshot or metadata version still points to, the data/delete files among them)."""
    md = tbl.metadata
    refs = {tbl.metadata_location, *(e.metadata_file for e in md.metadata_log)}
    refs |= {s.statistics_path for s in md.statistics} | {s.statistics_path for s in md.partition_statistics}
    manifests = {}
    for snap in md.snapshots:
        refs.add(snap.manifest_list)
        manifests |= {m.manifest_path: m for m in snap.manifests(tbl.io)}
    data = set()
    for path, m in manifests.items():
        refs.add(path)
        data |= {e.data_file.file_path for e in m.fetch_manifest_entry(tbl.io, discard_deleted=False)}
    return refs | data, data


def iceberg_catalog(s: Settings) -> Catalog:
    return load_catalog("lake", type="rest", uri=s.catalog_uri, warehouse="vigie", **{
        "s3.endpoint": s.s3_lake_endpoint, "s3.region": "eu-central",
        "s3.access-key-id": s.s3_access_key, "s3.secret-access-key": s.s3_secret_key,
    })


def lake_filesystem(s: Settings) -> S3FileSystem:
    scheme, _, host = (s.s3_lake_endpoint or "").rpartition("://")  # nbg1, not the raw (fsn1) endpoint
    return S3FileSystem(endpoint_override=host, scheme=scheme or "https", region="eu-central",
                        access_key=s.s3_access_key, secret_key=s.s3_secret_key)


def maintain(s: Settings, dry_run: bool = False, namespace: str = "staged") -> dict[str, dict[str, int]]:
    now = datetime.now(UTC)
    cat, fs = iceberg_catalog(s), lake_filesystem(s)
    tables = [ident[-1] for ident in cat.list_tables(namespace)]
    for t in tables:  # before any write: a table outside the lake bucket is never compacted
        loc = cat.load_table(f"{namespace}.{t}").location().rstrip("/") + "/"
        if not loc.startswith(f"s3://{s.s3_lake_bucket}/") or loc.startswith(f"s3://{s.s3_bucket}/"):
            raise ValueError(f"{t}: location {loc} is outside the lake bucket")
    if not dry_run:
        con = connect(s)
        try:
            for t in tables:
                con.execute(f"CALL iceberg_rewrite_data_files('lake.{namespace}.{t}', min_input_files => 2)")
        finally:
            con.close()
    out = {}
    for t in tables:
        tbl = cat.load_table(f"{namespace}.{t}")
        loc = tbl.location().rstrip("/") + "/"
        cutoff = int((now - KEEP_SNAPSHOTS).timestamp() * 1000)
        old = [x for x in tbl.metadata.snapshots if x.timestamp_ms < cutoff and x.snapshot_id != tbl.metadata.current_snapshot_id]
        if old and not dry_run:
            tbl.maintenance.expire_snapshots().older_than(now - KEEP_SNAPSHOTS).commit()
            tbl = cat.load_table(f"{namespace}.{t}")
        refs, data = referenced_files(tbl)
        has_snapshot = tbl.metadata.current_snapshot_id is not None
        out[t] = {"snapshots": len(tbl.metadata.snapshots), "expired": len(old),
                  **sweep(fs, loc, refs, now, dry_run=dry_run, data_files=data if has_snapshot else None)}
        log.info("maintenance %s%s: %s", t, " (dry run)" if dry_run else "", out[t])
    return out
