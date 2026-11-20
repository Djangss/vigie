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
          min_age: timedelta = MIN_ORPHAN_AGE, dry_run: bool = False) -> dict[str, int]:
    """Delete files under `location` that no live metadata references and that are older than `min_age`."""
    if not referenced:
        raise ValueError(f"empty referenced set for {location}: refusing to sweep")
    refs = {_bare(p) for p in referenced}
    files = [f for f in fs.get_file_info(FileSelector(_bare(location), recursive=True)) if f.type == FileType.File]
    if not refs & {f.path for f in files}:  # paths not comparable (scheme/prefix mismatch): everything would look orphaned
        raise ValueError(f"no referenced file found under {location}: refusing to sweep")
    doomed = [f for f in files if f.path not in refs and f.mtime < now - min_age]
    for f in doomed if not dry_run else ():
        fs.delete_file(f.path)
    return {"kept": len(files) - len(doomed), "deleted": len(doomed), "deleted_bytes": sum(f.size for f in doomed)}


def referenced_files(tbl: Table) -> set[str]:
    """Every file any retained snapshot or metadata version still points to."""
    md = tbl.metadata
    refs = {tbl.metadata_location, *(e.metadata_file for e in md.metadata_log)}
    refs |= {s.statistics_path for s in md.statistics} | {s.statistics_path for s in md.partition_statistics}
    manifests = {}
    for snap in md.snapshots:
        refs.add(snap.manifest_list)
        manifests |= {m.manifest_path: m for m in snap.manifests(tbl.io)}
    for path, m in manifests.items():
        refs.add(path)
        refs |= {e.data_file.file_path for e in m.fetch_manifest_entry(tbl.io, discard_deleted=False)}
    return refs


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
        if not loc.startswith(f"s3://{s.s3_lake_bucket}/") or loc.startswith(f"s3://{s.s3_bucket}/"):
            raise ValueError(f"{t}: location {loc} is outside the lake bucket")
        cutoff = int((now - KEEP_SNAPSHOTS).timestamp() * 1000)
        old = [x for x in tbl.metadata.snapshots if x.timestamp_ms < cutoff and x.snapshot_id != tbl.metadata.current_snapshot_id]
        if old and not dry_run:
            tbl.maintenance.expire_snapshots().older_than(now - KEEP_SNAPSHOTS).commit()
            tbl = cat.load_table(f"{namespace}.{t}")
        out[t] = {"snapshots": len(tbl.metadata.snapshots), "expired": len(old),
                  **sweep(fs, loc, referenced_files(tbl), now, dry_run=dry_run)}
        log.info("maintenance %s%s: %s", t, " (dry run)" if dry_run else "", out[t])
    return out
