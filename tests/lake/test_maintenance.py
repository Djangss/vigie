import os
from datetime import UTC, datetime, timedelta

import pytest
from types import SimpleNamespace
from pyarrow.fs import LocalFileSystem

pytest.importorskip("pyiceberg")  # lake group only

from vigie.lake import maintenance
from vigie.lake.maintenance import sweep

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)


def touch(path, age):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * 10)
    t = (NOW - age).timestamp()
    os.utime(path, (t, t))


@pytest.fixture
def table(tmp_path):
    loc = tmp_path / "bucket" / "uuid"
    touch(loc / "metadata" / "00001.metadata.json", timedelta(days=10))
    touch(loc / "data" / "ref.parquet", timedelta(days=10))
    touch(loc / "data" / "old.parquet", timedelta(days=4))
    touch(loc / "data" / "new.parquet", timedelta(days=1))
    refs = {f"file://{loc}/metadata/00001.metadata.json", f"file://{loc}/data/ref.parquet"}
    return loc, refs


def test_sweep_deletes_old_unreferenced_only(table):
    loc, refs = table
    got = sweep(LocalFileSystem(), f"file://{loc}", refs, NOW)
    assert got == {"kept": 3, "deleted": 1, "deleted_bytes": 10}
    assert sorted(p.name for p in loc.rglob("*.*")) == ["00001.metadata.json", "new.parquet", "ref.parquet"]


def test_sweep_dry_run_deletes_nothing(table):
    loc, refs = table
    assert sweep(LocalFileSystem(), f"file://{loc}", refs, NOW, dry_run=True)["deleted"] == 1
    assert (loc / "data" / "old.parquet").exists()


def test_sweep_refuses_empty_referenced_set(table):
    loc, _ = table
    with pytest.raises(ValueError):
        sweep(LocalFileSystem(), f"file://{loc}", set(), NOW)
    assert (loc / "data" / "old.parquet").exists()


def test_sweep_refuses_when_metadata_paths_do_not_match(table):
    loc, _ = table  # a scheme or prefix mismatch would make every file look orphaned
    with pytest.raises(ValueError):
        sweep(LocalFileSystem(), f"file://{loc}", {"s3://elsewhere/x.metadata.json"}, NOW)
    assert (loc / "data" / "old.parquet").exists()


def test_sweep_refuses_snapshot_without_data_refs(table):
    loc, refs = table  # a table with a snapshot but only metadata.json referenced: data refs were lost
    meta = {r for r in refs if r.endswith(".metadata.json")}
    with pytest.raises(ValueError):
        sweep(LocalFileSystem(), f"file://{loc}", meta, NOW, data_files=set())
    assert (loc / "data" / "old.parquet").exists()


def test_sweep_refuses_missing_data_file(table):
    loc, refs = table
    with pytest.raises(ValueError):
        sweep(LocalFileSystem(), f"file://{loc}", refs | {f"file://{loc}/data/gone.parquet"}, NOW,
              data_files={f"file://{loc}/data/ref.parquet", f"file://{loc}/data/gone.parquet"})
    assert (loc / "data" / "old.parquet").exists()


def test_sweep_with_data_files_ok(table):
    loc, refs = table
    got = sweep(LocalFileSystem(), f"file://{loc}", refs, NOW, data_files={f"file://{loc}/data/ref.parquet"})
    assert got["deleted"] == 1


def test_maintain_rejects_foreign_table_before_compaction(monkeypatch):
    calls = []

    class Tbl:
        def location(self):
            return "s3://other-bucket/x"

    class Cat:
        def list_tables(self, ns):
            return [("staged", "t")]

        def load_table(self, name):
            return Tbl()

    class Con:
        def execute(self, sql):
            calls.append(sql)

        def close(self):
            pass

    s = SimpleNamespace(s3_lake_bucket="lake", s3_bucket="raw")
    monkeypatch.setattr(maintenance, "iceberg_catalog", lambda s: Cat())
    monkeypatch.setattr(maintenance, "lake_filesystem", lambda s: None)
    monkeypatch.setattr(maintenance, "connect", lambda s: Con())
    with pytest.raises(ValueError, match="outside the lake bucket"):
        maintenance.maintain(s)
    assert calls == []
