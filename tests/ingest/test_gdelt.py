import io
import json
import zipfile

import httpx
import pytest

from tests.fakes import MemorySink
from vigie.config import Settings
from vigie.heartbeat import Heartbeat
from vigie.ingest.gdelt import LASTUPDATE_URL, ingest_once, iter_export_rows, parse_lastupdate

EXPORT = "http://data.gdeltproject.org/gdeltv2/20261116120000.export.CSV.zip"  # as listed by lastupdate
EXPORT_GCS = "https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/20261116120000.export.CSV.zip"
LASTUPDATE = f"1 a {EXPORT}\n2 b http://data.gdeltproject.org/gdeltv2/20261116120000.mentions.CSV.zip\n"


def make_zip(text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("20261116120000.export.CSV", text)
    return buf.getvalue()


ZIP = make_zip("111\t20261116\tUSA\n222\t20261116\tRUS\n")


def test_parse_lastupdate():
    assert parse_lastupdate(LASTUPDATE) == EXPORT
    assert parse_lastupdate("garbage") is None


def test_iter_export_rows():
    assert list(iter_export_rows(ZIP)) == [["111", "20261116", "USA"], ["222", "20261116", "RUS"]]


def test_iter_export_rows_corrupt():
    with pytest.raises(zipfile.BadZipFile):
        list(iter_export_rows(b"not a zip"))


async def cycle(tmp_path, sink):
    async with httpx.AsyncClient() as client:
        return await ingest_once(Settings(state_dir=tmp_path), sink, Heartbeat(None), client)


async def test_same_file_not_ingested_twice(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).respond(200, text=LASTUPDATE)
    respx_mock.get(EXPORT_GCS).respond(200, content=ZIP)
    sink = MemorySink()
    await cycle(tmp_path, sink)
    await cycle(tmp_path, sink)
    assert [k for _, k, _ in sink.sent] == [b"111", b"222"]
    assert json.loads(sink.sent[0][2])["payload"] == {"file": EXPORT, "row": ["111", "20261116", "USA"]}
    assert (tmp_path / "gdelt_last.txt").read_text() == EXPORT


async def test_corrupt_zip_keeps_state(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).respond(200, text=LASTUPDATE)
    respx_mock.get(EXPORT_GCS).respond(200, content=b"broken")
    sink = MemorySink()
    await cycle(tmp_path, sink)
    assert sink.sent == [] and not (tmp_path / "gdelt_last.txt").exists()


async def test_export_404_keeps_state(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).respond(200, text=LASTUPDATE)
    respx_mock.get(EXPORT_GCS).respond(404)
    await cycle(tmp_path, MemorySink())
    assert not (tmp_path / "gdelt_last.txt").exists()


async def test_lastupdate_down_survives(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).mock(side_effect=httpx.ConnectError("down"))
    await cycle(tmp_path, MemorySink())  # no exception


class FailingFlushSink(MemorySink):
    async def flush(self):
        raise RuntimeError("broker down")


async def test_state_not_written_if_delivery_fails(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).respond(200, text=LASTUPDATE)
    respx_mock.get(EXPORT_GCS).respond(200, content=ZIP)
    with pytest.raises(RuntimeError):
        await cycle(tmp_path, FailingFlushSink())
    assert not (tmp_path / "gdelt_last.txt").exists()


def test_gcs_url_bypasses_cdn():
    from vigie.ingest.gdelt import gcs_url
    assert gcs_url("http://data.gdeltproject.org/gdeltv2/x.export.CSV.zip") == "https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/x.export.CSV.zip"
    assert LASTUPDATE_URL == "https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/lastupdate.txt"


async def test_export_fetched_from_gcs_and_state_keeps_listed_url(respx_mock, tmp_path):
    respx_mock.get(LASTUPDATE_URL).respond(200, text=LASTUPDATE)
    route = respx_mock.get(EXPORT_GCS).respond(200, content=ZIP)
    sink = MemorySink()
    await cycle(tmp_path, sink)
    assert route.call_count == 1 and len(sink.sent) == 2
    assert (tmp_path / "gdelt_last.txt").read_text() == EXPORT
    assert json.loads(sink.sent[0][2])["payload"]["file"] == EXPORT
