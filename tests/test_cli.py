import subprocess
import sys

import pytest


def test_unknown_role_rejected():
    r = subprocess.run([sys.executable, "-m", "vigie", "bogus"], capture_output=True, text=True)
    assert r.returncode == 2
    for role in ("ingest-ais", "ingest-adsb", "ingest-gdelt", "archive"):
        assert role in r.stderr


@pytest.mark.parametrize("args", [["recompute"], ["jamming", "jamming"]])
def test_signal_name_only_with_recompute(args):
    r = subprocess.run([sys.executable, "-m", "vigie", *args], capture_output=True, text=True)
    assert r.returncode == 2 and "recompute role" in r.stderr


def test_s3_fs_strips_scheme():
    from vigie.__main__ import s3_filesystem
    from vigie.config import Settings

    fs = s3_filesystem(Settings(s3_endpoint="https://fsn1.your-objectstorage.com", s3_access_key="a", s3_secret_key="b", s3_region="fsn1"))
    assert fs.region == "fsn1"


def test_httpx_request_logs_silenced(monkeypatch):
    # httpx logs full URLs at INFO, and Kuma push URLs carry their token
    import logging

    import vigie.__main__ as m

    monkeypatch.setattr(sys, "argv", ["vigie", "archive"])
    monkeypatch.setattr(m.asyncio, "run", lambda coro: coro.close())
    m.cli()
    assert logging.getLogger("httpx").level == logging.WARNING  # explicit: root level is INFO in prod
