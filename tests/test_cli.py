import subprocess
import sys


def test_unknown_role_rejected():
    r = subprocess.run([sys.executable, "-m", "vigie", "bogus"], capture_output=True, text=True)
    assert r.returncode == 2
    for role in ("ingest-ais", "ingest-adsb", "ingest-gdelt", "archive"):
        assert role in r.stderr


def test_s3_fs_strips_scheme():
    from vigie.__main__ import s3_filesystem
    from vigie.config import Settings

    fs = s3_filesystem(Settings(s3_endpoint="https://fsn1.your-objectstorage.com", s3_access_key="a", s3_secret_key="b", s3_region="fsn1"))
    assert fs.region == "fsn1"
