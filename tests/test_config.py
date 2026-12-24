from pathlib import Path

import pytest

from vigie.config import Settings, load_regions


def write(tmp_path, body):
    p = tmp_path / "r.yaml"
    p.write_text(body)
    return p


def test_load_default_regions():
    regions = load_regions(Path("config/regions.yaml"))
    assert {r.name for r in regions} == {"baltic", "east_med", "black_sea", "taiwan_strait", "hormuz_gulf"}
    assert all(p[2] <= 250 for r in regions for p in r.adsb_points)
    assert regions[0].bbox == (53.5, 9.5, 66.0, 30.5)
    # free AIS has no coverage there (measured 2026-11-16): aircraft-only
    assert {r.name for r in regions if not r.ais} == {"taiwan_strait", "hormuz_gulf"}


def test_ais_defaults_true(tmp_path):
    p = write(tmp_path, "regions:\n  x: {bbox: [10, 32, 30, 52], adsb_points: []}\n")
    assert load_regions(p)[0].ais is True


def test_rejects_inverted_bbox(tmp_path):
    p = write(tmp_path, "regions:\n  x: {bbox: [30, 32, 10, 52], adsb_points: []}\n")
    with pytest.raises(ValueError):
        load_regions(p)


def test_rejects_radius_over_250(tmp_path):
    p = write(tmp_path, "regions:\n  x: {bbox: [10, 32, 30, 52], adsb_points: [[15, 42, 251]]}\n")
    with pytest.raises(ValueError):
        load_regions(p)


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "rp:9092")
    monkeypatch.setenv("KUMA_PUSH_AIS", "https://kuma/push/a")
    monkeypatch.setenv("ADSB_POLL_S", "45")
    monkeypatch.setenv("S3_LAKE_BUCKET", "vigie--lake")
    monkeypatch.setenv("CATALOG_URI", "http://catalog:8181/catalog")
    s = Settings.from_env()
    assert s.kafka_bootstrap == "rp:9092"
    assert s.kuma_push == {"ais": "https://kuma/push/a", "adsb": None, "gdelt": None, "archive": None, "lake": None,
                           "jamming": None, "darkgap": None, "loitering": None, "rendezvous": None, "military": None}
    assert s.s3_lake_bucket == "vigie--lake" and s.catalog_uri == "http://catalog:8181/catalog"
    assert s.adsb_poll_s == 45 and s.mil_poll_s == 60 and s.s3_bucket == "vigie--raw"
