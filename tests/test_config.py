from pathlib import Path

import pytest

from vigie.config import Settings, load_regions


def write(tmp_path, body):
    p = tmp_path / "r.yaml"
    p.write_text(body)
    return p


def test_load_default_regions():
    regions = load_regions(Path("config/regions.yaml"))
    assert {r.name for r in regions} == {"red_sea", "baltic", "taiwan_strait"}
    assert all(p[2] <= 250 for r in regions for p in r.adsb_points)
    assert regions[0].bbox == (10.0, 32.0, 30.0, 52.0)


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
    s = Settings.from_env()
    assert s.kafka_bootstrap == "rp:9092"
    assert s.kuma_push == {"ais": "https://kuma/push/a", "adsb": None, "gdelt": None, "archive": None}
    assert s.adsb_poll_s == 45 and s.mil_poll_s == 15 and s.s3_bucket == "vigie-raw"
