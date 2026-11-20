from datetime import UTC, datetime

import pytest

from ops.measure_volume import in_window, summarize


def test_summarize():
    base = datetime(2027, 3, 30, 23, 59, tzinfo=UTC)  # exactly 1 day before the end
    out = summarize([("b/raw.ais/dt=2026-11-17/hour=00/x.parquet", 2 * 1024**3)], {"raw.ais": 172_800}, hours=48, base=base)
    assert out["raw.ais"]["msgs_per_s"] == pytest.approx(1.0)
    assert out["raw.ais"]["gb_per_day"] == pytest.approx(1.0)
    assert out["raw.ais"]["projected_gb_to_2027_03_31"] == pytest.approx(1.0)


def test_in_window_drops_old_and_partial_hours():
    end = datetime(2026, 11, 20, 18, tzinfo=UTC)
    assert in_window("b/raw.ais/dt=2026-11-18/hour=18/x.parquet", end, 48)
    assert in_window("b/raw.ais/dt=2026-11-20/hour=17/x.parquet", end, 48)
    assert not in_window("b/raw.ais/dt=2026-11-18/hour=17/x.parquet", end, 48)
    assert not in_window("b/raw.ais/dt=2026-11-20/hour=18/x.parquet", end, 48)
    assert not in_window("b/raw.ais/other.parquet", end, 48)
