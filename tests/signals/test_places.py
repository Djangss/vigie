from pathlib import Path

import h3
import pytest

from vigie.signals.places import Places, load_places

SEA = (57.0, 19.0)
CELL = h3.latlng_to_cell(*SEA, 6)
NEXT = sorted(set(h3.grid_disk(CELL, 1)) - {CELL})
FAR = sorted(set(h3.grid_disk(CELL, 2)) - set(h3.grid_disk(CELL, 1)))[0]


@pytest.mark.parametrize(("km", "masked"), [(9.5, True), (10.5, False)])
def test_port_radius(km, masked):
    p = Places([(1, SEA[0] + km / 111.2, SEA[1]), (2, 60.0, 19.0)], {})
    assert p.masked(*SEA) is masked
    assert p.nearest_port(*SEA) == {"wpi_number": 1, "port_km": pytest.approx(km, abs=0.05)}


def test_port_east_of_the_vessel():  # a degree of longitude is short up north
    assert Places([(1, 65.0, 19.2)], {}).masked(65.0, 19.0)  # 9.4 km
    assert not Places([(1, 65.0, 19.22)], {}).masked(65.0, 19.0)


@pytest.mark.parametrize(("cell", "vessels", "masked"), [(CELL, 3, True), (NEXT[0], 3, True), (CELL, 2, False), (FAR, 9, False)])
def test_habitual_stop_here_or_next_to_it(cell, vessels, masked):
    assert Places([], {cell: (vessels, 50)}).masked(*SEA) is masked


def test_confidence_from_vessel_days_heard_around():
    assert Places([], {CELL: (0, 12), NEXT[0]: (0, 8)}).confidence(*SEA) == {"confidence": "normal", "reason": None, "vessel_days_heard": 20}
    assert Places([], {CELL: (0, 19), FAR: (0, 50)}).confidence(*SEA) == {
        "confidence": "low", "reason": "area_rarely_observed", "vessel_days_heard": 19}


def test_shipped_files():
    p = load_places()
    assert len(p.ports) > 400 and len(p.cells) > 1000
    assert all(h3.get_resolution(c) == 6 for c in p.cells)
    assert p.masked(54.3994, 18.6747)  # Gdansk
    assert Path("dbt/seeds/dim_port.csv").read_text().count("\n") == len(p.ports) + 1
