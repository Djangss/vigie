from vigie.config import Region


def region_case(regions: list[Region], lat: str, lon: str) -> str:
    """First region (config order) whose bbox contains the point, else 'outside'. Rows are tagged, never dropped."""
    whens = "".join(
        f" WHEN {lat} BETWEEN {a} AND {c} AND {lon} BETWEEN {b} AND {d} THEN '{r.name}'"
        for r in regions
        for a, b, c, d in [r.bbox]
    )
    return f"CASE{whens} ELSE 'outside' END"
