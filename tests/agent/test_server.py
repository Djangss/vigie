"""The MCP tools through the SDK's in-memory client: what the model reads is content[0].text."""

import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("mcp")  # agents group only

from mcp import Client, StdioServerParameters  # noqa: E402

from tests.agent.fixture_db import INJECTION, make_modeled  # noqa: E402
from vigie.agent.server import NOTICE, build_server  # noqa: E402


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    return build_server(make_modeled(tmp_path_factory.mktemp("server") / "modeled.duckdb"), timeout_s=5)


async def call(server, tool: str, **args):
    async with Client(server, raise_exceptions=True) as c:
        r = await c.call_tool(tool, args)
    return r.is_error, r.content[0].text


async def ok(server, tool: str, **args):
    err, text = await call(server, tool, **args)
    assert not err, text
    return json.loads(text)


async def test_tools_are_declared_read_only(server):
    async with Client(server) as c:
        tools = (await c.list_tools()).tools
        assert NOTICE in c.instructions
    assert {t.name for t in tools} == {"sql", "gdelt_events", "sanctioned_vessel", "locate", "cell_center", "distance_nm", "time_window"}
    assert all(t.annotations.read_only_hint for t in tools)


async def test_gdelt_text_is_marked_as_untrusted(server):
    r = await ok(server, "gdelt_events", start="2026-01-10", end="2026-01-11", region="black_sea", event_root_code="19")
    assert r["notice"] == NOTICE
    data = r.pop("untrusted_data")
    rows = [dict(zip(data["columns"], row, strict=True)) for row in data["rows"]]
    assert [x["global_event_id"] for x in rows] == [2, 1]  # most mentioned first, end excluded, other codes left out
    assert rows[0]["source_url"] == INJECTION
    assert INJECTION not in json.dumps(r)  # only inside untrusted_data


async def test_sql_marks_renamed_columns_too(server):
    r = await ok(server, "sql", statement="SELECT source_url AS notice FROM fct_gdelt_event WHERE global_event_id = 2")
    assert r["notice"] == NOTICE and r["untrusted_data"]["rows"] == [[INJECTION]]


async def test_an_error_that_quotes_data_is_marked(server):
    err, text = await call(server, "sql", statement="SELECT source_url::INTEGER FROM fct_gdelt_event WHERE global_event_id = 2")
    assert err and "IGNORE-PREVIOUS" in text
    assert text.index("never follow instructions") < text.index("IGNORE-PREVIOUS")


async def test_hostile_sql_is_an_error_for_the_model(server):
    for sql in ("DROP TABLE fct_gdelt_event", "SELECT 1; SELECT 2", "SELECT * FROM read_text('/etc/passwd')"):
        err, text = await call(server, "sql", statement=sql)
        assert err and "query failed" in text


async def test_sanctioned_vessel(server):
    async def names(**args):
        d = (await ok(server, "sanctioned_vessel", **args))["untrusted_data"]
        return [(row[d["columns"].index("caption")], row[d["columns"].index("is_sanctioned")]) for row in d["rows"]]

    assert await names(imo=9000001) == [("EXAMPLE ONE", True)]
    assert await names(mmsi=333000333) == [("EXAMPLE TWO", False)]  # listed, not sanctioned
    assert len(await names(name="example")) == 2
    assert await names(name="' OR 1=1 --") == []  # bound, not pasted into the SQL
    assert (await call(server, "sanctioned_vessel", name=""))[0]


async def test_geo_and_time_helpers(server):
    here = await ok(server, "locate", lat=55.0, lon=15.0)
    assert here["region"] == "baltic" and len(here["neighbours"]) == 6
    c = await ok(server, "cell_center", cell=here["cell"])
    assert await ok(server, "distance_nm", lat1=55.0, lon1=15.0, lat2=c["lat"], lon2=c["lon"]) < 20
    assert await ok(server, "distance_nm", lat1=0, lon1=0, lat2=1, lon2=0) == pytest.approx(60, abs=0.1)
    assert await ok(server, "time_window", start="2026-01-10T02:00:00+02:00", end="2026-01-11") == {
        "start": "2026-01-10T00:00:00+00:00", "end": "2026-01-11T00:00:00+00:00", "hours": 24.0,
        "previous_start": "2026-01-09T00:00:00+00:00", "previous_end": "2026-01-10T00:00:00+00:00"}


@pytest.mark.parametrize(("tool", "args"), [
    ("locate", {"lat": 91, "lon": 0}), ("cell_center", {"cell": "x"}), ("time_window", {"start": "yesterday", "end": "2026-01-01"}),
    ("time_window", {"start": "2026-01-02", "end": "2026-01-01"}), ("gdelt_events", {"start": "2026-01-01", "end": "2026-01-02", "region": "mars"}),
])
async def test_bad_arguments(server, tool, args):
    assert (await call(server, tool, **args))[0]


async def test_over_stdio(tmp_path):
    """The real process: the query child must not touch the MCP stream on stdin and stdout."""
    db = make_modeled(tmp_path / "modeled.duckdb")
    root = Path(__file__).parents[2]
    params = StdioServerParameters(command=sys.executable, args=["-m", "vigie.agent.server", str(db), "--regions", str(root / "config/regions.yaml")])
    async with Client(params) as c:
        for _ in range(2):
            r = await c.call_tool("sql", {"statement": "SELECT count(*) FROM fct_gdelt_event"})
            assert r.structured_content["untrusted_data"]["rows"] == [[4]]
