from datetime import UTC, datetime

import httpx
import pytest
import respx

pytest.importorskip("dagster")  # lake group only

from dagster import DagsterInstance, Definitions, build_schedule_context, build_sensor_context, job, op

from vigie.lake.defs import defs, lake_heartbeat, stage_schedule

URL = "https://kuma.example/api/push/x"


def test_defs_load():
    Definitions.validate_loadable(defs)


def test_schedule_trailing_window():
    ctx = build_schedule_context(scheduled_execution_time=datetime(2026, 11, 20, 18, 20, tzinfo=UTC),
                                 repository_def=defs.get_repository_def())
    reqs = stage_schedule.evaluate_tick(ctx).run_requests
    assert [r.partition_key for r in reqs] == [f"2026-11-20-{h}:00" for h in range(17, 11, -1)]


@op
def ok():
    pass


@op
def bad():
    raise RuntimeError("boom")


@job
def good_job():
    ok()


@job
def bad_job():
    bad()


@pytest.fixture
def tick():
    repo = Definitions.merge(defs, Definitions(jobs=[good_job, bad_job])).get_repository_def()
    inst = DagsterInstance.ephemeral()
    state = {"cursor": lake_heartbeat.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo)).cursor}

    def run(j):
        j.execute_in_process(instance=inst, raise_on_error=False)
        state["cursor"] = lake_heartbeat.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo, cursor=state["cursor"])).cursor
    return run


@respx.mock
def test_heartbeat_on_success(tick, monkeypatch):
    monkeypatch.setenv("KUMA_PUSH_LAKE", URL)
    route = respx.get(URL).mock(return_value=httpx.Response(200))
    tick(bad_job)
    assert route.call_count == 0
    tick(good_job)
    assert route.call_count == 1


@respx.mock
def test_heartbeat_push_error_does_not_raise(tick, monkeypatch):
    monkeypatch.setenv("KUMA_PUSH_LAKE", URL)
    route = respx.get(URL).mock(return_value=httpx.Response(404, json={"ok": False, "msg": "Monitor is not active"}))
    tick(good_job)
    assert route.call_count == 1


@respx.mock(assert_all_called=False)
def test_heartbeat_unset_url(tick, monkeypatch):
    monkeypatch.delenv("KUMA_PUSH_LAKE", raising=False)
    route = respx.get(URL)
    tick(good_job)
    assert route.call_count == 0
