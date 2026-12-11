import os
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import respx

pytest.importorskip("dagster")  # lake group only

from dagster import DagsterInstance, Definitions, build_schedule_context, build_sensor_context

from vigie.lake.defs import lake_failure_alert, defs, lake_heartbeat, stage_schedule

URL = "https://kuma.example/api/push/x"


def test_defs_load():
    Definitions.validate_loadable(defs)


def test_schedule_trailing_window():
    ctx = build_schedule_context(scheduled_execution_time=datetime(2026, 11, 20, 18, 20, tzinfo=UTC),
                                 repository_def=defs.get_repository_def())
    reqs = stage_schedule.evaluate_tick(ctx).run_requests
    assert [r.partition_key for r in reqs] == [f"2026-11-20-{h}:00" for h in range(17, 11, -1)]


@pytest.fixture
def tick(monkeypatch, tmp_path):
    monkeypatch.setenv("DBT_BUILD_PATH", str(tmp_path / ".build" / "modeled.duckdb"))
    import vigie.lake.defs as d

    class Con:
        def close(self):
            pass
    for name in ("connect", "ensure_namespaces", "ensure_tables"):
        monkeypatch.setattr(d, name, lambda *a, **k: Con())
    for name in ("reconciles", "no_duplicate_offsets", "volume_ok"):
        monkeypatch.setattr(d, name, lambda *a, **k: True)
    monkeypatch.setattr(d, "has_stage_log", lambda *a, **k: True)
    monkeypatch.setattr(d, "minute_gaps", lambda *a, **k: [])
    monkeypatch.setattr(d, "ais_schema_drift", lambda *a, **k: {})
    monkeypatch.setattr(d, "load_ais_baseline", lambda: {})
    repo = defs.get_repository_def()
    inst = DagsterInstance.ephemeral()
    state = {"cursor": lake_heartbeat.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo)).cursor}

    alert = {"cursor": lake_failure_alert.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo)).cursor}

    def run(job_name, fail=False):
        def stage(*a, **k):
            if fail:
                raise RuntimeError("boom")
            return {"t": 1}
        monkeypatch.setattr(d, "stage_hour", stage)

        def maintain(*a, **k):
            if fail:
                raise RuntimeError("boom")
            return {}
        monkeypatch.setattr(d, "maintain", maintain)

        def dbt_cli(self, args, **k):  # no real dbt: fail, or leave a build file for the rename
            class Inv:
                def stream(self):
                    if fail:
                        raise RuntimeError("dbt build failed")
                    Path(os.environ["DBT_BUILD_PATH"]).write_bytes(b"x")
                    yield from ()
            return Inv()
        monkeypatch.setattr(d.DbtCliResource, "cli", dbt_cli)
        kw = {"partition_key": "2026-11-20-12:00"} if job_name == "stage_job" else {}
        repo.get_job(job_name).execute_in_process(instance=inst, raise_on_error=False, **kw)
        state["cursor"] = lake_heartbeat.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo, cursor=state["cursor"])).cursor
        alert["cursor"] = lake_failure_alert.evaluate_tick(build_sensor_context(instance=inst, repository_def=repo, cursor=alert["cursor"])).cursor
    return run


@pytest.fixture
def kuma(monkeypatch):
    """Route for the push URL; every other request fails the test (assert_all_mocked)."""
    monkeypatch.setenv("KUMA_PUSH_LAKE", URL + "?status=up&msg=OK&ping=")
    with respx.mock(assert_all_called=False) as m:
        yield m.get(URL).mock(return_value=httpx.Response(200))


def pushes(kuma):
    return [dict(c.request.url.params) for c in kuma.calls]


def test_heartbeat_on_success(tick, kuma):
    tick("stage_job")
    assert kuma.call_count == 1


def test_heartbeat_withheld_after_recent_failure(tick, kuma):
    tick("stage_job", fail=True)
    tick("stage_job")
    assert [p["status"] for p in pushes(kuma)] == ["down"]


def test_stage_failure_pushes_down(tick, kuma):
    tick("stage_job", fail=True)
    assert pushes(kuma) == [{"status": "down", "msg": "stage_job failed", "ping": ""}]


def test_heartbeat_ignores_maintenance(tick, kuma):
    tick("maintenance_job")
    assert kuma.call_count == 0


def test_heartbeat_push_error_does_not_raise(tick, kuma):
    kuma.mock(return_value=httpx.Response(404, json={"ok": False, "msg": "Monitor is not active"}))
    tick("stage_job")
    assert kuma.call_count == 1


def test_heartbeat_unset_url(tick, kuma, monkeypatch):
    monkeypatch.delenv("KUMA_PUSH_LAKE")
    tick("stage_job")
    assert kuma.call_count == 0


def test_error_check_blocks_heartbeat(tick, kuma, monkeypatch):
    import vigie.lake.defs as d

    monkeypatch.setattr(d, "reconciles", lambda *a, **k: False)
    tick("stage_job")
    assert [p["status"] for p in pushes(kuma)] == ["down"]


def test_warn_check_does_not_block_heartbeat(tick, kuma, monkeypatch):
    import vigie.lake.defs as d

    monkeypatch.setattr(d, "volume_ok", lambda *a, **k: False)
    monkeypatch.setattr(d, "minute_gaps", lambda *a, **k: [(datetime(2026, 11, 20, 12, 12, tzinfo=UTC), datetime(2026, 11, 20, 12, 20, tzinfo=UTC))])
    tick("stage_job")
    assert kuma.call_count == 1


def test_dbt_schedule_daily():
    from vigie.lake.defs import dbt_schedule

    assert (dbt_schedule.cron_schedule, dbt_schedule.execution_timezone, dbt_schedule.job_name) == ("0 2 * * *", "UTC", "dbt_job")


def test_dbt_failure_pushes_down(tick, kuma):
    tick("dbt_job", fail=True)
    assert pushes(kuma) == [{"status": "down", "msg": "dbt_job failed", "ping": ""}]


def test_dbt_success_pushes_nothing(tick, kuma):
    tick("dbt_job")
    assert kuma.call_count == 0


def test_heartbeat_withheld_after_dbt_failure(tick, kuma):
    tick("dbt_job", fail=True)
    tick("stage_job")
    assert [p["status"] for p in pushes(kuma)] == ["down"]


def test_heartbeat_resumes_after_dbt_success(tick, kuma):
    tick("dbt_job", fail=True)
    tick("dbt_job")
    tick("stage_job")
    assert [p["status"] for p in pushes(kuma)] == ["down", "up"]


def test_heartbeat_unaffected_without_dbt_runs(tick, kuma):
    tick("stage_job")
    assert [p["status"] for p in pushes(kuma)] == ["up"]


def test_dbt_failure_push_error_does_not_raise(tick, kuma):
    kuma.mock(side_effect=httpx.ConnectError("refused"))
    tick("dbt_job", fail=True)
    assert kuma.call_count == 1


def test_maintenance_failure_pushes_down(tick, kuma):
    tick("maintenance_job", fail=True)
    assert pushes(kuma) == [{"status": "down", "msg": "maintenance_job failed", "ping": ""}]


def test_reference_job_wired():
    from vigie.lake.defs import reference_job, reference_schedule

    assert (reference_schedule.cron_schedule, reference_schedule.execution_timezone, reference_schedule.job_name) == ("30 16 * * *", "UTC", "reference_job")
    assert reference_job.name in {j.name for j in lake_failure_alert._monitored_jobs}
    assert reference_job.op_retry_policy.max_retries == 3  # transient fetch/S3 timeouts


def test_history_job_wired():
    from vigie.lake.defs import history_job

    assert history_job.name in {j.name for j in lake_failure_alert._monitored_jobs}
    assert history_job.name not in {s.job_name for s in defs.schedules}
    keys = {k.name for c in defs.asset_checks for k in c.check_keys if k.asset_key.path == ["staged_adsb_history"]}
    assert keys == {"reconciles", "no_duplicate_offsets"}
