"""Dagster code location: hourly staging (trailing re-stage), daily maintenance, Kuma heartbeat on run success."""

import logging
from datetime import UTC, datetime, timedelta

import httpx
from dagster import (
    AssetExecutionContext,
    Config,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    HourlyPartitionsDefinition,
    MaterializeResult,
    RunsFilter,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    asset,
    define_asset_job,
    in_process_executor,
    run_status_sensor,
    schedule,
)

from vigie.config import Settings
from vigie.lake.catalog import connect, ensure_namespaces
from vigie.lake.maintenance import maintain
from vigie.lake.stage import ensure_tables, stage_hour, trailing_hours

log = logging.getLogger(__name__)

HOURLY = HourlyPartitionsDefinition(start_date="2026-11-16-18:00", timezone="UTC")


def _staged(topic: str):
    @asset(name=f"staged_{topic.split('.')[1]}", partitions_def=HOURLY, group_name="staged")
    def _asset(context: AssetExecutionContext) -> MaterializeResult:
        s = Settings.from_env()
        con = connect(s)
        try:
            ensure_namespaces(con)
            ensure_tables(con)
            inserted = stage_hour(con, topic, context.partition_time_window.start, f"s3://{s.s3_bucket}")
        finally:
            con.close()
        return MaterializeResult(metadata={"inserted": inserted})
    return _asset


staged_ais, staged_adsb, staged_gdelt = (_staged(t) for t in ("raw.ais", "raw.adsb", "raw.gdelt"))

# in-process: one DuckDB at a time in the 2g daemon container, and no concurrent Iceberg commits within a run
stage_job = define_asset_job("stage_job", selection=[staged_ais, staged_adsb, staged_gdelt],
                             partitions_def=HOURLY, executor_def=in_process_executor)


@schedule(cron_schedule="20 * * * *", job=stage_job, execution_timezone="UTC", default_status=DefaultScheduleStatus.RUNNING)
def stage_schedule(context: ScheduleEvaluationContext):
    # re-stage the trailing 6 hours every tick: objects for an hour can land late (archive flush)
    for h in trailing_hours(context.scheduled_execution_time or datetime.now(UTC)):
        key = h.strftime("%Y-%m-%d-%H:%M")
        yield RunRequest(run_key=key, partition_key=key)  # run_key dedupe is per tick


class MaintenanceConfig(Config):
    dry_run: bool = False


@asset(group_name="maintenance")
def lake_maintenance(config: MaintenanceConfig) -> MaterializeResult:
    return MaterializeResult(metadata=maintain(Settings.from_env(), dry_run=config.dry_run))


maintenance_job = define_asset_job("maintenance_job", selection=[lake_maintenance], executor_def=in_process_executor)
maintenance_schedule = ScheduleDefinition(job=maintenance_job, cron_schedule="30 3 * * *", execution_timezone="UTC",
                                          default_status=DefaultScheduleStatus.RUNNING)


@run_status_sensor(run_status=DagsterRunStatus.SUCCESS, monitored_jobs=[stage_job], default_status=DefaultSensorStatus.RUNNING)
def lake_heartbeat(context) -> None:
    """Push only while staging is healthy: one failed hour in the last 75 min keeps Kuma from going green."""
    url = Settings.from_env().kuma_push["lake"]
    if not url:
        return
    failed = context.instance.get_run_records(RunsFilter(
        job_name=stage_job.name, statuses=[DagsterRunStatus.FAILURE],
        updated_after=datetime.now(UTC) - timedelta(minutes=75)), limit=1)
    if failed:
        log.warning("lake heartbeat withheld: stage_job run %s failed recently", failed[0].dagster_run.run_id)
        return
    try:
        httpx.get(url, timeout=10).raise_for_status()
    except httpx.HTTPError as e:  # never the URL: it carries the push token
        log.warning("lake heartbeat push failed: %s %s", type(e).__name__, getattr(getattr(e, "response", None), "status_code", ""))


defs = Definitions(
    assets=[staged_ais, staged_adsb, staged_gdelt, lake_maintenance],
    jobs=[stage_job, maintenance_job],
    schedules=[stage_schedule, maintenance_schedule],
    sensors=[lake_heartbeat],
)
