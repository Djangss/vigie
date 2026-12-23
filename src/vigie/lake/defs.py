"""Dagster code location: hourly staging (trailing re-stage), daily dbt modeled layer, daily maintenance,
Kuma heartbeat on run success."""

import logging
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
import yaml
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    Backoff,
    Config,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    HourlyPartitionsDefinition,
    MaterializeResult,
    RetryPolicy,
    RunsFilter,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    asset,
    asset_check,
    define_asset_job,
    in_process_executor,
    run_failure_sensor,
    run_status_sensor,
    schedule,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from vigie.__main__ import s3_filesystem
from vigie.config import Settings
from vigie.lake.catalog import connect, ensure_namespaces
from vigie.lake.checks import (
    ais_schema_drift, has_stage_log, load_ais_baseline, minute_gaps, no_duplicate_offsets, reconciles, topic_tables, volume_ok,
)
from vigie.lake.maintenance import maintain
from vigie.lake.reference import load_snapshot, parse_fred, parse_opensanctions, put_once
from vigie.lake.stage import ensure_tables, stage_hour, trailing_hours

log = logging.getLogger(__name__)

HOURLY = HourlyPartitionsDefinition(start_date="2026-11-16-18:00", timezone="UTC")


def _staged(topic: str, name: str | None = None):
    @asset(name=name or f"staged_{topic.split('.')[1]}", partitions_def=HOURLY, group_name="staged")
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
staged_gps_jamming = _staged("signal.gps_jamming", "staged_signal_gps_jamming")
staged_ais_gap = _staged("signal.ais_gap", "staged_signal_ais_gap")
staged_loitering = _staged("signal.loitering", "staged_signal_loitering")
staged_rendezvous = _staged("signal.rendezvous", "staged_signal_rendezvous")
staged_military_air = _staged("signal.military_air", "staged_signal_military_air")
staged_adsb_history = _staged("history.adsb", "staged_adsb_history")  # one-off gap backfill: run by a Dagster backfill



def _checks(a, topic: str, balance_only: bool = False):
    """Asset checks for one staged asset and its partition. reconciles and no_duplicate_offsets are ERROR and blocking
    (a failed run withholds the Kuma heartbeat); the rest are WARN, UI only."""
    tables = topic_tables(topic)

    def check(name: str, blocking: bool = False):
        def deco(fn):
            @asset_check(asset=a, name=name, blocking=blocking)
            def _c(context: AssetCheckExecutionContext) -> AssetCheckResult:
                hour = datetime.strptime(context.partition_key, "%Y-%m-%d-%H:%M").replace(tzinfo=UTC)
                con = connect(Settings.from_env())
                try:
                    ok, meta = fn(con, hour)
                finally:
                    con.close()
                return AssetCheckResult(passed=ok, metadata=meta,
                                        severity=AssetCheckSeverity.ERROR if blocking else AssetCheckSeverity.WARN)
            return _c
        return deco

    out = [
        check("reconciles", True)(lambda con, h: (reconciles(con, topic, h), {})),
        check("no_duplicate_offsets", True)(lambda con, h: (all(no_duplicate_offsets(con, t, h) for t in tables), {})),
        check("volume_ok")(lambda con, h: (volume_ok(con, topic, h), {} if has_stage_log(con, topic, h) else {"note": "no stage_log row"})),
    ]
    if balance_only:  # history, signals: volume, minute gaps and drift describe a live feed
        return out[:2]
    if topic != "raw.gdelt":  # GDELT publishes every 15 min: minute gaps are meaningless
        out.append(check("minute_gaps")(lambda con, h: (
            not (g := minute_gaps(con, tables, h, topic=topic)), {"gaps": [f"{s:%H:%M}-{e:%H:%M}" for s, e in g]})))
    if topic == "raw.ais":
        out.append(check("ais_schema_drift")(lambda con, h: (
            not (d := ais_schema_drift(con, h, load_ais_baseline(), f"s3://{Settings.from_env().s3_bucket}")), {"drift": d})))
    return out


checks = [c for a, t in ((staged_ais, "raw.ais"), (staged_adsb, "raw.adsb"), (staged_gdelt, "raw.gdelt")) for c in _checks(a, t)]
checks += _checks(staged_adsb_history, "history.adsb", balance_only=True)
checks += _checks(staged_gps_jamming, "signal.gps_jamming", balance_only=True)
checks += _checks(staged_ais_gap, "signal.ais_gap", balance_only=True)
checks += _checks(staged_loitering, "signal.loitering", balance_only=True)
checks += _checks(staged_rendezvous, "signal.rendezvous", balance_only=True)
checks += _checks(staged_military_air, "signal.military_air", balance_only=True)

HOURLY_STAGED = [staged_ais, staged_adsb, staged_gdelt, staged_gps_jamming, staged_ais_gap, staged_loitering, staged_rendezvous,
                 staged_military_air]

# in-process: one DuckDB at a time in the 3g daemon container, and no concurrent Iceberg commits within a run
stage_job = define_asset_job("stage_job", selection=HOURLY_STAGED,
                             partitions_def=HOURLY, executor_def=in_process_executor)
history_job = define_asset_job("history_job", selection=[staged_adsb_history], partitions_def=HOURLY,
                               executor_def=in_process_executor)  # no schedule


@schedule(cron_schedule="20 * * * *", job=stage_job, execution_timezone="UTC", default_status=DefaultScheduleStatus.RUNNING)
def stage_schedule(context: ScheduleEvaluationContext):
    # re-stage the trailing 6 hours every tick: objects for an hour can land late (archive flush)
    hours = [h for h in trailing_hours(context.scheduled_execution_time or datetime.now(UTC), 24) if h >= HOURLY.start]
    keys = [h.strftime("%Y-%m-%d-%H:%M") for h in hours]
    # older hours of the last 24 h only if never staged: every run for them failed while in the window (#9)
    staged = [context.instance.get_materialized_partitions(a.key) for a in HOURLY_STAGED]
    for key in keys[:6] + [k for k in keys[6:] if not all(k in s for s in staged)]:
        yield RunRequest(run_key=key, partition_key=key)  # run_key dedupe is per tick


DBT_PROJECT = DbtProject(project_dir=Path(__file__).parents[3] / "dbt")
if not DBT_PROJECT.manifest_path.exists():  # the image parses at build time; a fresh checkout parses here
    DBT_PROJECT.preparer.prepare(DBT_PROJECT)
DBT_RESOURCE = DbtCliResource(project_dir=DBT_PROJECT, profiles_dir=str(DBT_PROJECT.project_dir),
                              dbt_executable=str(Path(sys.executable).parent / "dbt"))  # venv not on PATH in the image


def build_modeled(context: AssetExecutionContext, dbt: DbtCliResource):
    """Build into DBT_BUILD_PATH, then rename into its parent's parent: readers only ever see a fully tested file."""
    build = Path(os.environ.get("DBT_BUILD_PATH", "/data/lake/.build/modeled.duckdb"))
    final = build.parent.parent / build.name
    if context.is_subset:  # a partial build would replace the whole file with a few models
        raise ValueError("the modeled layer builds all models at once: materialize every dbt asset")
    build.parent.mkdir(parents=True, exist_ok=True)
    for f in (build, Path(f"{build}.wal")):
        f.unlink(missing_ok=True)
    yield from dbt.cli(["build"], context=context).stream()  # raises on any failed model or test: no rename
    if Path(f"{build}.wal").exists():
        raise RuntimeError(f"{build}.wal left after dbt build: not renaming an unflushed file")
    os.replace(build, final)


modeled = dbt_assets(manifest=DBT_PROJECT.manifest_path, project=DBT_PROJECT, name="modeled")(build_modeled)


dbt_job = define_asset_job("dbt_job", selection=[modeled], executor_def=in_process_executor)
dbt_schedule = ScheduleDefinition(job=dbt_job, cron_schedule="0 2 * * *", execution_timezone="UTC",
                                  default_status=DefaultScheduleStatus.RUNNING)


class MaintenanceConfig(Config):
    dry_run: bool = False


@asset(group_name="maintenance")
def lake_maintenance(config: MaintenanceConfig) -> MaterializeResult:
    return MaterializeResult(metadata=maintain(Settings.from_env(), dry_run=config.dry_run))


maintenance_job = define_asset_job("maintenance_job", selection=[lake_maintenance], executor_def=in_process_executor)
maintenance_schedule = ScheduleDefinition(job=maintenance_job, cron_schedule="30 3 * * *", execution_timezone="UTC",
                                          default_status=DefaultScheduleStatus.RUNNING)


REFERENCE = yaml.safe_load((Path(__file__).parents[3] / "config/reference.yaml").read_text())


def _get(url: str) -> str:
    # default httpx agent: FRED's edge hangs or refuses some unknown agents (see ops-log 2026-12-22)
    r = httpx.get(url, follow_redirects=True, timeout=60)
    r.raise_for_status()  # non-200 fails the run, which alerts
    return r.text


def _ingest(s: Settings, today, source: str, table: str, parts: list[tuple[str, str]], parse) -> MaterializeResult:
    """Per part (raw filename, csv text): archive write-once under reference/<source>/dt=, then load one snapshot."""
    fs, archived, rows = s3_filesystem(s), False, []
    for name, text in parts:
        new = put_once(fs, f"{s.s3_bucket}/reference/{source}/dt={today}/{name}", text.encode())
        log.info("%s/%s: %s", source, name, "archived" if new else "already archived")
        archived |= new
        rows += parse(name, text)
    con = connect(s)
    try:
        ensure_namespaces(con)
        inserted = load_snapshot(con, table, rows, today)
    finally:
        con.close()
    return MaterializeResult(metadata={"rows_inserted": inserted, "archived": archived})


@asset(group_name="reference")
def ref_opensanctions() -> MaterializeResult:
    today = datetime.now(UTC).date()
    return _ingest(Settings.from_env(), today, "opensanctions_maritime", "sanctioned_vessel",
                   [("maritime.csv", _get(REFERENCE["opensanctions_url"]))], lambda n, t: parse_opensanctions(t, today))


@asset(group_name="reference")
def ref_fred() -> MaterializeResult:
    today = datetime.now(UTC).date()
    parts = [(f"{i}.csv", _get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={i}")) for i in REFERENCE["fred_series"]]
    return _ingest(Settings.from_env(), today, "fred", "price_series", parts, lambda n, t: parse_fred(t, n.removesuffix(".csv")))


# retries ride out transient fetch/S3 timeouts (2026-11-26 curlCode 28); safe: put_once and load_snapshot skip what exists
reference_job = define_asset_job("reference_job", selection=[ref_opensanctions, ref_fred], executor_def=in_process_executor,
                                 op_retry_policy=RetryPolicy(max_retries=3, delay=120, backoff=Backoff.EXPONENTIAL))
# OpenSanctions publishes about 15:00 UTC and FRED posts the previous day's prices by then
reference_schedule = ScheduleDefinition(job=reference_job, cron_schedule="30 16 * * *", execution_timezone="UTC",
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
    # a stale modeled layer keeps Kuma down until the next dbt_job success
    last_dbt = context.instance.get_run_records(RunsFilter(
        job_name=dbt_job.name, statuses=[DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE]), limit=1)
    if last_dbt and last_dbt[0].dagster_run.status == DagsterRunStatus.FAILURE:
        log.warning("lake heartbeat withheld: latest dbt_job run %s failed", last_dbt[0].dagster_run.run_id)
        return
    _push(url)


def _push(url: str, **params: str) -> None:
    """GET the Kuma push URL, `params` replacing its query keys of the same name. Errors are logged, never raised."""
    if params:
        u = urlsplit(url)
        q = [(k, v) for k, v in parse_qsl(u.query, keep_blank_values=True) if k not in params]
        url = urlunsplit(u._replace(query=urlencode(q + list(params.items()))))
    try:
        httpx.get(url, timeout=10).raise_for_status()
    except httpx.HTTPError as e:  # never the URL: it carries the push token
        log.warning("lake push failed: %s %s", type(e).__name__, getattr(getattr(e, "response", None), "status_code", ""))


@run_failure_sensor(monitored_jobs=[stage_job, dbt_job, maintenance_job, reference_job, history_job], default_status=DefaultSensorStatus.RUNNING)
def lake_failure_alert(context) -> None:
    """A failed run goes DOWN at once instead of waiting out the push interval (stage) or staying silent (dbt, maintenance)."""
    url = Settings.from_env().kuma_push["lake"]
    if url:
        _push(url, status="down", msg=f"{context.dagster_run.job_name} failed")


defs = Definitions(
    assets=[*HOURLY_STAGED, staged_adsb_history, modeled, lake_maintenance, ref_opensanctions, ref_fred],
    asset_checks=checks,
    jobs=[stage_job, dbt_job, maintenance_job, reference_job, history_job],
    schedules=[stage_schedule, dbt_schedule, maintenance_schedule, reference_schedule],
    resources={"dbt": DBT_RESOURCE},
    sensors=[lake_heartbeat, lake_failure_alert],
)
