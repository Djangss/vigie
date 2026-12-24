"""Load tests and failure injection on an isolated local stack (docs/load-tests-2026-12.md).

  uv run --group lake python -m ops.loadtest.run                    # every scenario, 3 times: about 3 h
  uv run --group lake python -m ops.loadtest.run 10x broker-15s -n 1
  uv run --group lake python -m ops.loadtest.run --report           # tables from the saved results

One run = a new stack, warm-up, window (with a fault at its start), load until the window is archived, drain, teardown.
Runs never overlap. A result that exists is kept, so an interrupted series resumes."""

import argparse
import csv
import json
import os
import shutil
import subprocess
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

from ops.loadtest.metrics import Row, account, latency, recovery, spread

HERE = Path(__file__).parent
ROOT = HERE.parents[1]
OUT = ROOT / "ops/data/loadtest"  # git-ignored
CGROUP = "/sys/fs/cgroup/system.slice/docker-{}.scope/{}"
SERVICES = ["redpanda", "ingest-ais", "ingest-adsb", "ingest-gdelt", "archive", "jamming", "darkgap"]
SOURCES = ["ais", "adsb", "gdelt"]


@dataclass(frozen=True)
class Scenario:
    scale: float
    window_s: float
    tail_s: float  # load goes on this long, so that the archiver writes the window at its normal pace
    fault: str = "none"
    fault_s: float = 0
    warmup_s: float = 20


# The archiver writes after 10,000 records or 300 s: every 300 s at 1x, 39 s at 10x, 4 s at 100x. A window covers at least one cycle.
SCENARIOS = {
    "1x": Scenario(1, 300, 310),
    "10x": Scenario(10, 120, 60),
    "100x": Scenario(100, 60, 20),
    # warm-up over 60 s: the AIS ingester resets its reconnect backoff after that
    "broker-15s": Scenario(10, 90, 60, "broker", 15, 70),
    "broker-90s": Scenario(10, 200, 60, "broker", 90, 70),
    "cut": Scenario(10, 90, 60, "cut", 20, 70),
    "silent": Scenario(10, 200, 60, "silent", 30, 70),
    "corrupt": Scenario(10, 90, 60, "corrupt", 40, 70),
}


def sh(*cmd: str, env: dict | None = None, check: bool = True) -> str:
    r = subprocess.run(cmd, env={**os.environ, **(env or {})}, text=True, capture_output=True)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(cmd)}\n{r.stdout[-2000:]}{r.stderr[-4000:]}")
    return r.stdout


class Stack:
    def __init__(self, sc: Scenario, out: Path):
        self.env = {"LT_SCALE": str(sc.scale), "LT_FAULT": sc.fault, "LT_FAULT_S": str(sc.fault_s), "LT_OUT": str(out),
                    "LT_USER": f"{os.getuid()}:{os.getgid()}"}
        self.ids: dict[str, str] = {}
        self.peak: Counter = Counter()

    def compose(self, *args: str, check: bool = True) -> str:
        return sh("docker", "compose", "--env-file", "/dev/null", "-f", str(HERE / "compose.yaml"), *args, env=self.env, check=check)

    def up(self) -> None:
        self.compose("up", "-d", "--wait", "redpanda", "s3")
        self.compose("up", "--no-log-prefix", "topics")
        for _ in range(30):  # the S3 gateway answers a little after its container starts
            if "ok" in self.compose("run", "--rm", "--no-deps", "--entrypoint", "sh", "probe-archive", "-c",
                                    "/app/.venv/bin/python /lt/probe.py bucket && echo ok", check=False):
                break
            time.sleep(1)
        else:
            raise RuntimeError("no bucket")
        self.compose("up", "-d", "--no-deps", "source", "probe-broker", "probe-archive", "archive", "jamming", "darkgap")
        time.sleep(5)
        self.compose("up", "-d", "--no-deps", "ingest-ais", "ingest-adsb", "ingest-gdelt")
        self.ids = {s: self.compose("ps", "-aq", "--no-trunc", s).strip() for s in [*SERVICES, "source", "s3", "probe-broker", "probe-archive"]}

    def cgroup(self, service: str, file: str) -> str | None:
        try:
            return Path(CGROUP.format(self.ids[service], file)).read_text()
        except OSError:  # the container is down
            return None

    def sample_memory(self, stop: threading.Event) -> None:
        while not stop.wait(1):
            for s in self.ids:
                self.peak[s] = max(self.peak[s], int(self.cgroup(s, "memory.peak") or 0))

    def cpu_s(self) -> dict[str, float]:
        return {s: int((self.cgroup(s, "cpu.stat") or "usage_usec 0").split()[1]) / 1e6 for s in self.ids}

    def state(self) -> dict[str, dict]:
        out = {}
        for s, i in self.ids.items():
            d = json.loads(sh("docker", "inspect", i))[0]
            out[s] = {"restarts": d["RestartCount"], "running": d["State"]["Running"], "oom_killed": d["State"]["OOMKilled"]}
        return out


def read_rows(path: Path) -> list[Row]:
    with open(path, newline="") as f:
        return [(t, int(p), int(o), s, int(q), int(due), int(seen)) for t, p, o, s, q, due, seen in csv.reader(f)]


def status(out: Path, mode: str) -> int:
    try:
        return json.loads((out / f"{mode}.status").read_text())["offsets"]
    except (OSError, ValueError):
        return 0


def run(sc: Scenario, out: Path) -> dict:
    out.mkdir(parents=True)
    stack, stop = Stack(sc, out), threading.Event()
    load_before = os.getloadavg()
    try:
        stack.up()
        threading.Thread(target=stack.sample_memory, args=(stop,), daemon=True).start()
        time.sleep(sc.warmup_s)
        if not status(out, "broker"):
            raise RuntimeError("nothing reached the broker during the warm-up")
        cpu, start = stack.cpu_s(), time.time()
        end_fault = start + sc.fault_s
        if sc.fault == "broker":
            sh("docker", "kill", stack.ids["redpanda"])
            time.sleep(max(0.0, end_fault - time.time()))
            sh("docker", "start", stack.ids["redpanda"])
            end_fault = time.time()
        elif sc.fault != "none":
            stack.compose("kill", "-s", "SIGUSR1", "source")
        time.sleep(max(0.0, start + sc.window_s - time.time()))
        end = time.time()
        cores = {s: round((v - cpu[s]) / (end - start), 3) for s, v in stack.cpu_s().items()}
        load_during = os.getloadavg()
        time.sleep(sc.tail_s)
        stack.compose("kill", "-s", "SIGUSR2", "source")
        while not (out / "source.json").exists():
            time.sleep(1)
        # the archiver holds up to 9,999 records for 300 s: filler makes it write them now
        stack.compose("exec", "-T", "probe-broker", "/app/.venv/bin/python", "/lt/probe.py", "filler")
        deadline = time.time() + 400
        while status(out, "archive") < status(out, "broker") and time.time() < deadline:
            time.sleep(1)
        time.sleep(3)
        state = stack.state()
    finally:
        stop.set()
        (out / "stack.log").write_text(stack.compose("logs", "--no-color", "-t", check=False))
        stack.compose("down", "-v", "--remove-orphans", "-t", "1", check=False)
    ledger = json.loads((out / "source.json").read_text())
    if sc.fault not in ("none", "broker"):
        start = ledger["fault_at"]
        end_fault = start + sc.fault_s
    broker, archived = read_rows(out / "broker.csv"), read_rows(out / "archive.csv")
    window = (start * 1000, end * 1000)
    in_window = [r for r in broker if window[0] <= r[6] < window[1]]
    result = {
        "scenario": asdict(sc), "window_s": end - start,
        "offered_per_s": {s: n / (ledger["stopped_at"] - ledger["start"][s]) for s, n in ledger["generated"].items()},
        "broker_per_s": len({r[3:5] for r in in_window}) / (end - start),
        "max_send_lag_s": ledger["max_send_lag_s"],
        "to_broker": latency(broker, *window), "to_archive": latency(archived, *window),
        "messages": account(ledger["generated"], ledger["missed"], broker, archived),
        "memory_peak_mib": {s: round(v / 2**20) for s, v in stack.peak.items()}, "cpu_cores": cores, "state": state,
        "load_average": {"before": load_before, "during": load_during},
        "raw_bytes": {s: sum(p.stat().st_size for p in (out / f"raw/raw.{s}").rglob("*.parquet")) for s in SOURCES},
    }
    if sc.fault != "none":
        result["recovery"] = recovery(broker, start * 1000, end_fault * 1000)
        result["archive_resumed_s"] = min((r[6] for r in archived if r[6] >= end_fault * 1000), default=0) / 1000 - end_fault
    if sc.fault == "broker":  # the real staging, to check lost_in_staging
        result["staged"] = check_schema(out / "raw", {}, archived)["valid_staged"]
    if sc.fault == "corrupt":
        result["schema"] = check_schema(out / "raw", ledger["corrupt"], archived)
    return result


def check_schema(raw: Path, corrupt: dict[str, list[int]], archived: list[Row]) -> dict:
    """What the lake makes of the corrupt messages: the real drift check and the real staging, on local DuckDB."""
    from datetime import UTC, datetime

    import duckdb

    from vigie.config import load_regions
    from vigie.lake.checks import AIS_BASELINE, ais_schema_drift, reconciles
    from vigie.lake.stage import ensure_tables, stage_hour

    regions = load_regions(ROOT / "config/regions.yaml")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'; CREATE SCHEMA staged")
    ensure_tables(con, "staged", regions)
    hours = sorted({datetime.strptime("/".join(p.parts[-2:]), "dt=%Y-%m-%d/hour=%H").replace(tzinfo=UTC) for p in raw.glob("raw.*/dt=*/hour=*")})
    drift: dict[str, set[str]] = {}
    balanced = True
    for h in hours:
        for kind, keys in ais_schema_drift(con, h, json.loads(AIS_BASELINE.read_text()), str(raw)).items():
            drift.setdefault(kind, set()).update(keys)
        for s in SOURCES:
            stage_hour(con, f"raw.{s}", h, str(raw), "staged", regions)
            balanced &= reconciles(con, f"raw.{s}", h, "staged")
    kind_of = {("ais" if k not in ("adsb_list_renamed", "gdelt_short_row") else k.split("_")[0], q): k for k, qs in corrupt.items() for q in qs}
    at = {(r[0], r[1], r[2]): kind_of.get((r[3], r[4]), "valid " + r[3]) for r in archived}
    kept = Counter(kind_of[r] for r in {(r[3], r[4]) for r in archived} if r in kind_of)
    staged, no_position = Counter(), Counter()
    for table, topic, position in (("ais_position", "raw.ais", "lat + lon"), ("ais_static", "raw.ais", "0"),
                                   ("adsb_state", "raw.adsb", "lat + lon"), ("gdelt_event", "raw.gdelt", "lat + lon")):
        for p, o, null in con.execute(f"SELECT src_partition, src_offset, {position} IS NULL FROM staged.{table}").fetchall():
            kind = at.get((topic, p, o), "filler")
            staged[kind] += 1
            no_position[kind] += null
    return {"reconciles": balanced, "drift_check": {k: sorted(v) for k, v in drift.items()},
            "kinds": {k: {"sent": len(set(qs)), "archived": kept[k], "staged": staged[k], "staged_without_position": no_position[k]}
                      for k, qs in corrupt.items()},
            "valid_staged": {k: n for k, n in staged.items() if k.startswith("valid")}}


def table(head: list[str], lines: list[list[str]]) -> str:
    return "\n".join("| " + " | ".join(r) + " |" for r in [head, ["---"] + ["---:"] * (len(head) - 1), *lines]) + "\n"


def report(out: Path) -> str:
    runs = {n: [json.loads(p.read_text()) for p in sorted(out.glob(f"{n}-*.json"))] for n in SCENARIOS}
    runs = {n: r for n, r in runs.items() if r}
    load = {n: r for n, r in runs.items() if SCENARIOS[n].fault == "none"}
    fault = {n: r for n, r in runs.items() if SCENARIOS[n].fault != "none"}
    text = ["Median of the runs (minimum to maximum).\n", "### Load\n", table(
        ["Scale", "Runs", "Offered msg/s", "In broker msg/s"], [[n, str(len(r)), spread([sum(x["offered_per_s"].values()) for x in r], 1),
         spread([x["broker_per_s"] for x in r], 1)] for n, r in load.items()])]
    for key, title in (("to_broker", "Latency, source to broker (s)"), ("to_archive", "Latency, source to Parquet object (s)")):
        text += [f"### {title}\n", table(["Scale", "p50", "p95", "p99", "max"], [
            [n, *(spread([x[key]["all"][q] for x in r]) for q in ("p50", "p95", "p99", "max"))] for n, r in load.items()])]
    text += ["### Peak memory (MiB)\n", table(["Service", *runs], [
        [s, *(spread([x["memory_peak_mib"][s] for x in r], 0) for r in runs.values())] for s in SERVICES])]
    text += ["### CPU during the window (cores)\n", table(["Service", *load], [
        [s, *(spread([x["cpu_cores"][s] for x in r]) for r in load.values())] for s in SERVICES])]
    cols = ["generated", "lost_at_source", "lost_before_read", "lost_in_archive", "lost_in_staging", "dup_message", "dup_offset"]
    text += ["### Lost and duplicate messages\n", table(["Scenario", "Source", *cols], [
        [n, s, *(spread([x["messages"][s][c] for x in r], 0) for c in cols)] for n, r in runs.items() for s in SOURCES])]
    text += ["### Real staging against the count\n", table(["Scenario", "Source", "archived - lost_in_staging", "Rows staged"], [
        [n, s, spread([x["messages"][s]["archived"] - x["messages"][s]["lost_in_staging"] for x in r], 0), spread([x["staged"][f"valid {s}"] for x in r], 0)]
        for n, r in fault.items() if "staged" in r[0] for s in SOURCES])]
    text += ["### Recovery, seconds after the end of the fault\n", table(
        ["Scenario", "Source", "First new message in broker", "Backlog cleared", "Next Parquet object"], [
            [n, s, spread([x["recovery"].get(s, {}).get("first") for x in r], 1), spread([x["recovery"].get(s, {}).get("caught_up") for x in r], 1),
             spread([x["archive_resumed_s"] for x in r], 1)] for n, r in fault.items() for s in SOURCES])]
    text += ["### Container restarts\n", table(["Scenario", *SERVICES], [
        [n, *(spread([x["state"][s]["restarts"] for x in r], 0) for s in SERVICES)] for n, r in runs.items()])]
    if "corrupt" in runs:
        r = [x["schema"] for x in runs["corrupt"]]
        text += ["### Corrupt schema\n", table(["Kind", "Sent", "Archived", "Staged", "Staged without position"], [
            [k, *(spread([x["kinds"].get(k, {}).get(c) for x in r], 0) for c in ("sent", "archived", "staged", "staged_without_position"))]
            for k in sorted({k for x in r for k in x["kinds"]})]), "Drift check: " + "; ".join(sorted({json.dumps(x["drift_check"]) for x in r})),
                 "Reconciliation check passes: " + ", ".join(str(x["reconciles"]) for x in r)]
    return "\n".join(text)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario", nargs="*", help=f"default: all of {' '.join(SCENARIOS)}")
    ap.add_argument("-n", "--repeat", type=int, default=3)
    ap.add_argument("--out", type=Path, default=OUT)
    ap.add_argument("--report", action="store_true", help="only print the tables")
    a = ap.parse_args()
    if unknown := set(a.scenario) - set(SCENARIOS):
        ap.error(f"unknown scenario {unknown}")
    if not a.report:
        sh("docker", "build", "-q", "-t", "vigie-loadtest:latest", "-f", str(ROOT / "deploy/Dockerfile"), "--target", "vigie", str(ROOT))
        for i in range(1, a.repeat + 1):  # one round of everything at a time: a busy hour of the PC does not hit one scenario only
            for name in a.scenario or SCENARIOS:
                result, work = a.out / f"{name}-{i}.json", a.out.resolve() / f"{name}-{i}"
                if result.exists():
                    continue
                shutil.rmtree(work, ignore_errors=True)
                print(f"{time.strftime('%H:%M:%S')} {name} run {i}", flush=True)
                result.write_text(json.dumps(run(SCENARIOS[name], work), indent=1))
    print(report(a.out))


if __name__ == "__main__":
    main()
