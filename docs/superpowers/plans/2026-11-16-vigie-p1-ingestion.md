# Vigie P1 — Live Ingestion & Raw Archive Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Get AIS, ADS-B and GDELT flowing 24/7 on the Oracle node into Redpanda and an immutable raw Parquet archive on Hetzner Object Storage, with freshness alerts, then measure 48 h of real volume.

**Architecture:** One Python package `vigie`, one container image, one process per role (`ingest-ais`, `ingest-adsb`, `ingest-gdelt`, `archive`). Ingestors do no parsing beyond extracting a key: they wrap each raw source message in a versioned JSON envelope and produce it to a Redpanda topic. The archiver consumes all raw topics and writes hourly-partitioned Parquet to object storage, committing offsets only after a successful write (at-least-once). Freshness is pushed to the existing Uptime Kuma on Hetzner, which alerts via ntfy.

**Tech Stack:** Python 3.12, uv, aiokafka, websockets, httpx, pyarrow (S3FileSystem), PyYAML, pytest + pytest-asyncio + respx; Redpanda (single node, Docker); Docker Compose; Terraform (existing, `infra/oracle/`).

**Spec:** `docs/superpowers/specs/2026-11-16-vigie-design.md`

## Global Constraints

- Budget ceiling ~€12/month; Oracle resources must stay inside Always Free (A1 2 OCPU / 12 GB, 200 GB total block). Budget alert `vigie-guard` already set.
- Raw layer is immutable and kept for the whole run; it is the system of record (Hetzner Object Storage), not the Oracle volume.
- Free/open sources only; no redistribution of raw feeds. ODbL attribution for adsb.lol.
- Scope: state/military assets, commercial shipping, area-level signals. Never add filters or features targeting private individuals.
- Focus regions (spec §6, measured coverage): Baltic, Eastern Mediterranean, Black Sea + Bosporus (ships + aircraft); Taiwan Strait, Hormuz/Gulf (aircraft-only, `ais: false`).
- Memory budget on node: Redpanda `--memory 2G --smp 1`; each Python service `mem_limit: 256m`.
- Redpanda topic retention: 7 days and 6 GiB per partition (54 GiB max across 3 topics x 3 partitions; local disk is scratch, archive is truth).
- Secrets only in `deploy/.env` (gitignored) and `infra/oracle/terraform.tfvars` (gitignored). Never committed, never logged.
- Commits: Conventional Commits, no Claude attribution lines.
- Raw envelope is versioned (`"v": 1`); any change to it bumps `v`.

## Review Focus

1. aisstream closes the socket, sends `{"error": ...}`, or goes silent → ingestor reconnects with capped exponential backoff (1 s → 60 s) and a silent socket (no message for 120 s) is treated as dead. Owner: Task 3.
2. adsb.lol returns 429/5xx or times out → that poll is skipped, backoff applied, loop continues; never crash-loops. Owner: Task 4.
3. Source schema drift (unknown AIS `MessageType`, aircraft without `hex`, malformed JSON) → message is still archived raw with `key=None`; nothing is dropped for being unexpected. Owner: Tasks 3, 4.
4. Archiver dies mid-batch or the S3 write fails → offsets are not committed; on restart the batch is rewritten (duplicates allowed, loss not). Owner: Task 6.
5. GDELT `lastupdate.txt` unchanged, export 404, or corrupt zip → no duplicate ingestion of the same file, no crash; retried next cycle. Owner: Task 5.

---

## Prerequisites (human, before Task 8)

- [ ] Oracle instance up (retry loop running: `infra/oracle/apply.log`).
- [ ] Hetzner Console → Object Storage: create bucket `vigie-raw` (region fsn1 or nbg1), create S3 credentials. Put endpoint + keys in `deploy/.env`.
- [ ] aisstream.io: sign in with GitHub, create API key → `AISSTREAM_API_KEY` in `deploy/.env`.
- [ ] Tailscale: create a reusable, pre-approved auth key for the node.
- [ ] Uptime Kuma (Hetzner): create 4 **Push** monitors (`vigie-ais`, `vigie-adsb`, `vigie-gdelt`, `vigie-archive`), heartbeat interval 300 s (`vigie-gdelt`: 1200 s, GDELT publishes every 15 min), ntfy notification attached. Put push URLs in `deploy/.env`.

---

### Task 1: Repo, envelope, regions config

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `README.md` (one paragraph + ODbL attribution line), `src/vigie/__init__.py`, `src/vigie/envelope.py`, `src/vigie/config.py`, `config/regions.yaml`
- Test: `tests/test_envelope.py`, `tests/test_config.py`

**Interfaces:**
- Produces:
  - `TOPICS: dict[str, str] = {"ais": "raw.ais", "adsb": "raw.adsb", "gdelt": "raw.gdelt"}` in `envelope.py`
  - `make_envelope(source: str, payload: Any, now: datetime | None = None) -> bytes` — UTF-8 JSON `{"v": 1, "source": str, "ingested_at": "<ISO8601 UTC, Z suffix, ms precision>", "payload": payload}`
  - `@dataclass(frozen=True) Region(name: str, bbox: tuple[float, float, float, float], adsb_points: tuple[tuple[float, float, int], ...])` — bbox = `(lat_min, lon_min, lat_max, lon_max)`, point = `(lat, lon, radius_nm)`
  - `load_regions(path: Path) -> list[Region]` — raises `ValueError` if lat_min ≥ lat_max, lon_min ≥ lon_max, or any radius > 250
  - `@dataclass Settings` with `from_env() -> Settings`; fields: `kafka_bootstrap="localhost:9092"`, `aisstream_api_key: str | None`, `s3_endpoint`, `s3_access_key`, `s3_secret_key`, `s3_bucket="vigie-raw"`, `kuma_push: dict[str, str | None]` (keys `ais|adsb|gdelt|archive` from `KUMA_PUSH_AIS` …), `state_dir=Path("/data/state")`, `adsb_poll_s=30`, `mil_poll_s=15`, `regions_path=Path("config/regions.yaml")`

- [ ] **Step 1: Init repo and GitHub tracking**

```bash
cd ~/Project/vigie && git init -b main
gh repo create Djangss/vigie --private --source . --description "OSINT movement intelligence: ADS-B/AIS/GDELT lakehouse + agents"
gh issue create -R Djangss/vigie -t "P1: live ingestion & raw archive" -b "Spec: docs/superpowers/specs/2026-11-16-vigie-design.md. Plan: docs/superpowers/plans/2026-11-16-vigie-p1-ingestion.md. Done when all 4 Kuma monitors are green for 48 h and the volume report is committed."
git switch -c <issue#>-p1-ingestion
```
Add the issue to the user's GitHub Project (`gh project item-add`); if none fits, ask the user which project. `infra/oracle/.gitignore` already covers tfstate/tfvars; root `.gitignore` adds `deploy/.env`, `.venv/`, `__pycache__/`, `*.parquet`.

- [ ] **Step 2: Write failing tests**

```python
# tests/test_envelope.py
def test_envelope_shape():
    now = datetime(2026, 11, 16, 12, 0, 0, 123000, tzinfo=UTC)
    env = json.loads(make_envelope("ais", {"a": 1}, now))
    assert env == {"v": 1, "source": "ais", "ingested_at": "2026-11-16T12:00:00.123Z", "payload": {"a": 1}}

def test_envelope_keeps_string_payload_verbatim():
    assert json.loads(make_envelope("gdelt", "x\ty"))["payload"] == "x\ty"

# tests/test_config.py
def test_load_default_regions():
    regions = load_regions(Path("config/regions.yaml"))
    assert {r.name for r in regions} == {"red_sea", "baltic", "taiwan_strait"}
    assert all(p[2] <= 250 for r in regions for p in r.adsb_points)

def test_rejects_inverted_bbox(tmp_path):  # lat_min > lat_max
    ...write yaml with bbox [30, 32, 10, 52]...
    with pytest.raises(ValueError): load_regions(tmp_path / "r.yaml")

def test_rejects_radius_over_250(tmp_path): ...
```

- [ ] **Step 3: Run** `uv run pytest -q` → FAIL (imports missing).

- [ ] **Step 4: Implement** `envelope.py`, `config.py`, and `config/regions.yaml` with these exact values:

```yaml
regions:
  red_sea:        {bbox: [10.0, 32.0, 30.0, 52.0],
                   adsb_points: [[15.0, 42.0, 250], [13.0, 48.0, 250], [22.0, 38.0, 250], [27.5, 34.0, 250]]}
  baltic:         {bbox: [53.5, 9.5, 66.0, 30.5],
                   adsb_points: [[55.0, 15.0, 250], [58.0, 20.0, 250], [60.0, 25.0, 250], [63.0, 20.0, 250]]}
  taiwan_strait:  {bbox: [20.0, 115.0, 27.0, 125.0],
                   adsb_points: [[24.0, 120.0, 250]]}
```

- [ ] **Step 5: Run** `uv run pytest -q` → all pass.
- [ ] **Step 6: Commit** `feat: envelope, settings and focus regions`

---

### Task 2: Sink and heartbeat

**Files:**
- Create: `src/vigie/bus.py`, `src/vigie/heartbeat.py`
- Test: `tests/test_heartbeat.py`, `tests/fakes.py`

**Interfaces:**
- Consumes: `Settings` (Task 1)
- Produces:
  - `class Sink(Protocol): async def send(self, topic: str, key: bytes | None, value: bytes) -> None`
  - `class KafkaSink(Sink)`: `__init__(bootstrap: str)`, `async start()`, `async stop()`; wraps `aiokafka.AIOKafkaProducer(acks="all", enable_idempotence=True, compression_type="zstd", linger_ms=200)`. `send` awaits delivery (so a dead broker surfaces as an exception, not silent loss).
  - `tests/fakes.py: class MemorySink(Sink)` with `.sent: list[tuple[str, bytes | None, bytes]]`
  - `class Heartbeat`: `__init__(url: str | None, every_s: float = 60, client: httpx.AsyncClient | None = None)`, `beat() -> None` (marks activity), `async run() -> None` (loop: every `every_s`, GET `url` only if `beat()` was called since last push; no-op forever if `url` is None; HTTP errors logged, never raised)

- [ ] **Step 1: Write failing tests** (respx mocks the Kuma URL)

```python
async def test_pushes_only_after_activity(respx_mock):
    route = respx_mock.get("https://kuma/push/x").respond(200)
    hb = Heartbeat("https://kuma/push/x", every_s=0.01)
    task = asyncio.create_task(hb.run()); await asyncio.sleep(0.05)
    assert route.call_count == 0
    hb.beat(); await asyncio.sleep(0.05); task.cancel()
    assert route.call_count == 1

async def test_kuma_down_does_not_raise(respx_mock):
    respx_mock.get("https://kuma/push/x").respond(503)
    hb = Heartbeat("https://kuma/push/x", every_s=0.01); hb.beat()
    task = asyncio.create_task(hb.run()); await asyncio.sleep(0.05)
    assert not task.done(); task.cancel()
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: kafka sink and kuma heartbeat`

---

### Task 3: AIS ingestor (aisstream.io)

**Files:**
- Create: `src/vigie/ingest/__init__.py`, `src/vigie/ingest/ais.py`
- Test: `tests/ingest/test_ais.py`

**Interfaces:**
- Consumes: `make_envelope`, `TOPICS`, `Region`, `Settings`, `Sink`, `Heartbeat`
- Produces:
  - `AIS_URL = "wss://stream.aisstream.io/v0/stream"`
  - `build_subscription(api_key: str, regions: list[Region]) -> dict` → `{"APIKey": key, "BoundingBoxes": [[[lat_min, lon_min], [lat_max, lon_max]], ...]}` (one box per region, order preserved). Verify corner order against aisstream docs at build time; adjust here only.
  - `ais_key(msg: dict) -> bytes | None` → `str(msg["MetaData"]["MMSI"]).encode()`, `None` if missing
  - `async run_ais(settings: Settings, regions: list[Region], sink: Sink, hb: Heartbeat, connect=websockets.connect) -> None` — never returns normally

Behavior: send subscription immediately after connect (aisstream closes the socket if not sent within 3 s). For each frame: if JSON has top-level `"error"` → log, close, reconnect. Otherwise `sink.send(TOPICS["ais"], ais_key(msg), make_envelope("ais", msg))` and `hb.beat()`. Unparseable frame → envelope with the raw string payload, key `None`. Reconnect backoff 1 s doubling to 60 s, reset after 60 s of healthy streaming. No frame for 120 s → reconnect.

- [ ] **Step 1: Write failing tests** (fake `connect` returning an async-iterable fake socket that records `send`)

```python
def test_subscription_boxes():
    sub = build_subscription("k", load_regions(Path("config/regions.yaml")))
    assert sub["APIKey"] == "k"
    assert sub["BoundingBoxes"][0] == [[10.0, 32.0], [30.0, 52.0]]

def test_key_missing_metadata_is_none():
    assert ais_key({"MessageType": "Weird"}) is None

async def test_forwards_messages_and_unknown_types():
    frames = [json.dumps({"MessageType": "PositionReport", "MetaData": {"MMSI": 123}}),
              json.dumps({"MessageType": "BrandNewType"}), "not json"]
    sink = MemorySink(); await run_until_frames_consumed(run_ais, frames, sink)
    assert [k for _, k, _ in sink.sent] == [b"123", None, None]
    assert json.loads(sink.sent[2][2])["payload"] == "not json"

async def test_subscription_sent_first(): ...  # first send on socket is the subscription JSON

async def test_error_frame_triggers_reconnect():  # connect called twice
    ...

async def test_silent_socket_triggers_reconnect():  # patch idle timeout to 0.05 s; connect called ≥ 2
    ...
```
`run_until_frames_consumed` is a test helper in the same file: runs `run_ais` as a task with backoff/timeout constants patched small, cancels once the fake connect has been exhausted.

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: aisstream ingestor with reconnect`

---

### Task 4: ADS-B ingestor (adsb.lol)

**Files:**
- Create: `src/vigie/ingest/adsb.py`
- Test: `tests/ingest/test_adsb.py`

**Interfaces:**
- Consumes: as Task 3
- Produces:
  - `ADSB_BASE = "https://api.adsb.lol"`
  - `adsb_urls(regions: list[Region]) -> list[str]` → one `"{ADSB_BASE}/v2/point/{lat}/{lon}/{radius}"` per adsb_point
  - `MIL_URL = f"{ADSB_BASE}/v2/mil"`
  - `split_aircraft(url: str, body: dict) -> list[tuple[bytes | None, dict]]` → one `(hex.encode() or None, {"url": url, "now": body.get("now"), "ac": ac})` per entry of `body.get("ac") or []`
  - `async run_adsb(settings: Settings, regions: list[Region], sink: Sink, hb: Heartbeat, client: httpx.AsyncClient) -> None`

Behavior: two independent loops: `MIL_URL` every `settings.mil_poll_s`, region points round-robin every `settings.adsb_poll_s` (sequential requests, 1 s apart, to stay polite). Each aircraft → `sink.send(TOPICS["adsb"], key, make_envelope("adsb", record))`, `hb.beat()` once per successful poll. 429 / 5xx / timeout (10 s) → skip, per-URL backoff doubling to 300 s, reset on success. Send header `User-Agent: vigie/0.1 (+https://github.com/Djangss/vigie)`.

- [ ] **Step 1: Write failing tests** (respx)

```python
def test_urls():
    urls = adsb_urls(load_regions(Path("config/regions.yaml")))
    assert urls[0] == "https://api.adsb.lol/v2/point/15.0/42.0/250" and len(urls) == 9

def test_split_handles_missing_hex_and_empty():
    assert split_aircraft("u", {"now": 1, "ac": [{"hex": "ae1234"}, {"flight": "X"}]})[1][0] is None
    assert split_aircraft("u", {"now": 1}) == []

async def test_429_skips_and_continues(respx_mock):  # first call 429, second 200 with 1 ac → 1 message sent, no exception
    ...
```

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: adsb.lol military and region poller`

---

### Task 5: GDELT ingestor

**Files:**
- Create: `src/vigie/ingest/gdelt.py`
- Test: `tests/ingest/test_gdelt.py`

**Interfaces:**
- Consumes: as Task 3
- Produces:
  - `LASTUPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"`
  - `parse_lastupdate(text: str) -> str | None` → URL from the line ending in `.export.CSV.zip`, else `None`
  - `iter_export_rows(zip_bytes: bytes) -> Iterator[list[str]]` → tab-split rows of the single CSV inside (raises `zipfile.BadZipFile` on corruption)
  - `async run_gdelt(settings: Settings, sink: Sink, hb: Heartbeat, client: httpx.AsyncClient) -> None`

Behavior: every 300 s fetch lastupdate. If URL equals the one stored in `settings.state_dir / "gdelt_last.txt"` → nothing. Else download, for each row `sink.send(TOPICS["gdelt"], row[0].encode(), make_envelope("gdelt", {"file": url, "row": row}))`, then write the URL to the state file (write-temp + `os.replace`), then `hb.beat()`. Any fetch error or bad zip → log, leave state untouched, retry next cycle. Global feed, no region filter (filtering happens in the lakehouse).

- [ ] **Step 1: Write failing tests**

```python
def test_parse_lastupdate():
    txt = "1 a http://x/20261116120000.export.CSV.zip\n2 b http://x/20261116120000.mentions.CSV.zip\n"
    assert parse_lastupdate(txt) == "http://x/20261116120000.export.CSV.zip"

async def test_same_file_not_ingested_twice(respx_mock, tmp_path): ...  # two cycles, one zip → rows sent once
async def test_corrupt_zip_keeps_state(respx_mock, tmp_path): ...       # state file absent after bad zip, no exception
async def test_export_404_keeps_state(respx_mock, tmp_path): ...
```
Build the test zip in-memory with `zipfile` (2 tab-separated rows).

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: gdelt 15-min export ingestor`

---

### Task 6: Raw archiver

**Files:**
- Create: `src/vigie/archive.py`
- Test: `tests/test_archive.py`

**Interfaces:**
- Consumes: `TOPICS`, `Settings`, `Heartbeat`
- Produces:
  - `@dataclass Record(topic: str, partition: int, offset: int, key: bytes | None, value: bytes, ingested_at: datetime)` — `ingested_at` parsed from the envelope; falls back to Kafka timestamp if the value is not a valid envelope
  - `object_path(bucket: str, topic: str, ts: datetime, batch_id: str) -> str` → `f"{bucket}/{topic}/dt={ts:%Y-%m-%d}/hour={ts:%H}/{batch_id}.parquet"`
  - `write_batch(fs: pyarrow.fs.FileSystem, bucket: str, records: list[Record]) -> list[str]` → groups by `(topic, dt, hour)`, writes one zstd Parquet file per group, columns `ingested_at: timestamp[ms, UTC]`, `key: string (nullable)`, `value: string`, `partition: int32`, `offset: int64`; returns written paths
  - `async run_archiver(settings: Settings, fs: pyarrow.fs.FileSystem, hb: Heartbeat, consumer_factory: Callable[[Settings], Any] | None = None) -> None` — aiokafka consumer, group `archiver`, `enable_auto_commit=False`, `auto_offset_reset="earliest"`, subscribed to all `TOPICS` values; flush when 50 000 records or 300 s since first record in batch; `write_batch` in a thread (`asyncio.to_thread`), then `commit()`, then `hb.beat()`. Write failure → log, keep batch, retry flush after 30 s; do not commit.

- [ ] **Step 1: Write failing tests** (`pyarrow.fs.LocalFileSystem` + `tmp_path`)

```python
def test_object_path():
    ts = datetime(2026, 11, 16, 7, 5, tzinfo=UTC)
    assert object_path("b", "raw.ais", ts, "id1") == "b/raw.ais/dt=2026-11-16/hour=07/id1.parquet"

def test_write_batch_splits_by_hour(tmp_path):
    recs = [rec("raw.ais", hour=7), rec("raw.ais", hour=8), rec("raw.adsb", hour=7)]
    paths = write_batch(LocalFileSystem(), str(tmp_path), recs)
    assert len(paths) == 3
    t = pq.read_table(paths[0]); assert t.schema.field("offset").type == pa.int64()

def test_non_envelope_value_still_archived(tmp_path): ...  # value b"garbage" → row written, ingested_at from kafka ts

async def test_no_commit_when_write_fails(): ...  # fake consumer + fs that raises → commit never called, batch retained
```
For the last test, `run_archiver` takes an optional `consumer_factory` parameter (default builds `AIOKafkaConsumer`); the test passes a fake with `getmany()` and `commit()`.

- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** `feat: at-least-once raw parquet archiver`

---

### Task 7: CLI, image, compose, local smoke test

**Files:**
- Create: `src/vigie/__main__.py`, `deploy/Dockerfile`, `deploy/compose.yaml`, `deploy/.env.example`, `tests/test_smoke.py`

**Interfaces:**
- Consumes: `run_ais`, `run_adsb`, `run_gdelt`, `run_archiver`, `KafkaSink`, `Heartbeat`, `Settings.from_env`, `load_regions`
- Produces: `python -m vigie {ingest-ais|ingest-adsb|ingest-gdelt|archive}`; S3 via `pyarrow.fs.S3FileSystem(endpoint_override=settings.s3_endpoint, access_key=…, secret_key=…, scheme="https")`

Compose services: `redpanda` (`redpandadata/redpanda`, pin a current version tag; `--smp 1 --memory 2G --overprovisioned --mode dev-container` off in prod, data on `/data/redpanda`), a one-shot `topics` service running `rpk topic create raw.ais raw.adsb raw.gdelt -p 3 -c retention.ms=604800000 -c retention.bytes=6442450944`, then `ingest-ais`, `ingest-adsb`, `ingest-gdelt`, `archive` (same image, `restart: unless-stopped`, `mem_limit: 256m`, `env_file: .env`, `/data/state` volume for gdelt). Dockerfile: `python:3.12-slim`, uv install from lockfile, multi-arch-safe (no x86-only wheels).

- [ ] **Step 1: Write the smoke test** (marker `integration`, skipped unless `VIGIE_IT=1`): starts nothing itself; assumes `docker compose up redpanda topics` on localhost; produces one envelope per topic via `KafkaSink`, runs `run_archiver` with `LocalFileSystem` and flush thresholds patched to 1 record, asserts 3 Parquet files appear under `tmp_path`.
- [ ] **Step 2: Run** `cd deploy && docker compose up -d redpanda topics && cd .. && VIGIE_IT=1 uv run pytest -m integration -q` → FAIL before `__main__`/wiring exists, PASS after.
- [ ] **Step 3: Implement** CLI + Dockerfile + compose + `.env.example` (every var from `Settings`, empty values).
- [ ] **Step 4: Run** `docker compose -f deploy/compose.yaml build` → image builds; smoke test PASS; `uv run pytest -q` all PASS.
- [ ] **Step 5: Commit** `feat: cli, container image and compose stack`

---

### Task 8: Node bootstrap and go-live

**Files:**
- Create: `infra/oracle/bootstrap.sh`
- Modify: `infra/oracle/main.tf` (narrow `ssh_cidr` after Tailscale)

**Interfaces:**
- Consumes: Terraform outputs (instance public IP), Prerequisites, `deploy/`

`bootstrap.sh <ip>` is idempotent and run from THOR over SSH (`ubuntu@<ip>`). It: finds the 150 GB paravirtualized volume by size, `mkfs.ext4` only if it has no filesystem, mounts at `/data` by UUID in `/etc/fstab` with `defaults,_netdev,nofail`; sets `PasswordAuthentication no`, `PermitRootLogin no`; installs `unattended-upgrades`, Docker Engine + compose plugin (Docker apt repo, arm64), Tailscale (`tailscale up --authkey $TS_AUTHKEY --ssh=false --hostname vigie-node`); clones the repo to `/opt/vigie`; copies `deploy/.env` via `scp` (never via git).

- [ ] **Step 1:** Wait for retry loop `== DONE` in `infra/oracle/apply.log`; note IP from `terraform output`.
- [ ] **Step 2:** `TS_AUTHKEY=… ./infra/oracle/bootstrap.sh <ip>`; then run it again → second run makes no changes (idempotency check: no mkfs, no duplicate fstab line: `grep -c /data /etc/fstab` = 1).
- [ ] **Step 3:** `ssh ubuntu@vigie-node 'df -h /data && sudo reboot'`; after reboot `/data` is mounted.
- [ ] **Step 4:** Remove the public TCP 22 ingress rule from the security list (keep UDP 41641 for Tailscale); `terraform apply`; confirm `ssh ubuntu@vigie-node` works over Tailscale and the public IP refuses port 22 (`nc -zv -w5 <ip> 22` fails).
- [ ] **Step 5:** `ssh vigie-node 'cd /opt/vigie/deploy && docker compose up -d --build'`; within 10 min all 4 Kuma monitors are green and `rpk topic describe raw.ais -p` shows growing high watermarks; after 10 min `s3://vigie-raw/raw.ais/dt=<today>/` has Parquet files.
- [ ] **Step 6:** Failure drill: `docker compose stop ingest-ais` → Kuma `vigie-ais` goes red and ntfy notifies within one heartbeat window; `start` → green.
- [ ] **Step 7: Commit** `feat: node bootstrap, ingestion live` and add `infra/` + `deploy/` (minus secrets). Write first entry of `docs/ops-log.md`: go-live timestamp.

---

### Task 9: 48 h volume measurement and engine decision

**Files:**
- Create: `ops/measure_volume.py`, `docs/decisions/0001-stream-processor-and-query-engine.md`
- Test: `tests/test_measure.py`

**Interfaces:**
- Produces: `summarize(objects: list[tuple[str, int]], rows: dict[str, int], hours: float) -> dict[str, dict[str, float]]` → per topic `{"msgs_per_s", "gb_per_day", "projected_gb_to_2027_03_31"}`; CLI lists the bucket via `S3FileSystem`, reads row counts from Parquet metadata (no full reads), prints a markdown table.

- [ ] **Step 1: Failing test**

```python
def test_summarize():
    out = summarize([("b/raw.ais/dt=2026-11-17/hour=00/x.parquet", 2 * 1024**3)], {"raw.ais": 172_800}, hours=48)
    assert out["raw.ais"]["msgs_per_s"] == pytest.approx(1.0)
    assert out["raw.ais"]["gb_per_day"] == pytest.approx(1.0)
```
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Run** → PASS.
- [ ] **Step 5:** After ≥ 48 h live: `uv run python ops/measure_volume.py --hours 48 > docs/volume-2026-11.md`. Also record Redpanda/node peak RAM and CPU (`docker stats --no-stream`, `uptime`).
- [ ] **Step 6:** Write ADR 0001: pick stream processor (Flink vs Bytewax vs Arroyo vs plain consumers) and query engine (DuckDB vs Trino) against measured msgs/s, GB/day and the 12 GB RAM budget; state what number would force a change.
- [ ] **Step 7: Commit** `docs: 48h volume report and ADR 0001`; open PR (`.github/pull_request_template.md` if present else `~/.claude/templates/pr.md`), `Closes #<issue>`.

---

## Roadmap (separate plans, written after P1 lands)

- **P2 Lakehouse:** Iceberg catalog on Hetzner Object Storage, Dagster assets over raw partitions, dbt staged + dimensional models (SCD2 vessel/aircraft identity), data-quality and freshness checks, schema-drift detection on AIS; Terraform for storage/DNS. Static/context sources: OpenSanctions, EIA/FRED, World Port Index; adsb.lol history backfill for focus regions on THOR.
- **P3 Signals:** stream processor from ADR 0001: per-asset state, AIS dark gaps, loitering / rendezvous candidates, military air activity per region, GPS-jamming H3 cells.
- **P4 Agents & evals:** read-only SQL + geo/time + GDELT/sanctions tools via MCP server; analyst agent (cited ranked hypotheses), operator agent (alert-triggered incident summary); ~30-question eval set, target ≥ 90 % cited claims, 0 uncited motive claims; private dashboard behind Hetzner SSO.
- **P5 Measure & publish:** replay load tests 1×/10×/100×, failure injection, post-mortems, cost/month, case study on mcoulet.com.
