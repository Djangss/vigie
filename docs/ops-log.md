# Vigie ops log

Running record of the data node: go-live, incidents, drills, changes. Newest entries at the bottom.
Times are UTC.

## 2026-11-16 18:06 — Go-live

- Node: Oracle A1 `vigie-node` (eu-paris-1), bootstrapped with `infra/oracle/bootstrap.sh`;
  admin over Tailscale only, public port 22 closed in Terraform.
- Stack: `deploy/compose.yaml` (Redpanda + ingest-ais, ingest-adsb, ingest-gdelt, archive).
- Kuma push monitors `vigie-ais`, `vigie-adsb`, `vigie-archive` (300 s) and `vigie-gdelt`
  (1200 s) resumed, all routed to ntfy.
- First minutes: AIS 4,407 msgs, ADS-B 4,540 msgs, first Parquet objects in `vigie--raw`
  after 273 s (raw.adsb 0.43 MB, raw.ais 0.33 MB). 0 restarts. Services 36–96 MiB of
  256 MiB, Redpanda 239 MiB.
- ADS-B saw 4 HTTP 429 and 4 timeouts in the first minutes; all recovered via backoff.

## 2026-11-16 ~18:10 — Incident: GDELT 404 from the node

- **Symptom:** `ingest-gdelt` got an empty 404 for the export file listed in
  `lastupdate.txt`; `vigie-gdelt` would have gone red. The same URL worked from THOR.
- **Cause:** `data.gdeltproject.org` is a CDN in front of a GCS bucket. The edge serving
  Oracle Paris returned a cached 404 for files published minutes earlier.
- **Fix:** read the bucket directly (`https://storage.googleapis.com/data.gdeltproject.org/`,
  `gcs_url()` in `src/vigie/ingest/gdelt.py`), with a test. Synced and rebuilt only
  `ingest-gdelt`: 1,396 rows within 5 s.
- **Impact:** no data lost; GDELT is a pull source and the state file only advances
  after delivery.
- **Lesson:** verify sources from the production network, not only from the dev box.

## 2026-11-16 21:11 — Drill: AIS ingestor outage

Goal: prove that a dead ingestor raises an alert and that recovery is visible.

| Step | Time | Result |
|---|---|---|
| `docker compose stop ingest-ais` | 21:11:17 | container stopped |
| Kuma `vigie-ais` PENDING | 21:16:08 | "No heartbeat in the time window" |
| Kuma `vigie-ais` DOWN | 21:21:08 | important event |
| ntfy alert | 21:21:09 | "vigie-ais Down [Uptime-Kuma]" |
| `docker compose start ingest-ais` | 21:21:48 | container started |
| Kuma `vigie-ais` UP | 21:22:49 | "OK" |
| ntfy recovery | 21:22:49 | "vigie-ais Up [Uptime-Kuma]" |

- **Time to alert: 9 min 52 s.** One 300 s interval without a push marks PENDING, and a
  second one marks DOWN, so the alert lands about 10 min after the first missed push.
- **Time to green after restart: 61 s** (first heartbeat after the first message).
- **Data loss:** AIS from 21:11:17 to ~21:21:48 (~10.5 min) is gone. aisstream.io is a live
  WebSocket with no replay, so any AIS outage is a permanent gap.
- **Follow-up (open):** 10 min to alert is acceptable for now. If AIS gaps start to matter,
  lower the interval or retry on `vigie-ais` and record gaps as data (e.g. a gap table).
