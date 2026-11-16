# Vigie — design

Date: 2026-11-16 · Status: draft, awaiting approval
Name: "Vigie" (French: lookout / crow's nest). Working name, builder's call to keep.

## 1. Intent and why

Mathieu is a final-year data engineering & AI student (internship from March 2027). This is a
**stretch project**, not a showcase: it must expose and close his weak spots. He believes the
durable value for engineers is (a) AI agents as both tools and system components and (b) deep
understanding of data-intensive architecture. The project must force both.

Subject: **military and geopolitical movement intelligence from public OSINT**. Understand
*macro* movement (flows through a region over weeks/months) and *micro* movement (what one
asset does), correlated with the region's geopolitical and economic context, to reason about
*motives*.

### Gaps this project must close (from his GitHub audit)
1. Has used agents, never engineered one (tools, retrieval, evals, guardrails, cost).
2. Built Kafka/Cassandra/RabbitMQ systems but never measured them (no load tests, no numbers).
3. No system has survived months of real operation (schema drift, backfills, incidents).
4. No orchestration, dimensional modeling, data quality, lineage, or IaC.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1. Ingest live ADS-B (aircraft) and AIS (ships) streams 24/7 from launch until at least
  March 2027, plus GDELT events and economic/sanctions reference data.
- G2. Stream-compute per-asset state and derived signals: AIS dark gaps, loitering /
  ship-to-ship rendezvous candidates, military air activity per region, GPS-jamming cells
  (from ADS-B position-integrity fields, gpsjam.org-style).
- G3. A modeled lakehouse (facts + dimensions, SCD2 for vessel/aircraft identity) queryable for
  macro trends and micro tracks.
- G4. An **analyst agent**: answers "why did X change in region Y" with ranked hypotheses, each
  citing rows/queries, separating observation from inference, stating confidence and unknowns.
- G5. An **operator agent**: watches pipeline health (freshness, volume, schema drift), opens
  an incident summary with probable cause when something breaks.
- G6. Measured architecture: load tests and failure injection with published numbers
  (throughput, end-to-end latency, recovery time, cost/month) and written post-mortems of real
  incidents.
- G7. Public write-up (case study on mcoulet.com + repo README) with architecture, numbers,
  trade-offs, post-mortems.

**Non-goals**
- Global coverage. Focus on **3 full regions + 2 aircraft-only** (see §6, Regions).
- Real-time UI polish. A functional map/dashboard is enough; the work is the platform and agents.
- Paid data sources. Free/open only.
- Being a production product for others.

**Anti-goals (failure even if it "works")**
- An agent that states motives confidently without cited evidence. Correlation ≠ motive.
- Tracking private individuals (private/business jets of named people, crew, personal vessels).
  Scope is state/military assets, commercial shipping, and area-level signals.
- A demo that ran for a week. The months-long run *is* the proof.
- Monthly cost creeping above ~€12.
- Managed services hiding the architecture he is meant to learn.

## 3. Constraints

- **Budget (decided 2026-11-16):** Hetzner Object Storage (~€5/mo) from day one for the
  lakehouse, so data survives loss of the Oracle node. Paid fallback compute (Hetzner CAX21,
  ~€7/mo) only if Oracle capacity never comes or the node is lost. Ceiling ~€12/mo.
  Everything else free.
- **Hardware available:**
  - Hetzner VPS (`ssh hetzner`): 2 vCPU, 3.7 GB RAM (1.6 GB free), 4.6 GB disk free, 18
    containers already (Caddy, Kuma, Dozzle, ntfy, pocket-id SSO, apps). **Too small for the
    data plane.** Use for public edge only.
  - Oracle Cloud Always Free: Ampere A1 2 OCPU / 12 GB RAM (cut from 4/24 in June 2026) +
    200 GB block storage. Always-on data node. Risk: capacity/reclaim; fallback is a Hetzner
    CAX21 (~€7/mo).
  - THOR (desktop, not always on): 16 threads, 30 GB RAM, RX 9070 16 GB VRAM, ~143 GB free.
    Batch backfills, heavy dbt runs, local LLM inference.
- **Timeline:** start now (2026-11-16), ingestion live within ~2 weeks so the run is long;
  feature work continues while it runs; write-up ready before March 2027.
- **Data sources (all free; verify liveness at build time):**
  - ADS-B: adsb.lol API incl. `/v2/mil` (ODbL), historical globe_history dumps (~652 GB for
    2026; take only focus-region slices). Backup: OpenSky (credit-limited, non-commercial).
  - AIS: aisstream.io WebSocket (free key, **beta, no SLA, unstable schema**) — bounding-box
    subscriptions per region.
  - Events: GDELT 2.0 15-minute bulk export files (not the convenience API).
  - Economic/context: OpenSanctions (vessel/company links; non-commercial license), EIA/FRED
    (oil prices), NGA World Port Index.
- **Licensing:** respect ODbL attribution, OpenSanctions non-commercial terms, aisstream ToS.
  No redistribution of raw feeds.
- **LLMs:** local models on THOR (llama.cpp/Ollama, Vulkan or ROCm, ~14–30B quantized) for
  bulk/cheap calls; free tiers (Gemini Flash, Groq) for harder reasoning. Free tiers are
  unstable: code must handle 429s and be provider-agnostic.

## 4. Approaches considered

| | Approach | Trade-off | Verdict |
|---|---|---|---|
| A | **Self-hosted open platform**: Redpanda + stream processor + Iceberg on object storage + dbt + DuckDB/Trino + Dagster, Terraform, agents over the warehouse | Owns every layer, matches "understand architecture"; he is the ops team | **Picked** |
| B | Managed cloud on student credits (Azure Event Hubs, Databricks, Azure OpenAI) | Job-ad names, less ops; $100 dies in weeks of 24/7 streaming, hides internals | Rejected |
| C | Single-node Python → Parquet → DuckDB | Cheap, simple; never forces intensive-architecture problems | Rejected |

A leaves room to bolt on one managed piece later for CV keywords.

## 5. Decided parts of the how

- **Topology**
  - *Edge (Hetzner VPS):* Caddy reverse proxy + SSO (existing pocket-id) for the dashboard and
    agent UI; Uptime Kuma + ntfy for alerts (existing stack).
  - *Data node (Oracle A1, always on):* ingestors → Redpanda → stream processor → Iceberg
    tables; Iceberg catalog; Dagster daemon for scheduled jobs; lightweight query service.
  - *THOR (on demand):* backfills from adsb.lol dumps, heavy dbt builds, local LLM server,
    load-test driver.
- **Storage:** Apache Iceberg on Hetzner Object Storage (S3-compatible). Oracle's 150 GB data
  volume is local working space (Redpanda log, processor state, cache), not the system of
  record. Raw → staged → modeled layers.
- **Transform:** dbt (dbt-duckdb) for modeled layer; dimensional model with SCD2 identity
  dimensions (MMSI/IMO/ICAO24 change names, flags, owners).
- **Orchestration:** Dagster (assets, partitions, backfills, freshness policies).
- **Data quality:** tests + freshness + volume anomaly checks as first-class assets; schema
  drift detection on the AIS feed.
- **IaC:** Terraform for Oracle + object storage + DNS (Cloudflare); config in repo.
- **Agents:** tools = SQL over the modeled layer (read-only), geo/time helpers, GDELT/sanctions
  lookups. Expose tools via an MCP server so any client (incl. Claude Code) can use them.
  **Evals are a deliverable**: a hand-written question set with expected evidence; score
  citation correctness, hallucinated-claim rate, cost and latency per answer.
- **Measurement:** load-test harness replaying recorded streams at 1×/10×/100×; failure
  injection (kill broker, drop source, corrupt schema); publish results.

## 6. Calls made after review (Claude's calls, open to correction)

- **Availability:** single data node, no HA. Design for fast rebuild: raw layer in object
  storage, node rebuilt by Terraform + replay. Outages are post-mortem material, not failure.
  Redpanda earns its place as the buffer between flaky sources and processing, and as the
  replay log for load tests, not for replication.
- **Raw data:** raw layer is immutable and kept for the whole run (compressed Parquet), so
  modeling can be reworked and rebuilt freely.
- **Volumes:** unknown today. First build task: run ingestors for 48 h on the focus regions,
  measure msgs/s and GB/day, then pick stream processor and query engine against those numbers.
- **Agents' runtime:** health checks and alerts are plain rules running 24/7 on the data node
  (+ Kuma/ntfy). The operator agent is triggered by an alert and uses a free-tier API model, so
  it does not depend on THOR. The analyst agent is on demand. Local LLMs on THOR handle bulk
  jobs (e.g. labeling GDELT events).
- **Evals:** Mathieu writes ~30 questions anchored on documented real events in the focus
  regions (e.g. Baltic cable incidents, Black Sea / Bosporus shadow-fleet transits), each with expected
  evidence. Target before calling G4 done: ≥ 90% of claims cite real rows, 0 uncited motive
  claims. The harness is built early and grows with the agent.
- **Exposure:** dashboard and agent UI private behind SSO. Public write-up shows aggregates,
  charts and methods only, no raw feed redistribution.
- **Regions (decided 2026-11-16, from measured coverage):** free AIS (aisstream) comes from
  shore volunteers and saw 0 ships in the Red Sea and Hormuz and ~0 in the Taiwan Strait; the
  Red Sea also had 0 aircraft on adsb.lol. Full regions (ships + aircraft): **Baltic**,
  **Eastern Mediterranean**, **Black Sea + Bosporus** (shadow fleet, cable incidents, Levant,
  Turkish straits). Aircraft-only: **Taiwan Strait**, **Strait of Hormuz / Gulf**. Satellite AIS
  (e.g. Global Fishing Watch gap events, delayed) is a P2 option for blind regions.
  Config: `config/regions.yaml` (`ais: false` = aircraft-only).
- **Repo:** new, clean repo `vigie`. Nothing reused from Aether beyond lessons.

## 7. Left to the builder

- Stream processor choice (Flink vs Bytewax vs Arroyo vs plain consumer services) — must justify
  against the 12 GB RAM budget and document the trade-off.
- Iceberg catalog (REST catalog e.g. Lakekeeper/Polaris vs SQL catalog).
- Query engine for interactive/agent queries (DuckDB vs Trino) given RAM limits.
- Geospatial indexing (H3 resolution) for jamming cells and regional aggregates.
- Agent framework (or none) and model routing between local and free-tier providers.
- Dashboard tech (Grafana vs small React app — he knows both).
- Repo layout, language per component (he knows Python, Go, TypeScript; Rust optional).
- Phase ordering and milestones, with the constraint that ingestion goes live first.
