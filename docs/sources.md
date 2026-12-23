# Data sources

| Source | URL | Licence | Attribution | Refresh | Lands in |
|---|---|---|---|---|---|
| OpenSanctions maritime | https://data.opensanctions.org/datasets/latest/maritime/maritime.csv (redirects to a dated artifact) | CC BY-NC 4.0, non-commercial (confirmed on opensanctions.org/licensing; accepted by the project owner) | "Sanctions data from OpenSanctions (opensanctions.org), CC BY-NC 4.0" | Daily, about 15:00 UTC; fetched 16:30 UTC | `vigie--raw/reference/opensanctions_maritime/dt=YYYY-MM-DD/maritime.csv`, `lake.reference.sanctioned_vessel` |
| FRED energy prices (DCOILBRENTEU, DCOILWTICO, DHHNGSP) | https://fred.stlouisfed.org/graph/fredgraph.csv?id=<id> (keyless) | Source is EIA, US Government work, public domain | "Source: U.S. Energy Information Administration, via FRED, Federal Reserve Bank of St. Louis" | Daily, previous day's prices; fetched 16:30 UTC | `vigie--raw/reference/fred/dt=YYYY-MM-DD/<series>.csv`, `lake.reference.price_series` |
| adsb.lol history | https://github.com/adsblol/globe_history_2026 (release archives) | ODbL 1.0 (stated in the repo README) | "Contains information from adsb.lol, made available under the ODbL" | One-off gap backfill | `vigie--raw/history.adsb/` (Task 4 and later) |
| NGA World Port Index | https://msi.nga.mil/Publications/WPI, read from the copy in https://github.com/datasets/world-port-index (`data/ports.csv`, NGA file as captured on 2026-09-29) because the NGA download returned HTTP 503 | US Government work, public domain | "Source: National Geospatial-Intelligence Agency, World Port Index (Pub 150)" | Static, manual refresh with `ops/wpi_seed.py` | `dbt/seeds/dim_port.csv` (489 ports; `country_code` holds country names in this copy) |

Raw feeds are never redistributed. Reference tables keep one full snapshot per UTC run date (`snapshot_date`).
