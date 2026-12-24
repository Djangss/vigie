"""Runs a real `vigie` ingester against the fake source: only the URLs and the GDELT period change."""

from vigie.__main__ import cli
from vigie.ingest import adsb, ais, gdelt

ais.AIS_URL = "ws://source:8765"
adsb.ADSB_BASE = "http://source:8765/adsb"
adsb.MIL_URL = f"{adsb.ADSB_BASE}/v2/mil"
gdelt.GCS_BASE = "http://source:8765/gdelt/"
gdelt.LASTUPDATE_URL = gdelt.GCS_BASE + "gdeltv2/lastupdate.txt"
gdelt.CYCLE_S = 10.0  # production: 300 s for a file every 900 s. Here a file every 30 s, same ratio.

cli()
