"""Versioned raw envelope wrapped around every source message. Bump `v` on any shape change."""

import json
from datetime import UTC, datetime
from typing import Any

TOPICS: dict[str, str] = {"ais": "raw.ais", "adsb": "raw.adsb", "gdelt": "raw.gdelt"}


def make_envelope(source: str, payload: Any, now: datetime | None = None) -> bytes:
    ts = (now or datetime.now(UTC)).astimezone(UTC)
    return json.dumps(
        {
            "v": 1,
            "source": source,
            "ingested_at": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "payload": payload,
        },
        separators=(",", ":"),
    ).encode()
