import json
from datetime import UTC, datetime

from vigie.envelope import TOPICS, make_envelope


def test_envelope_shape():
    now = datetime(2026, 11, 16, 12, 0, 0, 123000, tzinfo=UTC)
    env = json.loads(make_envelope("ais", {"a": 1}, now))
    assert env == {"v": 1, "source": "ais", "ingested_at": "2026-11-16T12:00:00.123Z", "payload": {"a": 1}}


def test_envelope_keeps_string_payload_verbatim():
    assert json.loads(make_envelope("gdelt", "x\ty"))["payload"] == "x\ty"


def test_topics():
    assert TOPICS == {"ais": "raw.ais", "adsb": "raw.adsb", "gdelt": "raw.gdelt"}
