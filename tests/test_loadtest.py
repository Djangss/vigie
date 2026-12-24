import json
import random
import time
from pathlib import Path

import pytest
import yaml

from ops.loadtest.messages import AIS_MIX, CORRUPT, Messages, corrupt_kind, mark, marks
from ops.loadtest.metrics import account, first_seen, latency, percentile, recovery, spread
from vigie.archive import to_record
from vigie.config import load_regions
from vigie.envelope import make_envelope
from vigie.lake.checks import AIS_BASELINE
from vigie.signals.darkgap import DarkGap
from vigie.signals.jamming import Jamming

REGIONS = load_regions(Path("config/regions.yaml"))


def row(source, seq, offset=None, due=0, seen=0):
    return (f"raw.{source}", 0, seq if offset is None else offset, source, seq, due, seen)


def test_percentile_nearest_rank():
    v = list(range(1, 101))
    random.Random(1).shuffle(v)
    assert [percentile(v, q) for q in (50, 95, 99, 100)] == [50, 95, 99, 100]
    assert percentile([7], 50) == percentile([7], 99) == 7
    assert percentile([], 50) is None


def test_latency_uses_first_copy_and_window():
    rows = [row("ais", 0, due=1000, seen=1500), row("ais", 0, 9, due=1000, seen=1200), row("ais", 1, due=5000, seen=9000)]
    assert first_seen(rows)["ais", 0] == (1000, 1200)
    out = latency(rows, 1000, 5000)
    assert out["ais"] == out["all"] == {"n": 1, "p50": 0.2, "p95": 0.2, "p99": 0.2, "max": 0.2}
    assert latency(rows, 6000, 7000) == {}


def test_account_per_hop_and_both_duplicates():
    broker = [row("ais", s) for s in (0, 1, 2, 3)] + [row("ais", 3, 4)]
    archived = [row("ais", 0), row("ais", 1), row("ais", 1), row("ais", 3), row("ais", 3, 4)]
    assert account({"ais": 10}, {"ais": [[4, 6]]}, broker, archived)["ais"] == {
        "generated": 10, "lost_at_source": 2, "lost_before_read": 4, "lost_in_archive": 1, "lost_in_staging": 0, "archived": 3, "dup_message": 1, "dup_offset": 1}


def test_account_all_lost_and_empty():
    assert account({"gdelt": 3}, {}, [], [])["gdelt"] == {
        "generated": 3, "lost_at_source": 0, "lost_before_read": 3, "lost_in_archive": 0, "lost_in_staging": 0, "archived": 0, "dup_message": 0, "dup_offset": 0}
    assert account({"ais": 0}, {}, [], [])["ais"]["lost_before_read"] == 0


def test_account_offset_given_to_two_messages():
    """The broker lost its tail and gave offsets 1 and 2 again. Message 1 has a second copy; message 2 has none left after staging."""
    rows = [row("ais", 0), row("ais", 5, 1, seen=1), row("ais", 6, 2, seen=2), row("ais", 1, 1, seen=9), row("ais", 1, 3, seen=9), row("ais", 2, 2, seen=9)]
    a = account({"ais": 7}, {}, rows, rows)["ais"]
    assert (a["lost_in_staging"], a["archived"], a["dup_message"], a["dup_offset"]) == (1, 5, 1, 0)


def test_account_one_record_with_several_messages():
    rows = [row("adsb", s, 0, seen=5) for s in range(3)]
    assert account({"adsb": 3}, {}, rows, rows)["adsb"]["lost_in_staging"] == 0


def test_account_adds_up():
    rnd = random.Random(2)
    broker = [row("ais", s) for s in range(100) if rnd.random() < .8]
    archived = [r for r in broker if rnd.random() < .8]
    a = account({"ais": 100}, {"ais": [[0, 10]]}, broker, archived)["ais"]
    assert a["archived"] + a["lost_at_source"] + a["lost_before_read"] + a["lost_in_archive"] == a["generated"]


def test_recovery():
    rows = [row("ais", 0, due=0, seen=9000),  # before the fault: ignored
            row("ais", 1, due=10_000, seen=25_000), row("ais", 2, due=21_000, seen=24_000), row("ais", 3, due=30_000, seen=30_100),
            row("adsb", 0, due=10_000, seen=10_100)]
    out = recovery(rows, 10_000, 20_000)
    assert out["ais"] == {"first": 4.0, "caught_up": 5.0}
    assert out["adsb"] == {"first": None, "caught_up": 0.0}


def test_spread():
    assert spread([3, 1, 2], 0) == "2 (1 to 3)"
    assert spread([1200, 1200], 0) == "1,200"
    assert spread([None]) == "none"


def test_messages_reach_the_real_parsers():
    m, now = Messages(), time.time()
    dark, jam = DarkGap(REGIONS), Jamming(REGIONS)
    kinds, positions = set(), 0
    for i in range(500):
        frame = json.loads(m.ais(i, now))
        kinds.add(frame["MessageType"])
        positions += dark._parse(frame) is not None
        assert jam._parse({"now": int(now * 1000), "ac": m.aircraft_state(i, now)})
        assert len(m.gdelt_row(i, now).split("\t")) == 61
    assert kinds == set(AIS_MIX) and positions > 200
    assert len(dark.commercial) > 0


def test_valid_messages_show_no_drift():
    baseline, m = json.loads(AIS_BASELINE.read_text()), Messages()
    for i in range(300):
        frame = json.loads(m.ais(i, 0))
        kind = frame["MessageType"]
        assert set(frame["Message"][kind]) == set(baseline[kind])


def test_marker_survives_every_corruption_and_the_archive():
    m = Messages()
    assert {corrupt_kind(i) for i in range(12)} == {None, *CORRUPT}
    for i, kind in enumerate(CORRUPT):
        text = m.ais(i, 12.5, kind)
        try:
            payload = json.loads(text)
        except ValueError:
            assert kind == "not_json"
            payload = text
        value = to_record("raw.ais", 0, 0, None, make_envelope("ais", payload), 0).value
        assert marks(value) == [("ais", i, 12500)]
    assert marks(m.gdelt_row(4, 1, corrupt=True).encode()) == [("gdelt", 4, 1000)]
    assert len(m.gdelt_row(4, 1, corrupt=True).split("\t")) != 61
    assert mark("ais", 1, 2) == "lt:ais:1:2000"


def test_stack_matches_the_deployed_one_and_is_isolated():
    prod = yaml.safe_load(Path("deploy/compose.yaml").read_text())["services"]
    stack = yaml.safe_load(Path("ops/loadtest/compose.yaml").read_text())
    test = stack["services"]
    for name in ("redpanda", "ingest-ais", "ingest-adsb", "ingest-gdelt", "archive", "jamming", "darkgap"):
        assert test[name]["mem_limit"] == prod[name]["mem_limit"]
        assert test[name]["command"][0] == prod[name]["command"][0]
    assert test["redpanda"]["image"] == prod["redpanda"]["image"]
    assert [a for a in test["redpanda"]["command"] if "kafka-addr" not in a] == [a for a in prod["redpanda"]["command"] if "kafka-addr" not in a]
    assert stack["networks"] == {"internal": {"internal": True}}
    long_running = [s for n, s in test.items() if n != "topics"]
    assert not any("ports" in s or "env_file" in s for s in test.values())
    assert sum(s["cpus"] for s in long_running) == pytest.approx(8)
    gib = {"m": 1 / 1024, "g": 1}
    assert sum(int(s["mem_limit"][:-1]) * gib[s["mem_limit"][-1]] for s in long_running) < 8
