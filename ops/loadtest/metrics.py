"""Pure accounting over what the probes saw. A row is (topic, partition, offset, source, seq, due_ms, seen_ms)."""

import math
from collections import defaultdict
from collections.abc import Iterable
from statistics import median

Row = tuple[str, int, int, str, int, int, int]


def percentile(values: Iterable[float], q: float) -> float | None:
    """Nearest rank: always a value that was measured."""
    v = sorted(values)
    return v[max(math.ceil(q / 100 * len(v)), 1) - 1] if v else None


def first_seen(rows: Iterable[Row]) -> dict[tuple[str, int], tuple[int, int]]:
    """(source, seq) -> (due_ms, seen_ms) of the copy that arrived first."""
    out: dict[tuple[str, int], tuple[int, int]] = {}
    for *_, source, seq, due, seen in rows:
        if (source, seq) not in out or seen < out[source, seq][1]:
            out[source, seq] = (due, seen)
    return out


def latency(rows: Iterable[Row], start_ms: float, end_ms: float) -> dict[str, dict[str, float | None]]:
    """Seconds from due to seen, for messages due in [start, end)."""
    by: dict[str, list[float]] = defaultdict(list)
    for (source, _), (due, seen) in first_seen(rows).items():
        if start_ms <= due < end_ms:
            by[source].append((seen - due) / 1000)
            by["all"].append((seen - due) / 1000)
    return {s: {"n": len(v), "p50": percentile(v, 50), "p95": percentile(v, 95), "p99": percentile(v, 99), "max": max(v)}
            for s, v in by.items()}


def account(generated: dict[str, int], missed: dict[str, list[list[int]]], broker: Iterable[Row], archived: Iterable[Row]) -> dict[str, dict]:
    """Where every message went. `lost_*` are messages with no copy left; `dup_*` are extra copies in the archive:
    `dup_offset` is one Kafka record archived twice (staging removes it), `dup_message` is one message under two Kafka
    offsets (staging keeps both). `lost_before_read` covers the ingester and the broker: offered, but no consumer ever saw it.
    `lost_in_staging`: archived, but a broker that lost its tail gave the same offset to two messages, and staging keeps the
    older one per (partition, offset)."""
    in_broker, in_archive = defaultdict(set), defaultdict(list)
    seen: dict[tuple, int] = {}  # one record can hold several messages: those share one time, messages at a reused offset do not
    oldest: dict[tuple, int] = {}
    for t, p, o, source, seq, _, at in broker:
        in_broker[source].add(seq)
        seen[t, p, o, source, seq] = min(at, seen.get((t, p, o, source, seq), at))
        oldest[t, p, o] = min(at, oldest.get((t, p, o), at))
    for t, p, o, source, seq, *_ in archived:
        in_archive[source].append((seq, t, p, o))
    staged = {(source, seq) for t, p, o, source, seq, *_ in archived
              if seen.get((t, p, o, source, seq)) == oldest.get((t, p, o))}
    out = {}
    for source, n in generated.items():
        never_offered = {s for a, b in missed.get(source, []) for s in range(a, b)}
        records = set(in_archive[source])
        seqs = {r[0] for r in records}
        reached = in_broker[source] | seqs
        out[source] = {
            "generated": n,
            "lost_at_source": len(never_offered - reached),
            "lost_before_read": len(set(range(n)) - never_offered - reached),
            "lost_in_archive": len(reached - seqs),
            "lost_in_staging": sum((source, q) not in staged for q in seqs),
            "archived": len(seqs),
            "dup_message": len(records) - len(seqs),
            "dup_offset": len(in_archive[source]) - len(records),
        }
    return out


def recovery(rows: Iterable[Row], fault_ms: float, end_ms: float, limit_ms: float = 2000) -> dict[str, dict[str, float | None]]:
    """Seconds after the end of the fault. `first`: the first message due after it arrives. `caught_up`: the last message
    due since the fault that arrived later than `limit_ms` (0 when none did)."""
    first: dict[str, float] = {}
    late: dict[str, float] = {}
    for (source, _), (due, seen) in first_seen(rows).items():
        if due >= end_ms:
            first[source] = min(first.get(source, math.inf), (seen - end_ms) / 1000)
        if due >= fault_ms and seen - due > limit_ms:
            late[source] = max(late.get(source, 0.0), (seen - end_ms) / 1000)
    return {s: {"first": first.get(s), "caught_up": late.get(s, 0.0)} for s in {r[3] for r in rows}}


def spread(values: list[float | None], digits: int = 2) -> str:
    """Median over the repeats, with the range."""
    v = [x for x in values if x is not None]
    if not v:
        return "none"
    if min(v) == max(v):
        return f"{v[0]:,.{digits}f}"
    return f"{median(v):,.{digits}f} ({min(v):,.{digits}f} to {max(v):,.{digits}f})"
