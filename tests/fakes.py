from types import SimpleNamespace


class MemorySink:
    def __init__(self, partitions=(0, 1, 2)):
        self.sent: list[tuple[str, bytes | None, bytes]] = []
        self._partitions = set(partitions)

    async def partitions(self, topic):
        return self._partitions

    async def send(self, topic, key, value):
        self.sent.append((topic, key, value))

    async def flush(self):
        pass


class Killed(Exception):
    """The fake process dies here (or the input ends)."""


class FakeBroker:
    """One topic, `log[partition]` = [(offset, value, kafka_ts_ms)]. Survives consumer restarts."""

    def __init__(self, log, begin=None):
        self.log, self.begin, self.committed = log, begin or {}, {}

    def consumer(self, chunks=lambda: 3, kill_after=None):
        return lambda settings, signal: FakePartitionConsumer(self, signal.topic_in, chunks, kill_after)


class FakePartitionConsumer:
    """Assign/seek consumer. `chunks()` gives how many records each partition returns per poll;
    `kill_after` raises Killed once that many records were delivered, otherwise at the end of the log."""

    def __init__(self, broker, topic, chunks, kill_after):
        self.b, self.topic, self.chunks, self.left = broker, topic, chunks, kill_after
        self.tps, self.pos, self.paused_ever, self._paused = None, {}, set(), set()

    async def start(self): ...
    async def stop(self): ...

    def assign(self, tps):
        assert self.tps is None, "a second assign races with aiokafka's coordinator lookup"
        self.tps = list(tps)

    async def beginning_offsets(self, tps):
        return {tp: self.b.begin.get(tp.partition, 0) for tp in tps}

    async def end_offsets(self, tps):
        return {tp: self.b.log[tp.partition][-1][0] + 1 if self.b.log[tp.partition] else 0 for tp in tps}

    def seek(self, tp, offset):
        self.pos[tp.partition] = offset

    def paused(self):
        return frozenset(self._paused)

    def pause(self, *tps):
        self._paused |= set(tps)
        self.paused_ever |= {tp.partition for tp in tps}

    def resume(self, *tps):
        self._paused -= set(tps)

    async def getmany(self, timeout_ms=0, max_records=None):
        if self.left is not None and self.left <= 0:
            raise Killed
        out = {}
        for tp in self.tps:
            if tp in self._paused:
                continue
            msgs = [m for m in self.b.log[tp.partition] if m[0] >= self.pos[tp.partition]][: self.chunks()]
            if self.left is not None:
                msgs = msgs[: max(self.left, 0)]
                self.left -= len(msgs)
            if msgs:
                self.pos[tp.partition] = msgs[-1][0] + 1
                out[tp] = [SimpleNamespace(topic=self.topic, partition=tp.partition, offset=o, key=None, value=v, timestamp=ts)
                           for o, v, ts in msgs]
        if not out and all(self.pos[p] > (log[-1][0] if log else -1) for p, log in self.b.log.items()):
            raise Killed
        return out

    async def commit(self, offsets):
        self.b.committed = {tp.partition: o for tp, o in offsets.items()}
