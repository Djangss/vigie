import asyncio

import pytest

from vigie.bus import KafkaSink


class FakeProducer:
    def __init__(self):
        self.futures = []

    async def send(self, topic, value=None, key=None):
        fut = asyncio.get_running_loop().create_future()
        self.futures.append(fut)
        return fut


async def test_send_does_not_wait_for_delivery():
    p = FakeProducer()
    sink = KafkaSink("x", producer=p)
    await asyncio.wait_for(sink.send("t", None, b"v"), 0.1)  # undelivered future must not block
    assert len(p.futures) == 1


async def test_failed_delivery_raises_on_next_send():
    p = FakeProducer()
    sink = KafkaSink("x", producer=p)
    await sink.send("t", None, b"v")
    p.futures[0].set_exception(RuntimeError("broker down"))
    await asyncio.sleep(0)
    with pytest.raises(RuntimeError, match="broker down"):
        await sink.send("t", None, b"v2")


async def test_flush_raises_pending_delivery_error():
    class FlushProducer(FakeProducer):
        async def flush(self):
            self.futures[0].set_exception(RuntimeError("lost"))
            await asyncio.sleep(0)

    p = FlushProducer()
    sink = KafkaSink("x", producer=p)
    await sink.send("t", None, b"v")
    with pytest.raises(RuntimeError, match="lost"):
        await sink.flush()
