from typing import Any, Protocol

from aiokafka import AIOKafkaProducer


class Sink(Protocol):
    async def send(self, topic: str, key: bytes | None, value: bytes) -> None: ...

    async def flush(self) -> None: ...

    async def partitions(self, topic: str) -> set[int]: ...


class KafkaSink:
    """Batched producer. send() only enqueues; a failed delivery is re-raised on the next send(),
    so the caller crashes (and restarts) instead of losing data silently."""

    def __init__(self, bootstrap: str, producer: Any = None):
        self._producer = producer or AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            enable_idempotence=True,
            compression_type="zstd",
            linger_ms=200,
        )
        self._error: BaseException | None = None

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()  # flushes pending batches

    async def partitions(self, topic: str) -> set[int]:
        return await self._producer.partitions_for(topic)

    def _on_done(self, fut) -> None:
        if not fut.cancelled() and fut.exception() and self._error is None:
            self._error = fut.exception()

    async def flush(self) -> None:
        """Wait until everything sent so far is delivered; raise if any of it failed."""
        await self._producer.flush()
        if self._error:
            raise self._error

    async def send(self, topic: str, key: bytes | None, value: bytes) -> None:
        if self._error:
            raise self._error
        fut = await self._producer.send(topic, value=value, key=key)
        fut.add_done_callback(self._on_done)
