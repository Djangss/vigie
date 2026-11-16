class MemorySink:
    def __init__(self):
        self.sent: list[tuple[str, bytes | None, bytes]] = []

    async def send(self, topic, key, value):
        self.sent.append((topic, key, value))

    async def flush(self):
        pass
