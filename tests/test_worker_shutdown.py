import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from workers.moderation_worker import consume_until_stop


class FakeConsumer:
    def __init__(self, messages: list) -> None:
        self.messages = list(messages)
        self.commit = AsyncMock()

    async def getone(self):
        if not self.messages:
            await asyncio.Event().wait()
        return self.messages.pop(0)


def message(offset: int):
    return SimpleNamespace(offset=offset)


@pytest.mark.anyio
async def test_stop_while_idle_does_not_read_further(monkeypatch):
    consumer = FakeConsumer([])
    processed = []

    async def process(consumer, producer, msg):
        processed.append(msg.offset)

    monkeypatch.setattr("workers.moderation_worker.process_message", process)
    stop_event = asyncio.Event()
    task = asyncio.create_task(consume_until_stop(consumer, AsyncMock(), stop_event))
    await asyncio.sleep(0.05)
    stop_event.set()
    await task

    assert processed == []


@pytest.mark.anyio
async def test_stop_finishes_current_message_then_exits(monkeypatch):
    consumer = FakeConsumer([message(1), message(2)])
    processed = []
    started = asyncio.Event()
    release = asyncio.Event()
    stop_event = asyncio.Event()

    async def process(consumer, producer, msg):
        processed.append(msg.offset)
        if msg.offset == 1:
            started.set()
            await release.wait()

    monkeypatch.setattr("workers.moderation_worker.process_message", process)

    task = asyncio.create_task(consume_until_stop(consumer, AsyncMock(), stop_event))
    await started.wait()
    stop_event.set()
    await asyncio.sleep(0)
    assert not task.done()

    release.set()
    await task

    assert processed == [1]
