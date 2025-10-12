Consuming messages follows pika's pattern of `basic_qos` and `basic_consume`,
but performed via async functions.
These async functions should raise exceptions themselves.

```python
import asyncio

from pika.spec import Basic, BasicProperties
from pikados.channel import AsyncChannel
from pikados.connection import AsyncConnection

do_exit = asyncio.Event()
consumer_name = 'MyConsumer'


async def worker(
    channel: AsyncChannel,
    method: Basic.Deliver,
    properties: BasicProperties,
    body: bytes,
):
    if body == b'exit':
        await channel.basic_cancel(consumer_name)
        await channel.basic_ack(method.delivery_tag)
        do_exit.set()
    else:
        await channel.basic_ack(method.delivery_tag)


def callback(channel, method, props, body):
    coro = worker(channel, method, props, body)
    asyncio.get_event_loop().create_task(coro)
    # If no async task is desirable, it can me ack-ed immediately.
    # Note that this method does not support errors and the underlying
    # channel may be closed without raising the appropriate exception.
    # >> channel.ack(method.delivery_tag)


async def main(con: AsyncConnection):
    ch = await con.channel()
    await ch.basic_qos(prefetch_count=10)
    await ch.basic_consume('MyQueue', callback, consumer_tag=consumer_name)
    await do_exit.wait()
    await asyncio.sleep(0.1)
    await ch.aclose()
    await con.aclose()
```

The callback itself **MUST** be synchronous due to restrictions imposed by Pika.

!!! danger "Prefetch behavior"

    Default basic_consume has no limit on the number of messages it prefetches.
    Each message will invoke the callback.
    Make sure to use `basic_qos`, otherwise the entire queue might be sent to the application.

??? question "Background: Why use synchronous callbacks?"

    Most of the systems Pika uses are callback based,
    meaning they do not have a async context.
    This is similar to using `loop.call_soon(...)`, which also does not provide 
    an async context to its callback.
    It can be argued for Pika to use the ioloop provided of its caller,
    but that may not even be desirable when multiple (and different) loops are at play.
    Therefor, pushing the data to a task is the preferred method.

## Batching

Pikados does **NOT** provide a batching system out of the box.
This application is meant to syntactic sugar, and should remain simple.
Batching often impacts strategy and veers into framework design.

Regardless, here is some basic batching code.
It is not part of the Pikados codebase and is considered unsupported.
Any discussion on the Github repo will be closed immediately.

```python title="Batching example"
import asyncio
import logging
import time
from typing import Awaitable, Callable, Generic, List, Optional, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar('T')


class Batching(Generic[T]):
    def __init__(
        self,
        batch_size: int,
        max_delay: float,
        max_concurrency: int,
        callback: Callable[[List[T]], Awaitable],
        loop: Optional[asyncio.AbstractEventLoop] = None
    ):
        self.batch_size = batch_size
        self.max_delay = max_delay
        self._items: List[T] = []
        self._event = asyncio.Event()
        self._lock = asyncio.Semaphore(max_concurrency)
        self.callback = callback
        self.loop = loop or asyncio.get_event_loop()

    def append(self, item: T):

        if self._event.is_set() or not self._items:
            self._items = []
            self._event = asyncio.Event()
            self._create(self._items, self._event)

        self._items.append(item)

        if len(self._items) >= self.batch_size:
            self._event.set()

    def _create(self, items: List[T], event: asyncio.Event):
        task = asyncio.create_task(self._start(items, event))
        task.add_done_callback(self._end)
        asyncio.get_event_loop().call_later(self.max_delay, event.set)

    async def _start(self, items, event: asyncio.Event):
        await event.wait()
        async with self._lock:
            if self._items is items:
                self._items = None
            await self.callback(items)

    def _end(self, task: asyncio.Task):
        if task.cancelled():
            return
        name = task.get_name()
        if ex := task.exception():
            logger.exception(f'Batch {name!r} exited with exception', exc_info=ex)


async def worker(items):
    print(time.time(), items)


async def main():
    b: Batching[int] = Batching(
        max_delay=2.0,
        max_concurrency=1,
        batch_size=5,
        callback=worker
    )
    print('start:', time.time())
    for item in range(7):
        b.append(item)

    await asyncio.sleep(8.0)


asyncio.run(main())
```
