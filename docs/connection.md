Pikados still uses Pika's `AsyncioConnection` internally.
Pika is very clever with its usage of callbacks,
allowing its implementation to start a connection with its' `#!python __init__` implementation.

```python
import asyncio

from pika import URLParameters
from pikados.connection import connect, AsyncConnection

url = URLParameters("amqp://guest:guest@localhost:5672/%2F")


async def main():
    con: AsyncConnection = await connect(url, 'MyApp')

```

