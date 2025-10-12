# Pikados

Pikados is a wrapper around Pika, providing a more asyncio-compatible syntax
for channels and connections.
An effort is made to keep the syntax close to Pika, but simply provide async
functions as many developers expect.

Also check out `pikados_router` to see if that fits your use-case.

```python title="Queue Declare"
import asyncio

from pika import URLParameters
from pikados.connection import connect, AsyncConnection

url = URLParameters("amqp://guest:guest@localhost:5672/%2F")


async def main():
    con: AsyncConnection = await connect(url, 'MyApp')
    ch = await con.channel()
    result = await ch.queue_declare('MyQueue', durable=True)
    print('Queue declared', result)
    # Closing
    await ch.aclose() # (1)!
    await con.aclose()


asyncio.run(main())
```

1. It is also possible to use `.close()` as a synchronous method, but that does not wait for feedback.
   Using `.aclose()` will also wait until the remote server has closed the connection.

For maximum compatibility, always make sure duplicate messages are handled correctly.
The `Basic.Deliver.redelivered` property is a good indicator for this.