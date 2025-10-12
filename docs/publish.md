Publishing a message still follows the original pika API, but its just async.

```python
import uuid
from pika import BasicProperties
from pikados.connection import AsyncConnection

con: AsyncConnection = ...


async def main():
    ch = await con.channel()
    await ch.queue_declare('my_queue', passive=True)

    props = BasicProperties(
        correlation_id=str(uuid.uuid4())
    )
    await ch.basic_publish('', 'my_queue', props=props, mandatory=True)
    await ch.aclose()


```

