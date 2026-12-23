import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from common.kafka.consumer import ConsumerRunner, Subscription, create_consumer
from common.kafka.producer import AIOProducer


@asynccontextmanager
async def subscribe(
    bootstrap: str, group: str, subscription: Subscription
) -> AsyncGenerator[asyncio.Task[None]]:
    consumer = create_consumer(bootstrap, group_id=group, client_id=group)
    producer = AIOProducer(bootstrap, client_id=group)
    runner = ConsumerRunner(
        consumer,
        name=group,
        subscriptions=[subscription],
        dead_letters=producer,
        poll_timeout_s=0.05,
    )
    task = asyncio.create_task(runner.run(), name=group)
    try:
        yield task
    finally:
        runner.stop()
        try:
            await task
        finally:
            await consumer.close()
            await producer.close()
