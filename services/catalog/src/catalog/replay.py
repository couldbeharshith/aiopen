"""Repair a projection from retained records up to each partition's initial high watermark."""

import asyncio
import time

from confluent_kafka import Consumer, KafkaError, TopicPartition

from catalog.projector.main import TYPES, project
from common.db import Database
from common.events import INVENTORY_CATALOG_TOPIC, INVENTORY_EVENTS_TOPIC, decode_envelope
from common.worker import WorkerSettings


async def replay():
    settings = WorkerSettings()  # pyright: ignore[reportCallIssue]
    db = await Database.open(settings, application_name="catalog-replay")
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "catalog-replay",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    applied = 0
    try:
        for topic in (INVENTORY_CATALOG_TOPIC, INVENTORY_EVENTS_TOPIC):
            partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
            for number in partitions:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, number), timeout=10
                )
                if high == low:
                    continue
                consumer.assign([TopicPartition(topic, number, low)])
                last = time.monotonic()
                while True:
                    msg = consumer.poll(1)
                    if msg is None:
                        if time.monotonic() - last > 30:
                            raise TimeoutError(f"Stalled at {topic} partition {number}")
                        continue
                    last = time.monotonic()
                    offset = msg.offset()
                    if offset is None:
                        raise RuntimeError("Missing offset")
                    if error := msg.error():
                        if error.code() == KafkaError._PARTITION_EOF and offset >= high:
                            break
                        raise RuntimeError(msg.error())
                    if offset >= high:
                        break
                    raw = msg.value()
                    if raw is None:
                        continue
                    event = decode_envelope(raw)
                    if event.type in TYPES:
                        await project(db, event)
                        applied += 1
                    if offset + 1 >= high:
                        break
        print(f"Replayed {applied} events")
    finally:
        consumer.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(replay())
