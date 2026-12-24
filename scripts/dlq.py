"""Inspect a dead letter, optionally republish after fixing the consumer."""

import argparse
import os

from confluent_kafka import Consumer, Producer, TopicPartition

from common.events import TOPICS, decode_envelope, dlq_topic, spec_for_type
from common.kafka.consumer import message_headers


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("topic", choices=[s.name for s in TOPICS])
    cli.add_argument("partition", type=int)
    cli.add_argument("offset", type=int)
    cli.add_argument("--replay", action="store_true")
    args = cli.parse_args()
    if min(args.offset, args.partition) < 0:
        cli.error("Use absolute DLQ coordinates")
    config = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")}
    reader = Consumer(
        {
            **config,
            "group.id": "dlq-admin",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    try:
        reader.assign([TopicPartition(dlq_topic(args.topic), args.partition, args.offset)])
        msg = reader.poll(8)
        if msg is None or msg.error() or msg.offset() != args.offset:
            raise SystemExit("No record at those DLQ coordinates")
        headers = message_headers(msg)
        print({k: v for k, v in headers.items() if k.startswith("x-") or k == "event_id"})
        if not args.replay:
            return
        raw = msg.value() or b""
        event = decode_envelope(raw)
        spec = spec_for_type(event.type)
        if (
            headers.get("x-original-topic") != args.topic
            or spec.topic != args.topic
            or msg.key() != spec.partition_key(event.data).encode()
            or headers.get("event_type") != event.type
            or headers.get("event_id") != str(event.id)
        ):
            raise SystemExit("Topic, partition key or identity mismatch")
        original = {k: v for k, v in headers.items() if not k.startswith("x-")}
        writer = Producer({**config, "enable.idempotence": True})
        delivered = []
        writer.produce(
            args.topic,
            raw,
            key=msg.key(),
            headers={**original, "x-replayed": "1"},
            on_delivery=lambda err, record: delivered.append(err),
        )
        if writer.flush(10) or delivered != [None]:
            raise SystemExit("No delivery acknowledgement")
        print("Replayed", event.id)
    finally:
        reader.close()


if __name__ == "__main__":
    main()
