import asyncio
import contextlib
import signal
import sys
from typing import Final

from common.db import Database
from common.kafka.consumer import ConsumerRunner, create_consumer
from common.kafka.producer import AIOProducer
from common.kafka.settings import KafkaSettings
from common.logging import configure_logging, get_logger
from common.metrics import start_metrics_server
from common.relay import OutboxRelay
from inventory.settings import InventorySettings
from inventory.worker.commands import CONSUMER_GROUP, InventoryCommandHandler
from inventory.worker.sweeper import ExpirySweeper

SERVICE_NAME: Final = "inventory"
APPLICATION_NAME: Final = "inventory-worker"
DB_ACQUIRE_TIMEOUT_S: Final = 30.0

log = get_logger()


class InventoryWorkerSettings(InventorySettings, KafkaSettings):
    """Settings of the inventory worker process."""


async def _main() -> int:
    settings = InventoryWorkerSettings()  # pyright: ignore[reportCallIssue]
    configure_logging(APPLICATION_NAME, settings.log_level)
    if settings.metrics_port:
        start_metrics_server(settings.metrics_port)
    bootstrap = settings.kafka_bootstrap_servers
    db = await Database.open(
        settings, application_name=APPLICATION_NAME, acquire_timeout_s=DB_ACQUIRE_TIMEOUT_S
    )
    producer = AIOProducer(bootstrap, client_id=APPLICATION_NAME)
    consumer = create_consumer(bootstrap, group_id=CONSUMER_GROUP, client_id=APPLICATION_NAME)
    runner = ConsumerRunner(
        consumer,
        name=CONSUMER_GROUP,
        subscriptions=[InventoryCommandHandler(db).subscription()],
        dead_letters=producer,
    )
    relay = OutboxRelay(
        SERVICE_NAME,
        database_url=settings.database_url.get_secret_value(),
        bootstrap_servers=bootstrap,
    )
    tasks = {
        "outbox-relay": asyncio.create_task(relay.run(), name="outbox-relay"),
        "expiry-sweeper": asyncio.create_task(ExpirySweeper(db).run(), name="expiry-sweeper"),
        "command-consumer": asyncio.create_task(runner.run(), name="command-consumer"),
    }
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(signum, stop.set)
    stop_waiter = asyncio.create_task(stop.wait())
    exit_code = 0
    try:
        await asyncio.wait([stop_waiter, *tasks.values()], return_when=asyncio.FIRST_COMPLETED)
        if not stop.is_set():
            exit_code = 1
            for name, task in tasks.items():
                if task.done():
                    error = None if task.cancelled() else task.exception()
                    log.error("worker.task_ended", task=name, exc_info=error)
        log.info("worker.stopping")
    finally:
        runner.stop()
        stop_waiter.cancel()
        for name in ("outbox-relay", "expiry-sweeper"):
            tasks[name].cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        await consumer.close()
        await producer.close()
        await db.close()
    return exit_code


def run() -> None:
    sys.exit(asyncio.run(_main()))
