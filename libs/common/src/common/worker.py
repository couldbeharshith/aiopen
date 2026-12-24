import asyncio
import contextlib
import signal
from collections.abc import Callable, Coroutine
from typing import Any

from common.db import Database, DatabaseSettings
from common.kafka.consumer import ConsumerRunner, Subscription, create_consumer
from common.kafka.producer import AIOProducer
from common.kafka.settings import KafkaSettings
from common.logging import configure_logging, get_logger
from common.metrics import start_metrics_server
from common.relay import OutboxRelay

log = get_logger()


class WorkerSettings(DatabaseSettings, KafkaSettings):
    """Each worker owns one pool, consumer group and relay candidate."""


async def run_worker(
    service: str,
    settings: WorkerSettings,
    group: str,
    subscription: Callable[[Database], Subscription],
    background: Callable[[Database], Coroutine[Any, Any, None]],
) -> int:
    application = f"{service}-worker"
    configure_logging(application, settings.log_level)
    if settings.metrics_port:
        start_metrics_server(settings.metrics_port)
    bootstrap = settings.kafka_bootstrap_servers
    db = await Database.open(
        settings, application_name=application, acquire_timeout_s=30.0, stateless=True
    )
    producer = AIOProducer(bootstrap, client_id=application)
    consumer = create_consumer(bootstrap, group_id=group, client_id=application)
    runner = ConsumerRunner(
        consumer,
        name=group,
        subscriptions=[subscription(db)],
        dead_letters=producer,
    )
    relay = OutboxRelay(
        service,
        database_url=settings.database_url.get_secret_value(),
        bootstrap_servers=bootstrap,
    )
    tasks = {
        "outbox-relay": asyncio.create_task(relay.run(), name="outbox-relay"),
        "background": asyncio.create_task(background(db), name="background"),
        "consumer": asyncio.create_task(runner.run(), name="consumer"),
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
        for name in ("outbox-relay", "background"):
            tasks[name].cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
        await consumer.close()
        await producer.close()
        await db.close()
    return exit_code
