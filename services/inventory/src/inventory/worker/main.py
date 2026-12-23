import asyncio
import sys

from common.worker import WorkerSettings, run_worker
from inventory.worker.commands import CONSUMER_GROUP, InventoryCommandHandler
from inventory.worker.sweeper import ExpirySweeper


def run() -> None:
    settings = WorkerSettings()  # pyright: ignore[reportCallIssue]
    sys.exit(
        asyncio.run(
            run_worker(
                "inventory",
                settings,
                CONSUMER_GROUP,
                lambda db: InventoryCommandHandler(db).subscription(),
                lambda db: ExpirySweeper(db).run(),
            )
        )
    )
