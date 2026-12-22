from fastapi import FastAPI

from blinkut_common.server import serve

app = FastAPI(title="Notification_Worker")


def run() -> None:
    serve("notifier.api.main:app")
