from common.app import create_app
from common.server import serve

app = create_app("notifier", title="Notification_Worker")


def run() -> None:
    serve("notifier.api.main:app")
