from common.app import create_app
from common.server import serve

app = create_app("ops-copilot", title="Ops_Copilot")


def run() -> None:
    serve("ops_copilot.api.main:app")
