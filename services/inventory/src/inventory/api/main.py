from common.app import create_app
from common.server import serve

app = create_app("inventory", title="Inventory_Service")


def run() -> None:
    serve("inventory.api.main:app")
