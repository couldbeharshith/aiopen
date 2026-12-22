from common.app import create_app
from common.server import serve
from inventory.api import reserve
from inventory.api.runtime import lifespan

app = create_app("inventory", [reserve.router], lifespan, title="Inventory_Service")


def run() -> None:
    serve("inventory.api.main:app")
