from common.app import create_app
from common.server import serve
from inventory.api import attach, demo_login, eval_hooks, reserve
from inventory.api.runtime import lifespan
from inventory.settings import InventoryRouteSettings

route_settings = InventoryRouteSettings()
routers = [reserve.router, attach.router, demo_login.router]
if route_settings.eval_enabled:
    routers.append(eval_hooks.router)

app = create_app("inventory", routers, lifespan, settings=route_settings, title="Inventory_Service")


def run() -> None:
    serve("inventory.api.main:app")
