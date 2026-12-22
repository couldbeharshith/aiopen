from fastapi import FastAPI

from blinkut_common.server import serve

app = FastAPI(title="Inventory_Service")


def run() -> None:
    serve("inventory.api.main:app")
