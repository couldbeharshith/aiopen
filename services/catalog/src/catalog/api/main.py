from fastapi import FastAPI

from blinkut_common.server import serve

app = FastAPI(title="Catalog_Service")


def run() -> None:
    serve("catalog.api.main:app")
