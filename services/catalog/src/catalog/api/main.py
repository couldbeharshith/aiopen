from common.app import create_app
from common.server import serve

app = create_app("catalog", title="Catalog_Service")


def run() -> None:
    serve("catalog.api.main:app")
