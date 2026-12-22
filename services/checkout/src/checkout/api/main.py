from common.app import create_app
from common.server import serve

app = create_app("checkout", title="Checkout_Service")


def run() -> None:
    serve("checkout.api.main:app")
