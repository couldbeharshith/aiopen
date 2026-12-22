from common.app import create_app
from common.server import serve

app = create_app("payment-mock", title="Payment_Mock")


def run() -> None:
    serve("payment_mock.api.main:app")
