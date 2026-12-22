from fastapi import FastAPI

from common.server import serve

app = FastAPI(title="Checkout_Service")


def run() -> None:
    serve("checkout.api.main:app")
