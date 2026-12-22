from fastapi import FastAPI

from common.server import serve

app = FastAPI(title="Payment_Mock")


def run() -> None:
    serve("payment_mock.api.main:app")
