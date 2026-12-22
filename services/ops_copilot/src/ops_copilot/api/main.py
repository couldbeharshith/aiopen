from fastapi import FastAPI

from blinkut_common.server import serve

app = FastAPI(title="Ops_Copilot")


def run() -> None:
    serve("ops_copilot.api.main:app")
