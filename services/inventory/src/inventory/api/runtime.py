from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, FastAPI, Request

from common.app import readiness
from common.auth import install_auth, load_access_token_verifier
from common.db import Database
from inventory.batcher import ReserveBatcher
from inventory.settings import InventoryApiSettings

APPLICATION_NAME = "inventory-api"


@dataclass(frozen=True, slots=True)
class InventoryRuntime:
    """Per-process resources of the inventory API, created in the lifespan."""

    settings: InventoryApiSettings
    db: Database
    batcher: ReserveBatcher


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    settings = InventoryApiSettings()  # pyright: ignore[reportCallIssue]
    install_auth(app, access_verifier=load_access_token_verifier(settings))
    db = await Database.open(settings, application_name=APPLICATION_NAME)
    batcher = ReserveBatcher.from_settings(db, settings)
    app.state.inventory = InventoryRuntime(settings=settings, db=db, batcher=batcher)
    readiness(app).add("postgres", db.ping)
    try:
        yield
    finally:
        readiness(app).remove("postgres")
        await batcher.aclose()
        await db.close()


def get_runtime(request: Request) -> InventoryRuntime:
    return request.app.state.inventory


Runtime = Annotated[InventoryRuntime, Depends(get_runtime)]
