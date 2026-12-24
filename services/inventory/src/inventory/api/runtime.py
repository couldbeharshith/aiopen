from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import Depends, FastAPI, Request

from common.app import readiness
from common.auth import (
    install_auth,
    load_access_token_verifier,
    load_identity_key,
    load_service_token_verifier,
)
from common.db import Database
from inventory.admission import Admission
from inventory.batcher import ReserveBatcher
from inventory.settings import InventoryApiSettings

SERVICE_NAME = "inventory"
APPLICATION_NAME = "inventory-api"


@dataclass(frozen=True, slots=True)
class InventoryRuntime:
    """Per-process resources of the inventory API, created in the lifespan."""

    settings: InventoryApiSettings
    db: Database
    batcher: ReserveBatcher
    admission: Admission
    identity_key: Ed25519PrivateKey


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    settings = InventoryApiSettings()  # pyright: ignore[reportCallIssue]
    install_auth(
        app,
        access_verifier=load_access_token_verifier(settings),
        service_verifier=load_service_token_verifier(settings, SERVICE_NAME),
    )
    identity_key = load_identity_key(settings)
    db = await Database.open(settings, application_name=APPLICATION_NAME, stateless=True)
    batcher = ReserveBatcher.from_settings(db, settings)
    admission = Admission(db)
    app.state.inventory = InventoryRuntime(
        settings=settings, db=db, batcher=batcher, identity_key=identity_key, admission=admission
    )
    readiness(app).add("postgres", db.ping)
    try:
        yield
    finally:
        readiness(app).remove("postgres")
        await admission.redis.aclose()
        await batcher.aclose()
        await db.close()


def get_runtime(request: Request) -> InventoryRuntime:
    return request.app.state.inventory


Runtime = Annotated[InventoryRuntime, Depends(get_runtime)]
