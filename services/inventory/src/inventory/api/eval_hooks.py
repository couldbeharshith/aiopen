import asyncio
from http import HTTPStatus
from typing import Annotated

from fastapi import Query
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError

from common.app import OrjsonResponse, create_router
from common.logging import get_logger
from common.problems import ProblemError
from inventory.admission import sku_key
from inventory.api.fields import SKU_PART_MAX_LENGTH, SkuPart, problem
from inventory.api.runtime import Runtime
from inventory.identity import issue_eval_users
from inventory.seed import seed_sku, sku_stats

MAX_EVAL_USERS = 10_000
MAX_STOCK = 1_000_000_000
MAX_PRICE_PAISE = 10**12

_log = get_logger("inventory.eval")

StrictInt = Annotated[int, Field(strict=True)]
SkuQuery = Annotated[str, Query(min_length=1, max_length=SKU_PART_MAX_LENGTH)]


class EvalSetupRequest(BaseModel):
    model_config = ConfigDict(frozen=True, coerce_numbers_to_str=True)

    store_id: SkuPart
    product_id: SkuPart
    stock: Annotated[StrictInt, Field(ge=0, le=MAX_STOCK)]
    users: Annotated[StrictInt, Field(ge=0, le=MAX_EVAL_USERS)]
    flash: Annotated[bool, Field(strict=True)] = False
    per_user_limit: Annotated[StrictInt, Field(ge=1, le=MAX_STOCK)] | None = None
    price: (
        Annotated[StrictInt, Field(ge=0, le=MAX_PRICE_PAISE, description="Unit price in paise.")]
        | None
    ) = None


class EvalUser(BaseModel):
    id: str
    token: str


class EvalSetupResponse(BaseModel):
    users: list[EvalUser]


class EvalStatsResponse(BaseModel):
    store_id: str
    product_id: str
    total: int
    available: int
    held: int
    confirmed: int
    oversell_count: int
    active_reservations: int
    reservation_held: int
    reservation_confirmed: int


router = create_router(tags=["eval"])


@router.post(
    "/api/eval/setup",
    summary="Seed one store and product and issue eval users",
    response_class=OrjsonResponse,
    responses={
        200: {"model": EvalSetupResponse},
        422: problem("Invalid body (VALIDATION_FAILED)"),
        429: problem("Overloaded (OVERLOADED), with Retry-After"),
        503: problem("Database unavailable or busy, with Retry-After"),
    },
)
async def eval_setup(body: EvalSetupRequest, runtime: Runtime) -> OrjsonResponse:
    result = await seed_sku(
        runtime.db,
        body.store_id,
        body.product_id,
        body.stock,
        is_flash=body.flash,
        per_user_limit=body.per_user_limit,
        price_paise=body.price,
    )
    runtime.batcher.forget(body.store_id, body.product_id)
    key = sku_key(body.store_id, body.product_id)
    try:
        async with runtime.admission.redis.pipeline() as pipe:
            pipe.set(key, str(int(body.flash)), ex=60)
            pipe.delete("queue:" + key, "used:" + key)
            await pipe.execute()
    except RedisError:
        _log.warning("flash.cache_unavailable")
    users = (
        await asyncio.to_thread(
            issue_eval_users,
            runtime.identity_key,
            body.users,
            runtime.settings.access_token_ttl_s,
        )
        if body.users
        else []
    )
    _log.info(
        "eval.seeded",
        store_id=body.store_id,
        product_id=body.product_id,
        stock=body.stock,
        flash=body.flash,
        users=body.users,
        released=result.released,
        epoch=result.stock.epoch,
        version=result.stock.version,
    )
    return OrjsonResponse({"users": users})


@router.get(
    "/api/eval/stats",
    summary="Counters and Oversell_Count of one store and product",
    responses={
        404: problem("Unknown store or product (NOT_FOUND)"),
        422: problem("Missing or invalid query parameter (VALIDATION_FAILED)"),
    },
)
async def eval_stats(
    store_id: SkuQuery, product_id: SkuQuery, runtime: Runtime
) -> EvalStatsResponse:
    stats = await sku_stats(runtime.db, store_id, product_id)
    if stats is None:
        raise ProblemError(HTTPStatus.NOT_FOUND, "NOT_FOUND", "Unknown store or product.")
    return EvalStatsResponse(
        store_id=store_id,
        product_id=product_id,
        total=stats.stock.total,
        available=stats.stock.available,
        held=stats.stock.held,
        confirmed=stats.stock.confirmed,
        oversell_count=stats.oversell_count,
        active_reservations=stats.active_reservations,
        reservation_held=stats.active_qty,
        reservation_confirmed=stats.confirmed_qty,
    )
