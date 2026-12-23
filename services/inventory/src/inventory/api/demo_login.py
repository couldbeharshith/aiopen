from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from fastapi import Request
from pydantic import BaseModel, ConfigDict, StringConstraints

from common.app import create_router
from common.logging import get_logger
from inventory.api.fields import problem
from inventory.api.runtime import Runtime
from inventory.identity import issue_user

DISPLAY_NAME_MAX_LENGTH = 64

_log = get_logger("inventory.demo_login")

DisplayName = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=DISPLAY_NAME_MAX_LENGTH,
        pattern=r"^[^\x00-\x1f\x7f]+$",
    ),
]


class DemoLoginRequest(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: DisplayName


class DemoLoginResponse(BaseModel):
    user_id: UUID
    token: str
    expires_at: datetime


router = create_router(tags=["auth"])


@router.post(
    "/api/auth/demo-login",
    summary="Create a demo user and return an Access_Token",
    responses={422: problem("Missing or invalid name (VALIDATION_FAILED)")},
)
async def demo_login(
    body: DemoLoginRequest, runtime: Runtime, request: Request
) -> DemoLoginResponse:
    async with runtime.admission.admit(request):
        user = issue_user(runtime.identity_key, body.name, runtime.settings.access_token_ttl_s)
    _log.info("auth.demo_login", user_id=user.user_id)
    return DemoLoginResponse(
        user_id=UUID(user.user_id),
        token=user.token,
        expires_at=datetime.fromtimestamp(user.expires_at, UTC),
    )
