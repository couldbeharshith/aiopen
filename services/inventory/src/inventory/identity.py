"""Dev identity issuer: Access_Tokens for eval users and demo logins, without a user table."""

import time
from dataclasses import dataclass

import uuid_utils.compat
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from common.auth import issue_access_token

EVAL_USER_NAME_PREFIX = "eval-user-"


@dataclass(frozen=True, slots=True)
class IssuedUser:
    user_id: str
    token: str
    expires_at: int


def new_user_id() -> str:
    return str(uuid_utils.compat.uuid7())


def issue_user(
    key: Ed25519PrivateKey, name: str, ttl_s: int, *, now: float | None = None
) -> IssuedUser:
    """A new user id (UUIDv7) with an Access_Token valid for `ttl_s` from `now`."""
    issued_at = int(time.time() if now is None else now)
    user_id = new_user_id()
    token = issue_access_token(key, user_id, name, ttl_s, now=issued_at)
    return IssuedUser(user_id=user_id, token=token, expires_at=issued_at + ttl_s)


def issue_eval_users(key: Ed25519PrivateKey, count: int, ttl_s: int) -> list[dict[str, str]]:
    """`count` users as `{"id", "token"}` entries, named `eval-user-1` and so on."""
    now = time.time()
    users: list[dict[str, str]] = []
    for index in range(1, count + 1):
        user = issue_user(key, f"{EVAL_USER_NAME_PREFIX}{index}", ttl_s, now=now)
        users.append({"id": user.user_id, "token": user.token})
    return users
