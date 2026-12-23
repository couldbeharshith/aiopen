import math
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Request
from prometheus_client import Counter
from pydantic import PositiveInt
from redis.asyncio import Redis
from redis.exceptions import RedisError

from common.problems import ProblemError
from common.settings import ServiceSettings

rejected = Counter("admission_rejections", "Requests rejected before business logic", ["reason"])

# Redis time keeps all replicas on the same clock. Check both budgets before charging either.
_RATE = """
local t=redis.call('TIME')
local now=t[1]*1000000+t[2]
local next={}
for i,key in ipairs(KEYS) do
  local step=1000000/tonumber(ARGV[i*2-1])
  next[i]=math.max(now,tonumber(redis.call('GET',key)) or 0)+step
  local wait=next[i]-now-step*tonumber(ARGV[i*2])
  if wait>0 then return math.ceil(wait/1000) end
end
for i,key in ipairs(KEYS) do
  redis.call('SET',key,next[i],'PX',math.ceil((next[i]-now)/1000))
end
return 0
"""


class LimitSettings(ServiceSettings):
    redis_url: str = "redis://redis:6379/0"
    max_in_flight: PositiveInt = 512
    rate_limit_user_rps: PositiveInt = 20
    rate_limit_user_burst: PositiveInt = 40
    rate_limit_ip_rps: PositiveInt = 5000
    rate_limit_ip_burst: PositiveInt = 10000
    rate_limit_login_ip_rps: PositiveInt = 2
    rate_limit_login_ip_burst: PositiveInt = 20
    admission_rate: PositiveInt = 50
    admission_pass_ttl_s: PositiveInt = 120


def overload(reason: str, seconds: float = 1) -> ProblemError:
    rejected.labels(reason).inc()
    return ProblemError(
        429,
        reason,
        "Retry after the indicated delay.",
        headers={"Retry-After": str(max(1, math.ceil(seconds)))},
    )


class Limits:
    def __init__(self) -> None:
        self.settings = LimitSettings()
        self.redis: Any = Redis.from_url(  # pyright: ignore[reportUnknownMemberType]
            self.settings.redis_url,
            socket_connect_timeout=0.2,
            socket_timeout=0.2,
            decode_responses=True,
        )
        self.rate = self.redis.register_script(_RATE)
        self.active = 0

    @asynccontextmanager
    async def admit(self, request: Request, user: str | None = None) -> AsyncGenerator[None]:
        s = self.settings
        if self.active >= s.max_in_flight:
            raise overload("OVERLOADED")
        self.active += 1
        try:
            ip = request.headers.get("x-real-ip") or (
                request.client.host if request.client else "unknown"
            )
            route = request.url.path
            keys = [f"ip:{route}:{ip}"]
            args = [s.rate_limit_login_ip_rps, s.rate_limit_login_ip_burst]
            if user:
                keys.append(f"user:{route}:{user}")
                args = [
                    s.rate_limit_ip_rps,
                    s.rate_limit_ip_burst,
                    s.rate_limit_user_rps,
                    s.rate_limit_user_burst,
                ]
            wait = await self.rate(keys=keys, args=args)
            if wait:
                raise overload("RATE_LIMITED", wait / 1000)
            yield
        except RedisError:
            raise ProblemError(
                503,
                "ADMISSION_UNAVAILABLE",
                "Admission temporarily unavailable.",
                headers={"Retry-After": "1"},
            ) from None
        finally:
            self.active -= 1
