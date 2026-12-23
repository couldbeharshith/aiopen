from common.db import Database
from common.limits import Limits, overload

# Reserve one ticket per user. Abandoned tickets expire, and polling preserves FIFO rank.
_QUEUE = """
local user,limit,ttl=ARGV[1],tonumber(ARGV[2]),tonumber(ARGV[3])
local t=redis.call('TIME')
local now=t[1]*1000000+t[2]
local queue=KEYS[1]
redis.call('ZREMRANGEBYSCORE',queue,'-inf',now-ttl*1000000)
redis.call('ZADD',queue,'NX',now,user)
redis.call('EXPIRE',queue,ttl)
local rank=redis.call('ZRANK',queue,user)
local used=tonumber(redis.call('GET',KEYS[2])) or 0
if rank+used>=limit then return rank+1 end
redis.call('ZREM',queue,user)
if redis.call('INCR',KEYS[2])==1 then redis.call('PEXPIRE',KEYS[2],1000) end
return 0
"""


def sku_key(store: str, product: str) -> str:
    return f"flash:{len(store)}:{store}:{product}"


class Admission(Limits):
    def __init__(self, db: Database):
        super().__init__()
        self.db = db
        self.queue = self.redis.register_script(_QUEUE)

    async def wait(self, store: str, product: str, user: str):
        key = sku_key(store, product)
        flash = await self.redis.get(key)
        if flash is None:
            async with self.db.acquire() as conn:
                value = await conn.fetchval(
                    "SELECT is_flash FROM inventory WHERE store_id=$1 AND product_id=$2",
                    store,
                    product,
                )
            if value is None:
                return
            flash = str(int(value))
            await self.redis.set(key, flash, ex=60, nx=True)
        if flash == "1":
            rate = self.settings.admission_rate
            position = await self.queue(
                keys=["queue:" + key, "used:" + key],
                args=[user, rate, self.settings.admission_pass_ttl_s],
            )
            if position:
                error = overload("WAITING_ROOM", position / rate)
                error.headers = {**(error.headers or {}), "X-Queue-Position": str(position)}
                raise error
