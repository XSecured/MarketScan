"""Redis storage."""
import json
from typing import List, Optional

from .signals import LevelHit

LEVEL_TTL = 259_200      # 3 days, unchanged
DAY_TTL = 90_000         # 25 hours, unchanged


class RedisStore:
    def __init__(self, redis, prefix: str = "reversal_bot"):
        self.redis, self.prefix = redis, prefix

    @classmethod
    def from_url(cls, url: str) -> "RedisStore":
        from redis.asyncio import Redis
        return cls(Redis.from_url(url, decode_responses=True))

    async def close(self):
        await self.redis.aclose()

    def _key(self, name: str) -> str:
        return f"{self.prefix}:{name}"

    async def save_levels(self, levels: List[LevelHit]):
        if not levels:
            return
        async with self.redis.pipeline() as pipe:
            for r in levels:
                pipe.set(self._key(f"level:{r.exchange}:{r.market}:{r.symbol}:{r.interval}"),
                         json.dumps(r.to_dict()), ex=LEVEL_TTL)
                pipe.delete(self._key(f"level:{r.exchange}:{r.symbol}:{r.interval}"))   # old key format
            await pipe.execute()

    async def get_levels(self) -> list:
        """[(redis_key, level_dict)]. SCAN may repeat keys, so they are de-duplicated."""
        keys = sorted({k async for k in self.redis.scan_iter(match=self._key("level:*"), count=1000)})
        out = []
        for i in range(0, len(keys), 500):
            batch = keys[i:i + 500]
            out += [(k, json.loads(v)) for k, v in zip(batch, await self.redis.mget(batch)) if v]
        return out

    async def purge_levels(self, excluded: set) -> int:
        """Drops saved levels of symbols that are now filtered out: {(exchange, market, symbol)}."""
        doomed = [k for k, d in await self.get_levels()
                  if (d["exchange"], d["market"], d["symbol"]) in excluded]
        if doomed:
            await self.redis.delete(*doomed)
        return len(doomed)

    async def record_hit(self, hit: LevelHit, level_key: str) -> bool:
        """Stores the hit and removes its level atomically. The first detection time is kept."""
        member = json.dumps(hit.identity(), sort_keys=True)
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.zadd(self._key("daily_hits"), {member: hit.hit_timestamp}, nx=True)
            pipe.expire(self._key("daily_hits"), DAY_TTL)
            pipe.delete(level_key)
            added = (await pipe.execute())[0]
        return bool(added)

    async def get_daily_hits(self) -> List[LevelHit]:
        rows = await self.redis.zrevrange(self._key("daily_hits"), 0, -1, withscores=True)
        return [LevelHit.from_dict({**json.loads(m), "hit_timestamp": score}) for m, score in rows]

    async def clear_daily_hits(self):
        await self.redis.delete(self._key("daily_hits"))

    async def get_json(self, name: str):
        raw = await self.redis.get(self._key(name))
        return json.loads(raw) if raw else None

    async def set_json(self, name: str, value, ttl: int):
        await self.redis.set(self._key(name), json.dumps(value), ex=ttl)

    async def delete(self, name: str):
        await self.redis.delete(self._key(name))

    async def get_message_ids(self) -> list:
        return await self.get_json("message_ids") or []

    async def save_message_ids(self, ids: list):
        await self.set_json("message_ids", ids, DAY_TTL)


class NullStore:
    """Dry run: remembers nothing, writes nothing."""
    async def get_json(self, name: str) -> Optional[list]:
        return None

    async def set_json(self, name: str, value, ttl: int):
        pass

    async def close(self):
        pass
