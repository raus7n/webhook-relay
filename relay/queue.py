"""Redis dispatch queue and circuit breaker.

Redis holds only delivery ids. Losing any of it (crash, FLUSHALL, eviction) delays deliveries
until the sweeper pushes them again from Postgres; it can never lose one.

Each endpoint has its own queue, and workers rotate over the active endpoints. A client with a
huge backlog, a slow server or an open circuit therefore cannot hold up anybody else.
"""

from collections.abc import Iterable, Mapping

from redis.asyncio import Redis

P = "{relay}:"  # hash tag keeps every key in one cluster slot, as the Lua script requires
ACTIVE = P + "active"  # zset: endpoint id -> turn at which it was last served

# ARGV: want, per-endpoint cap, breaker threshold, probe ms, then (endpoint, in-flight) pairs
_POP = """
local prefix, want, cap = KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2])
local threshold, probe_ms = tonumber(ARGV[3]), ARGV[4]
local busy = {}
for i = 5, #ARGV, 2 do busy[ARGV[i]] = tonumber(ARGV[i + 1]) end

local active = prefix .. 'active'
local turn = redis.call('INCR', prefix .. 'turn')
local endpoints = redis.call('ZRANGE', active, 0, 199)
local quantum = math.max(1, math.ceil(want / math.max(1, #endpoints)))
local out = {}
for _, ep in ipairs(endpoints) do
  if want <= 0 then break end
  local queue = prefix .. 'q:' .. ep
  local take = math.min(want, quantum, cap - (busy[ep] or 0))
  if take > 0 and redis.call('EXISTS', prefix .. 'open:' .. ep) == 0 then
    if tonumber(redis.call('GET', prefix .. 'fails:' .. ep) or '0') >= threshold then
      -- Cooldown is over (half-open): let exactly one request through to test the endpoint.
      take = 1
      redis.call('SET', prefix .. 'open:' .. ep, 'probe', 'PX', probe_ms)
    end
    local popped = redis.call('ZPOPMIN', queue, take)
    for i = 1, #popped, 2 do out[#out + 1] = popped[i] end
    want = want - #popped / 2
  end
  if redis.call('EXISTS', queue) == 1 then
    redis.call('ZADD', active, turn, ep)
  else
    redis.call('ZREM', active, ep)
  end
end
return out
"""


class Queue:
    def __init__(self, redis: Redis, *, threshold: int, cooldown_s: float, probe_s: float):
        self.redis = redis
        self._threshold = threshold
        self._cooldown_ms = int(cooldown_s * 1000)
        self._probe_ms = int(probe_s * 1000)
        self._pop = redis.register_script(_POP)

    async def push(self, items: Iterable[tuple[int, str, float]]) -> None:
        """items: (delivery id, endpoint id, due time). Pushing the same id twice is harmless."""
        queues: dict[str, dict[str, float]] = {}
        for delivery_id, endpoint_id, due in items:
            queues.setdefault(endpoint_id, {})[str(delivery_id)] = due
        if not queues:
            return
        async with self.redis.pipeline(transaction=True) as pipe:
            for endpoint_id, members in queues.items():
                pipe.zadd(f"{P}q:{endpoint_id}", members, nx=True)
            pipe.zadd(ACTIVE, dict.fromkeys(queues, 0), nx=True)
            await pipe.execute()

    async def pop(self, want: int, cap: int, in_flight: Mapping[str, int]) -> list[int]:
        args: list = [want, cap, self._threshold, self._probe_ms]
        for endpoint_id, n in in_flight.items():
            args += [endpoint_id, n]
        return [int(i) for i in await self._pop(keys=[P], args=args)]

    async def report(self, healthy: set[str], failures: Mapping[str, int]) -> None:
        """Feed the breaker: any success closes it, `threshold` failures in a row open it."""
        if healthy:
            await self.redis.delete(*(f"{P}{k}:{e}" for e in healthy for k in ("fails", "open")))
        for endpoint_id, n in failures.items():
            if endpoint_id in healthy:
                continue
            key = f"{P}fails:{endpoint_id}"
            total = await self.redis.incrby(key, n)
            await self.redis.expire(key, 24 * 3600)
            if total >= self._threshold:
                await self.redis.set(f"{P}open:{endpoint_id}", "open", px=self._cooldown_ms)

    async def reset_breaker(self, endpoint_id: str) -> None:
        await self.redis.delete(f"{P}fails:{endpoint_id}", f"{P}open:{endpoint_id}")
