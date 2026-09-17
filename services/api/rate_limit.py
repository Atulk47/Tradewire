"""Per-account rate limiting via a Redis token bucket (spec §6.1).

50 requests/second per account with a burst of 100, implemented as a single Lua
script so the read-modify-write is atomic inside Redis (no race between checking
and consuming a token). Exceeding the limit raises a 429 Problem with
``Retry-After``.
"""

from __future__ import annotations

from redis.asyncio import Redis

from services.api.problems import Problem

RATE_PER_SECOND = 50
BURST = 100

# KEYS[1] = bucket key; ARGV = rate, burst, now_ms, requested.
# Returns {allowed (0/1), retry_after_ms}.
_LUA = """
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then tokens = burst; ts = now end
local delta = math.max(0, now - ts) / 1000.0
tokens = math.min(burst, tokens + delta * rate)
local allowed = 0
local retry_after_ms = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  retry_after_ms = math.ceil((requested - tokens) / rate * 1000)
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
return {allowed, retry_after_ms}
"""


class RateLimiter:
    def __init__(self, redis: Redis, rate: int = RATE_PER_SECOND, burst: int = BURST) -> None:
        self._redis = redis
        self._rate = rate
        self._burst = burst
        self._script = redis.register_script(_LUA)

    async def check(self, account_id: str, now_ms: int) -> None:
        """Consume one token for ``account_id`` or raise a 429 Problem."""
        allowed, retry_after_ms = await self._script(
            keys=[f"ratelimit:{account_id}"],
            args=[self._rate, self._burst, now_ms, 1],
        )
        if not int(allowed):
            retry_after_s = max(1, round(int(retry_after_ms) / 1000))
            raise Problem(
                status=429,
                title="Too Many Requests",
                detail=f"Rate limit is {self._rate}/s (burst {self._burst}).",
                headers={"Retry-After": str(retry_after_s)},
            )
