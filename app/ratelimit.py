"""Per-client rate limiting with a token bucket stored in Redis.

Each client has a bucket that holds up to `burst` tokens and refills at
`per_second` tokens per second. Each request takes one token; with an empty
bucket the request is refused until enough time has passed.
"""
from dataclasses import dataclass

from app.redis_queue import r

# The whole check-refill-take cycle runs as one atomic script, so concurrent
# requests can never spend the same token. It uses Redis's own clock (TIME),
# so several API servers agree on the time.
TOKEN_BUCKET_LUA = """
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end

tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end

redis.call('HSET', KEYS[1],
  'tokens', string.format('%.6f', tokens),
  'ts', string.format('%.6f', now))
-- once the bucket would be full again there is nothing worth remembering
redis.call('EXPIRE', KEYS[1], math.ceil(capacity / rate) + 1)
return {allowed, string.format('%.6f', tokens), string.format('%.6f', retry_after)}
"""

_bucket = r.register_script(TOKEN_BUCKET_LUA)


@dataclass
class Decision:
    allowed: bool
    remaining: int  # whole tokens left after this request
    retry_after: float  # seconds until a refused request could succeed


def bucket_key(client_id: str) -> str:
    return f"ratelimit:{client_id}"


def check_rate_limit(
    client_id: str, burst: int, per_second: float, cost: int = 1
) -> Decision:
    allowed, tokens, retry_after = _bucket(
        keys=[bucket_key(client_id)], args=[burst, per_second, cost]
    )
    return Decision(
        allowed=bool(int(allowed)),
        remaining=int(float(tokens)),
        retry_after=float(retry_after),
    )
