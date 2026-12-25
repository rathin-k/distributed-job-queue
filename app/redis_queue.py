"""All Redis queue operations live here: enqueue, claim, lease, reap."""
import time

import redis

from app.config import LEASE_SECONDS, LEASES_KEY, QUEUE_KEY, REDIS_URL

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

# Atomically take one id off the queue AND record a lease for it.
# Without this being atomic, a crash between the two steps loses the job.
CLAIM_LUA = """
local id = redis.call('RPOP', KEYS[1])
if not id then return false end
redis.call('ZADD', KEYS[2], ARGV[1], id)
return id
"""

# Atomically move every expired lease back to the front of the queue.
REAP_LUA = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('RPUSH', KEYS[2], id)
end
return ids
"""

_claim = r.register_script(CLAIM_LUA)
_reap = r.register_script(REAP_LUA)


def enqueue(job_id: str) -> None:
    r.lpush(QUEUE_KEY, job_id)


def claim() -> str | None:
    """Take the next job id and hold a lease on it. None if queue is empty."""
    return _claim(keys=[QUEUE_KEY, LEASES_KEY], args=[time.time() + LEASE_SECONDS])


def extend_lease(job_id: str) -> None:
    """Heartbeat. xx=True: only update if the lease still exists."""
    r.zadd(LEASES_KEY, {job_id: time.time() + LEASE_SECONDS}, xx=True)


def release(job_id: str) -> None:
    r.zrem(LEASES_KEY, job_id)


def reap_expired() -> list[str]:
    """Requeue jobs whose worker stopped sending heartbeats."""
    return _reap(keys=[LEASES_KEY, QUEUE_KEY], args=[time.time()])
