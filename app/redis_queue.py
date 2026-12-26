"""All Redis queue operations live here: enqueue, claim, lease, retry, bury."""
import time

import redis

from app.config import (
    DEAD_KEY,
    DELAYED_KEY,
    LEASE_SECONDS,
    LEASES_KEY,
    QUEUE_KEY,
    REDIS_URL,
)

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

# Atomically take one id off the queue AND record a lease for it.
# Without this being atomic, a crash between the two steps loses the job.
CLAIM_LUA = """
local id = redis.call('RPOP', KEYS[1])
if not id then return false end
redis.call('ZADD', KEYS[2], ARGV[1], id)
return id
"""

# Move every id in a sorted set whose score (a time) has passed onto a list.
# Used twice: expired leases -> front of queue, due retries -> back of queue.
MOVE_DUE_LUA = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('%s', KEYS[2], id)
end
return ids
"""

# Job failed but may be retried: drop the lease and schedule it, in one step.
RETRY_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
return 1
"""

# Job failed for good: drop the lease and put it in the dead-letter queue.
BURY_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('LPUSH', KEYS[2], ARGV[1])
return 1
"""

_claim = r.register_script(CLAIM_LUA)
_reap = r.register_script(MOVE_DUE_LUA % "RPUSH")
_promote = r.register_script(MOVE_DUE_LUA % "LPUSH")
_retry = r.register_script(RETRY_LUA)
_bury = r.register_script(BURY_LUA)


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


def schedule_retry(job_id: str, run_at: float) -> None:
    _retry(keys=[LEASES_KEY, DELAYED_KEY], args=[job_id, run_at])


def promote_due() -> list[str]:
    """Move retries whose wait is over back onto the queue."""
    return _promote(keys=[DELAYED_KEY, QUEUE_KEY], args=[time.time()])


def bury(job_id: str) -> None:
    _bury(keys=[LEASES_KEY, DEAD_KEY], args=[job_id])


# ---- Side-effect guards ---------------------------------------------------
# A job can run twice (a slow worker loses its lease). Tasks use these to
# avoid repeating a side effect that already happened.

def was_done(job_id: str, step: str) -> bool:
    return bool(r.exists(f"done:{job_id}:{step}"))


def mark_done(job_id: str, step: str, ttl_seconds: int = 86400) -> None:
    r.set(f"done:{job_id}:{step}", 1, ex=ttl_seconds)


# ---- Reconciler support ---------------------------------------------------

# Given ids that Postgres says are still active, push back onto the queue the
# ones Redis has lost track of (not queued, not leased, not waiting to retry).
# One script = one atomic step, so two reconcilers can never both re-enqueue.
REQUEUE_MISSING_LUA = """
local in_queue = {}
for _, id in ipairs(redis.call('LRANGE', KEYS[1], 0, -1)) do
  in_queue[id] = true
end
local requeued = {}
for _, id in ipairs(ARGV) do
  if not in_queue[id]
     and not redis.call('ZSCORE', KEYS[2], id)
     and not redis.call('ZSCORE', KEYS[3], id) then
    redis.call('LPUSH', KEYS[1], id)
    table.insert(requeued, id)
  end
end
return requeued
"""

_requeue_missing = r.register_script(REQUEUE_MISSING_LUA)


def requeue_missing(job_ids: list[str]) -> list[str]:
    if not job_ids:
        return []
    return _requeue_missing(keys=[QUEUE_KEY, LEASES_KEY, DELAYED_KEY], args=job_ids)
