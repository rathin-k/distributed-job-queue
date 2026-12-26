"""All Redis queue operations live here: enqueue, claim, lease, retry, bury.

Layout in Redis:
  queue:high / queue:default / queue:low   lists of job ids waiting to run
  leases                                   sorted set: id -> lease expiry time
  delayed                                  sorted set: id -> time it should run
  queue:dead                               list: dead-letter queue
  job:priority                             hash: id -> priority (where it returns to)
"""
import time

import redis

from app.config import (
    DEAD_KEY,
    DELAYED_KEY,
    LEASE_SECONDS,
    LEASES_KEY,
    PRIORITY_KEY,
    QUEUE_BY_PRIORITY,
    QUEUE_ORDER,
    REDIS_URL,
)

from app.metrics import LEASE_RECOVERIES  # noqa: E402

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

# Atomically take one id off the highest-priority non-empty queue AND record a
# lease for it. KEYS: high, normal, low queues, then leases.
CLAIM_LUA = """
for i = 1, 3 do
  local id = redis.call('RPOP', KEYS[i])
  if id then
    redis.call('ZADD', KEYS[4], ARGV[1], id)
    return id
  end
end
return false
"""

# Move every id in a sorted set whose score (a time) has passed onto the queue
# that matches its priority. Used twice: expired leases -> front of its queue,
# due retries/scheduled jobs -> back of its queue.
# KEYS: the sorted set, high, normal, low queues, priority hash.
MOVE_DUE_LUA = """
local queues = {high = KEYS[2], normal = KEYS[3], low = KEYS[4]}
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local p = redis.call('HGET', KEYS[5], id)
  redis.call('%s', queues[p] or queues['normal'], id)
end
return ids
"""

# Job failed but may be retried: drop the lease and schedule it, in one step.
RETRY_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
return 1
"""

# Job failed for good: drop the lease, put it in the dead-letter queue.
BURY_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('LPUSH', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
return 1
"""

# Given active jobs from Postgres, restore the ones Redis has lost track of.
# Lost + due -> back on its queue. Lost + scheduled for later -> back in the
# delayed set (never run early). One script = one atomic step.
# KEYS: high, normal, low queues, leases, delayed, priority hash.
# ARGV: now, then repeating triples: id, priority, run_at ('' if none).
REQUEUE_MISSING_LUA = """
local queues = {high = KEYS[1], normal = KEYS[2], low = KEYS[3]}
local present = {}
for i = 1, 3 do
  for _, id in ipairs(redis.call('LRANGE', KEYS[i], 0, -1)) do
    present[id] = true
  end
end
local now = tonumber(ARGV[1])
local fixed = {}
for i = 2, #ARGV, 3 do
  local id, p, run_at = ARGV[i], ARGV[i + 1], tonumber(ARGV[i + 2])
  if not present[id]
     and not redis.call('ZSCORE', KEYS[4], id)
     and not redis.call('ZSCORE', KEYS[5], id) then
    redis.call('HSET', KEYS[6], id, p)
    if run_at and run_at > now then
      redis.call('ZADD', KEYS[5], run_at, id)
    else
      redis.call('LPUSH', queues[p] or queues['normal'], id)
    end
    table.insert(fixed, id)
  end
end
return fixed
"""

_claim = r.register_script(CLAIM_LUA)
_reap = r.register_script(MOVE_DUE_LUA % "RPUSH")
_promote = r.register_script(MOVE_DUE_LUA % "LPUSH")
_retry = r.register_script(RETRY_LUA)
_bury = r.register_script(BURY_LUA)
_requeue_missing = r.register_script(REQUEUE_MISSING_LUA)


def enqueue(job_id: str, priority: str = "normal") -> None:
    pipe = r.pipeline()  # MULTI/EXEC: both happen or neither
    pipe.hset(PRIORITY_KEY, job_id, priority)
    pipe.lpush(QUEUE_BY_PRIORITY[priority], job_id)
    pipe.execute()


def enqueue_at(job_id: str, run_at: float, priority: str = "normal") -> None:
    """Schedule a job for a future time (unix timestamp)."""
    pipe = r.pipeline()
    pipe.hset(PRIORITY_KEY, job_id, priority)
    pipe.zadd(DELAYED_KEY, {job_id: run_at})
    pipe.execute()


def claim() -> str | None:
    """Take the next job id (highest priority first) and hold a lease on it."""
    return _claim(keys=QUEUE_ORDER + [LEASES_KEY], args=[time.time() + LEASE_SECONDS])


def extend_lease(job_id: str) -> None:
    """Heartbeat. xx=True: only update if the lease still exists."""
    r.zadd(LEASES_KEY, {job_id: time.time() + LEASE_SECONDS}, xx=True)


def release(job_id: str) -> None:
    """Job finished: drop its lease and its priority record."""
    pipe = r.pipeline()
    pipe.zrem(LEASES_KEY, job_id)
    pipe.hdel(PRIORITY_KEY, job_id)
    pipe.execute()


def reap_expired() -> list[str]:
    """Requeue jobs whose worker stopped sending heartbeats."""
    ids = _reap(keys=[LEASES_KEY] + QUEUE_ORDER + [PRIORITY_KEY], args=[time.time()])
    if ids:
        LEASE_RECOVERIES.inc(len(ids))
    return ids


def schedule_retry(job_id: str, run_at: float) -> None:
    _retry(keys=[LEASES_KEY, DELAYED_KEY], args=[job_id, run_at])


def promote_due() -> list[str]:
    """Move retries and scheduled jobs whose time has come onto their queue."""
    return _promote(keys=[DELAYED_KEY] + QUEUE_ORDER + [PRIORITY_KEY], args=[time.time()])


def bury(job_id: str) -> None:
    _bury(keys=[LEASES_KEY, DEAD_KEY, PRIORITY_KEY], args=[job_id])


def requeue_missing(jobs: list[tuple[str, str, float | str]]) -> list[str]:
    """jobs: (id, priority, run_at timestamp or '') for each active job."""
    if not jobs:
        return []
    args: list = [time.time()]
    for job_id, priority, run_at in jobs:
        args += [job_id, priority, run_at]
    return _requeue_missing(
        keys=QUEUE_ORDER + [LEASES_KEY, DELAYED_KEY, PRIORITY_KEY], args=args
    )


# ---- Side-effect guards ---------------------------------------------------
# A job can run twice (a slow worker loses its lease). Tasks use these to
# avoid repeating a side effect that already happened.

def was_done(job_id: str, step: str) -> bool:
    return bool(r.exists(f"done:{job_id}:{step}"))


def mark_done(job_id: str, step: str, ttl_seconds: int = 86400) -> None:
    r.set(f"done:{job_id}:{step}", 1, ex=ttl_seconds)
