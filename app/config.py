import os

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg2://jobs:jobs@localhost:5432/jobs"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

QUEUE_HIGH = "queue:high"  # lists: ids waiting to run, one per priority
QUEUE_KEY = "queue:default"  # normal priority
QUEUE_LOW = "queue:low"
QUEUE_ORDER = [QUEUE_HIGH, QUEUE_KEY, QUEUE_LOW]  # workers claim in this order
QUEUE_BY_PRIORITY = {"high": QUEUE_HIGH, "normal": QUEUE_KEY, "low": QUEUE_LOW}
PRIORITY_KEY = "job:priority"  # hash: id -> priority, so retries/recovery know where to go
LEASES_KEY = "leases"  # sorted set: id -> time its lease expires
DELAYED_KEY = "delayed"  # sorted set: id -> time it should be retried
DEAD_KEY = "queue:dead"  # list: dead-letter queue

LEASE_SECONDS = float(os.getenv("LEASE_SECONDS", "30"))
REAP_INTERVAL = float(os.getenv("REAP_INTERVAL", "5"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "0.2"))

MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "1"))  # seconds
BACKOFF_MAX = float(os.getenv("BACKOFF_MAX", "60"))  # seconds

RECONCILE_INTERVAL = float(os.getenv("RECONCILE_INTERVAL", "30"))  # how often to check
RECONCILE_GRACE = float(os.getenv("RECONCILE_GRACE", "60"))  # ignore jobs younger than this

# Rate limit for job submissions: each client may burst up to RATE_LIMIT_BURST
# requests, then is limited to RATE_LIMIT_PER_SECOND on average.
RATE_LIMIT_BURST = int(os.getenv("RATE_LIMIT_BURST", "20"))
RATE_LIMIT_PER_SECOND = float(os.getenv("RATE_LIMIT_PER_SECOND", "5"))

METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))  # each worker serves /metrics here
