import os

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg2://jobs:jobs@localhost:5432/jobs"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

QUEUE_KEY = "queue:default"  # list: ids waiting to run
LEASES_KEY = "leases"  # sorted set: id -> time its lease expires

LEASE_SECONDS = float(os.getenv("LEASE_SECONDS", "30"))
REAP_INTERVAL = float(os.getenv("REAP_INTERVAL", "5"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "0.2"))
