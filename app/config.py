import os

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql+psycopg2://jobs:jobs@localhost:5432/jobs"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

QUEUE_KEY = "queue:default"
