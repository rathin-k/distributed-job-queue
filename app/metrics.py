"""Prometheus metrics. This module has no imports from the rest of the app,
so any file can import from it without creating import cycles."""
from prometheus_client import Counter, Histogram

JOBS_SUBMITTED = Counter(
    "jobqueue_jobs_submitted", "Jobs accepted by the API", ["priority"]
)
RATE_LIMITED = Counter(
    "jobqueue_rate_limited", "Submissions refused with 429 Too Many Requests"
)
JOBS_FINISHED = Counter(
    "jobqueue_jobs_finished",
    "Job attempts finished by workers (outcome: succeeded, retry or dead)",
    ["type", "outcome"],
)
LEASE_RECOVERIES = Counter(
    "jobqueue_expired_leases_requeued", "Jobs put back because a worker went silent"
)
RECONCILED = Counter(
    "jobqueue_reconciled_jobs", "Lost jobs the reconciler put back in Redis"
)

JOB_DURATION = Histogram(
    "jobqueue_job_duration_seconds",
    "How long a task takes to run",
    ["type"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120),
)
QUEUE_WAIT = Histogram(
    "jobqueue_queue_wait_seconds",
    "Time from ready (submitted, or its scheduled time) to first start",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300),
)

HTTP_REQUESTS = Counter(
    "http_requests", "HTTP requests handled by the API", ["method", "path", "status"]
)
HTTP_DURATION = Histogram(
    "http_request_duration_seconds",
    "API request latency",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
