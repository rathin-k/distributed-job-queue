import math
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from app.config import DEAD_KEY, RATE_LIMIT_BURST, RATE_LIMIT_PER_SECOND
from app.collectors import QueueDepthCollector
from app.db import Base, engine, get_db
from app.metrics import (
    HTTP_DURATION,
    HTTP_REQUESTS,
    JOBS_SUBMITTED,
    RATE_LIMITED,
)
from app.models import Job
from app.ratelimit import check_rate_limit
from app.redis_queue import enqueue, enqueue_at, r
from app.schemas import JobCreate, JobOut
from app.tasks import TASKS

MAX_KEY_LENGTH = 128


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Alembic migrations replace create_all later in the project.
    # (create_all only creates missing tables; it never alters existing ones.)
    for _ in range(10):
        try:
            Base.metadata.create_all(engine)
            break
        except OperationalError:
            time.sleep(1)
    yield


app = FastAPI(title="Job Queue", lifespan=lifespan)

REGISTRY.register(QueueDepthCollector())  # queue sizes, read on every scrape


@app.middleware("http")
async def record_http_metrics(request: Request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)
    started = time.perf_counter()
    response = await call_next(request)
    # Label by the route pattern ("/jobs/{job_id}"), not the raw URL, so
    # millions of different job ids don't create millions of time series.
    route = request.scope.get("route")
    path = route.path if route else "unmatched"
    HTTP_DURATION.labels(request.method, path).observe(time.perf_counter() - started)
    HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
    return response


@app.get("/metrics", include_in_schema=False)
def metrics_endpoint():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health")
def health():
    r.ping()
    return {"status": "ok"}


def _enforce_rate_limit(
    request: Request, response: Response, client_header: str | None
) -> None:
    """Spend one token for this client, or refuse with 429.

    Clients are told apart by the X-Client-Id header, falling back to their IP.
    The header is self-declared, so this protects the queue from accidents and
    runaway clients, not from attackers; real systems key it on a login/API key.
    """
    client = client_header or (request.client.host if request.client else "unknown")
    decision = check_rate_limit(client[:64], RATE_LIMIT_BURST, RATE_LIMIT_PER_SECOND)
    headers = {
        "X-RateLimit-Limit": str(RATE_LIMIT_BURST),
        "X-RateLimit-Remaining": str(decision.remaining),
    }
    if not decision.allowed:
        RATE_LIMITED.inc()
        headers["Retry-After"] = str(max(1, math.ceil(decision.retry_after)))
        raise HTTPException(429, "rate limit exceeded", headers=headers)
    response.headers.update(headers)


def _find_by_key(db: Session, key: str) -> Job | None:
    return db.scalar(select(Job).where(Job.idempotency_key == key))


def _replay(existing: Job, body: JobCreate, response: Response) -> Job:
    """Same key seen before: return the original job instead of a new one."""
    if (
        existing.type != body.type
        or existing.payload != body.payload
        or existing.priority != body.priority
    ):
        raise HTTPException(
            409, "Idempotency-Key was already used with a different request"
        )
    response.status_code = 200  # 200 (not 202) signals "nothing new was created"
    response.headers["Idempotent-Replayed"] = "true"
    return existing


def _run_at_timestamp(body: JobCreate) -> float | None:
    """Unix time the job should run at, or None if it should run now."""
    now = time.time()
    if body.delay_seconds is not None:
        ts = now + body.delay_seconds
    elif body.run_at is not None:
        run_at = body.run_at
        if run_at.tzinfo is None:  # no timezone given: treat as UTC
            run_at = run_at.replace(tzinfo=timezone.utc)
        ts = run_at.timestamp()
    else:
        return None
    return ts if ts > now else None  # a time in the past means "now"


@app.post("/jobs", response_model=JobOut, status_code=202)
def submit_job(
    body: JobCreate,
    request: Request,
    response: Response,
    db: Session = Depends(get_db),
    idempotency_key: str | None = Header(default=None),
    x_client_id: str | None = Header(default=None),
):
    _enforce_rate_limit(request, response, x_client_id)

    if body.type not in TASKS:
        raise HTTPException(400, f"unknown job type: {body.type}")
    if idempotency_key is not None and not (0 < len(idempotency_key) <= MAX_KEY_LENGTH):
        raise HTTPException(400, f"Idempotency-Key must be 1-{MAX_KEY_LENGTH} characters")

    if idempotency_key is not None:
        existing = _find_by_key(db, idempotency_key)
        if existing is not None:
            return _replay(existing, body, response)

    run_ts = _run_at_timestamp(body)
    job = Job(
        id=str(uuid.uuid4()),
        type=body.type,
        payload=body.payload,
        priority=body.priority,
        idempotency_key=idempotency_key,
        status="scheduled" if run_ts else "queued",
        run_at=datetime.fromtimestamp(run_ts, timezone.utc) if run_ts else None,
    )
    db.add(job)
    try:
        db.commit()  # 1. durable record first
    except IntegrityError:
        # Two requests with the same key raced past the check above and the
        # database's unique constraint stopped the second one. The first won.
        db.rollback()
        existing = _find_by_key(db, idempotency_key) if idempotency_key else None
        if existing is None:
            raise
        return _replay(existing, body, response)

    JOBS_SUBMITTED.labels(job.priority).inc()

    # 2. then enqueue only the id; payload lives in Postgres.
    # Known gap: if this push fails, the job stays 'queued' but is never
    # picked up. A reconciler fixes that.
    if run_ts:
        enqueue_at(job.id, run_ts, job.priority)
    else:
        enqueue(job.id, job.priority)
    return job


@app.get("/jobs/{job_id}", response_model=JobOut)
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job


@app.get("/dead-jobs", response_model=list[JobOut])
def list_dead_jobs(db: Session = Depends(get_db)):
    """The dead-letter queue: jobs that failed every attempt."""
    stmt = (
        select(Job)
        .where(Job.status == "dead")
        .order_by(Job.updated_at.desc())
        .limit(100)
    )
    return db.scalars(stmt).all()


@app.post("/jobs/{job_id}/requeue", response_model=JobOut, status_code=202)
def requeue_dead_job(job_id: str, db: Session = Depends(get_db)):
    """Give a dead job a fresh set of attempts (after you fixed the cause)."""
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    if job.status != "dead":
        raise HTTPException(409, "only dead jobs can be requeued")

    job.status = "queued"
    job.attempts = 0
    job.error = None
    job.result = None
    db.commit()

    r.lrem(DEAD_KEY, 0, job.id)
    enqueue(job.id, job.priority)
    return job
