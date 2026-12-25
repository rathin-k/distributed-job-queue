import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.config import DEAD_KEY
from app.db import Base, engine, get_db
from app.models import Job
from app.redis_queue import enqueue, r
from app.schemas import JobCreate, JobOut
from app.tasks import TASKS


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Alembic migrations replace create_all later in the project.
    for _ in range(10):
        try:
            Base.metadata.create_all(engine)
            break
        except OperationalError:
            time.sleep(1)
    yield


app = FastAPI(title="Job Queue", lifespan=lifespan)


@app.get("/health")
def health():
    r.ping()
    return {"status": "ok"}


@app.post("/jobs", response_model=JobOut, status_code=202)
def submit_job(body: JobCreate, db: Session = Depends(get_db)):
    if body.type not in TASKS:
        raise HTTPException(400, f"unknown job type: {body.type}")

    job = Job(id=str(uuid.uuid4()), type=body.type, payload=body.payload)
    db.add(job)
    db.commit()  # 1. durable record first

    # 2. then enqueue only the id; payload lives in Postgres.
    # Known gap: if this push fails, the job stays 'queued' but is never
    # picked up. A reconciler (later this week) fixes it.
    enqueue(job.id)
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
    enqueue(job.id)
    return job
