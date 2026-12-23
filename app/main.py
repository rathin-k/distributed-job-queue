import time
import uuid
from contextlib import asynccontextmanager

import redis
from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.config import QUEUE_KEY, REDIS_URL
from app.db import Base, engine, get_db
from app.models import Job
from app.schemas import JobCreate, JobOut
from app.tasks import TASKS

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)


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
    # picked up. Week 2 adds a reconciler to fix it.
    r.lpush(QUEUE_KEY, job.id)
    return job


@app.get("/jobs/{job_id}", response_model=JobOut)
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job
