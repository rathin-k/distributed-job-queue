"""Repairs the gap between Postgres (the truth) and Redis (the fast queue).

A job can be 'active' in Postgres yet missing from Redis if the API crashed
after saving it but before enqueueing it, or if Redis lost its data.
"""
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app.config import RECONCILE_GRACE
from app.db import SessionLocal
from app.metrics import RECONCILED
from app.models import Job
from app.redis_queue import requeue_missing

ACTIVE = ("queued", "scheduled", "running", "retrying")


def reconcile(grace_seconds: float = RECONCILE_GRACE, batch: int = 500) -> list[str]:
    """Re-enqueue active jobs that Redis has lost. Returns the ids restored.

    Only jobs untouched for `grace_seconds` are considered, so a job that is
    in the normal split-second gap between 'saved' and 'enqueued' is left alone.
    Jobs scheduled for later go back to the delayed set, not the queue.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=grace_seconds)
    with SessionLocal() as db:
        stmt = (
            select(Job.id, Job.priority, Job.run_at)
            .where(Job.status.in_(ACTIVE), Job.updated_at < cutoff)
            .order_by(Job.updated_at)
            .limit(batch)
        )
        rows = db.execute(stmt).all()

    candidates = []
    for job_id, priority, run_at in rows:
        ts: float | str = ""
        if run_at is not None:
            if run_at.tzinfo is None:  # some databases drop the timezone
                run_at = run_at.replace(tzinfo=timezone.utc)
            ts = run_at.timestamp()
        candidates.append((job_id, priority or "normal", ts))
    restored = requeue_missing(candidates)
    if restored:
        RECONCILED.inc(len(restored))
    return restored
