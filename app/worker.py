import logging
import signal
import time

import redis
from sqlalchemy.exc import OperationalError

from app.config import QUEUE_KEY, REDIS_URL
from app.db import Base, SessionLocal, engine
from app.models import Job
from app.tasks import TASKS

log = logging.getLogger("worker")
r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
running = True


def stop(signum, frame):
    """Finish the current job, then exit."""
    global running
    running = False
    log.info("shutdown requested")


def process(job_id: str) -> None:
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        if job is None or job.status != "queued":
            log.warning("skipping %s (missing or not queued)", job_id)
            return

        job.status = "running"
        job.attempts += 1
        db.commit()
        log.info("running %s (%s)", job.id, job.type)

        try:
            job.result = TASKS[job.type](job.payload)
            job.error = None
            job.status = "succeeded"
        except Exception as exc:  # noqa: BLE001
            job.error = repr(exc)
            job.status = "failed"
        db.commit()
        log.info("%s -> %s", job.id, job.status)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(name)s %(message)s"
    )
    for _ in range(10):
        try:
            Base.metadata.create_all(engine)
            break
        except OperationalError:
            time.sleep(1)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    log.info("worker started, waiting for jobs")

    while running:
        item = r.brpop(QUEUE_KEY, timeout=2)  # blocks up to 2s
        if item is None:
            continue
        process(item[1])


if __name__ == "__main__":
    main()
