import logging
import signal
import threading
import time

import redis
from sqlalchemy.exc import OperationalError

from app.config import LEASE_SECONDS, POLL_INTERVAL, REAP_INTERVAL
from app.db import Base, SessionLocal, engine
from app.models import Job
from app.redis_queue import claim, extend_lease, reap_expired, release
from app.tasks import TASKS

log = logging.getLogger("worker")
running = True
TERMINAL = {"succeeded", "failed"}


def stop(signum, frame):
    """Finish the current job, then exit."""
    global running
    running = False
    log.info("shutdown requested")


def process(job_id: str) -> None:
    """Run the task and record the outcome in Postgres."""
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        # Redis lease is the ownership token. Postgres status can still say
        # 'running' if a previous worker died, so only skip finished jobs.
        if job is None or job.status in TERMINAL:
            log.warning("skipping %s (missing or already finished)", job_id)
            return

        job.status = "running"
        job.attempts += 1
        db.commit()
        log.info("running %s (%s), attempt %d", job.id, job.type, job.attempts)

        try:
            job.result = TASKS[job.type](job.payload)
            job.error = None
            job.status = "succeeded"
        except Exception as exc:  # noqa: BLE001
            job.error = repr(exc)
            job.status = "failed"
        db.commit()
        log.info("%s -> %s", job.id, job.status)


def _heartbeat(job_id: str, done: threading.Event) -> None:
    """Keep extending the lease while the job is still running."""
    while not done.wait(LEASE_SECONDS / 3):
        try:
            extend_lease(job_id)
        except redis.RedisError:
            log.warning("heartbeat failed for %s", job_id)


def run_job(job_id: str) -> None:
    """Process a claimed job while a background thread holds its lease."""
    done = threading.Event()
    beat = threading.Thread(target=_heartbeat, args=(job_id, done), daemon=True)
    beat.start()
    try:
        process(job_id)
    except Exception:  # noqa: BLE001
        # Unexpected crash (e.g. Postgres down). Do NOT release the lease:
        # let it expire so the reaper puts the job back in the queue.
        log.exception("unexpected error on %s; lease left to expire", job_id)
    else:
        release(job_id)
    finally:
        done.set()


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
    log.info("worker started (lease %.0fs)", LEASE_SECONDS)

    last_reap = 0.0
    while running:
        if time.monotonic() - last_reap >= REAP_INTERVAL:
            recovered = reap_expired()
            if recovered:
                log.warning("requeued %d expired job(s): %s", len(recovered), recovered)
            last_reap = time.monotonic()

        job_id = claim()
        if job_id is None:
            time.sleep(POLL_INTERVAL)
            continue
        run_job(job_id)


if __name__ == "__main__":
    main()
