import logging
import signal
import threading
import time
from datetime import datetime, timezone

import redis
from prometheus_client import start_http_server
from sqlalchemy.exc import OperationalError

from app.config import (
    LEASE_SECONDS,
    MAX_ATTEMPTS,
    METRICS_PORT,
    POLL_INTERVAL,
    REAP_INTERVAL,
    RECONCILE_INTERVAL,
)
from app.db import Base, SessionLocal, engine
from app.metrics import JOB_DURATION, JOBS_FINISHED, QUEUE_WAIT
from app.models import Job
from app.reconciler import reconcile
from app.redis_queue import (
    bury,
    claim,
    extend_lease,
    promote_due,
    reap_expired,
    release,
    schedule_retry,
)
from app.retry import backoff_delay
from app.tasks import TASKS

log = logging.getLogger("worker")
running = True
TERMINAL = {"succeeded", "dead"}


def stop(signum, frame):
    """Finish the current job, then exit."""
    global running
    running = False
    log.info("shutdown requested")


def process(job_id: str) -> tuple[str, float]:
    """Run the task and record the outcome in Postgres.

    Returns (outcome, retry_delay) where outcome is one of:
    'skipped', 'succeeded', 'retry', 'dead'.
    """
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        # Redis lease is the ownership token. Postgres status can still say
        # 'running' if a previous worker died, so only skip finished jobs.
        if job is None or job.status in TERMINAL:
            log.warning("skipping %s (missing or already finished)", job_id)
            return "skipped", 0.0

        job.status = "running"
        job.attempts += 1
        db.commit()
        log.info(
            "running %s (%s, %s priority), attempt %d/%d",
            job.id, job.type, job.priority, job.attempts, MAX_ATTEMPTS,
        )

        if job.attempts == 1:  # waiting time is measured once, not on retries
            ready_at = job.run_at or job.created_at
            if ready_at.tzinfo is None:  # some databases drop the timezone
                ready_at = ready_at.replace(tzinfo=timezone.utc)
            waited = (datetime.now(timezone.utc) - ready_at).total_seconds()
            QUEUE_WAIT.observe(max(0.0, waited))

        delay = 0.0
        started = time.perf_counter()
        try:
            job.result = TASKS[job.type](job.payload, job.id)
            job.error = None
            job.status = "succeeded"
            outcome = "succeeded"
        except Exception as exc:  # noqa: BLE001
            job.error = repr(exc)
            if job.attempts >= MAX_ATTEMPTS:
                job.status = "dead"
                outcome = "dead"
            else:
                job.status = "retrying"
                outcome = "retry"
                delay = backoff_delay(job.attempts)
        JOB_DURATION.labels(job.type).observe(time.perf_counter() - started)
        db.commit()
        JOBS_FINISHED.labels(job.type, outcome).inc()

        if outcome == "retry":
            log.warning("%s failed (%s); retrying in %.1fs", job.id, job.error, delay)
        elif outcome == "dead":
            log.error("%s is dead after %d attempts (%s)", job.id, job.attempts, job.error)
        else:
            log.info("%s -> succeeded", job.id)
        return outcome, delay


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
        outcome, delay = process(job_id)
    except Exception:  # noqa: BLE001
        # Unexpected crash (e.g. Postgres down). Do NOT release the lease:
        # let it expire so the reaper puts the job back in the queue.
        log.exception("unexpected error on %s; lease left to expire", job_id)
    else:
        # Postgres is already updated; now hand the job to the right place
        # in Redis. These calls also drop the lease, atomically.
        if outcome == "retry":
            schedule_retry(job_id, time.time() + delay)
        elif outcome == "dead":
            bury(job_id)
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

    try:
        start_http_server(METRICS_PORT)  # Prometheus scrapes this
    except OSError:
        log.warning("could not start metrics server on port %d", METRICS_PORT)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    log.info("worker started (lease %.0fs, max attempts %d)", LEASE_SECONDS, MAX_ATTEMPTS)

    last_reap = 0.0
    last_reconcile = 0.0
    while running:
        promote_due()  # cheap: moves retries whose wait is over
        if time.monotonic() - last_reconcile >= RECONCILE_INTERVAL:
            try:
                lost = reconcile()
                if lost:
                    log.warning("reconciler re-queued %d lost job(s): %s", len(lost), lost)
            except Exception:  # noqa: BLE001
                log.exception("reconciler failed")  # never let it kill the worker
            last_reconcile = time.monotonic()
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
