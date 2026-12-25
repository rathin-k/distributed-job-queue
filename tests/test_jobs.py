import threading
import time

from app.config import (
    BACKOFF_BASE,
    BACKOFF_MAX,
    DEAD_KEY,
    DELAYED_KEY,
    LEASE_SECONDS,
    LEASES_KEY,
    MAX_ATTEMPTS,
    QUEUE_KEY,
)
from app.db import SessionLocal
from app.main import r
from app.models import Job
from app.redis_queue import claim, extend_lease, promote_due, reap_expired
from app.retry import backoff_delay
from app.worker import run_job


def submit(client, type="send_email", payload=None):
    return client.post(
        "/jobs", json={"type": type, "payload": payload or {"to": "a@b.com"}}
    )


def run_one_job() -> str:
    """Act as one worker iteration: claim a job and run it."""
    job_id = claim()
    assert job_id is not None, "queue was empty"
    run_job(job_id)
    return job_id


def make_due_and_promote(job_id: str) -> None:
    """Skip the backoff wait: pretend the retry time has arrived."""
    r.zadd(DELAYED_KEY, {job_id: time.time() - 1})
    assert promote_due() == [job_id]


def make_dead_job(client) -> str:
    """Run a failing job through every attempt until it is dead."""
    job_id = submit(client, type="fail_demo", payload={}).json()["id"]
    for attempt in range(1, MAX_ATTEMPTS + 1):
        run_one_job()
        if attempt < MAX_ATTEMPTS:
            make_due_and_promote(job_id)
    return job_id


# ---- API ----------------------------------------------------------------

def test_submit_returns_202_and_enqueues(client):
    resp = submit(client)
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "queued"
    assert body["attempts"] == 0
    assert r.lrange(QUEUE_KEY, 0, -1) == [body["id"]]


def test_unknown_job_type_is_rejected(client):
    resp = submit(client, type="does_not_exist")
    assert resp.status_code == 400
    assert r.llen(QUEUE_KEY) == 0


def test_get_missing_job_returns_404(client):
    assert client.get("/jobs/not-a-real-id").status_code == 404


# ---- Worker -------------------------------------------------------------

def test_worker_runs_job_to_success(client):
    job_id = submit(client, payload={"to": "x@y.com"}).json()["id"]
    run_one_job()

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert job["attempts"] == 1
    assert job["result"] == {"sent_to": "x@y.com"}
    assert job["error"] is None


def test_worker_skips_job_that_already_finished(client):
    job_id = submit(client).json()["id"]
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        job.status = "succeeded"
        db.commit()

    run_one_job()

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert job["attempts"] == 0  # never re-run


def test_parallel_workers_process_each_job_exactly_once(client):
    ids = [submit(client).json()["id"] for _ in range(30)]

    def work():
        while True:
            job_id = claim()
            if job_id is None:
                return
            run_job(job_id)

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for job_id in ids:
        job = client.get(f"/jobs/{job_id}").json()
        assert job["status"] == "succeeded"
        assert job["attempts"] == 1  # no job ran twice


# ---- Leases -------------------------------------------------------------

def test_claim_takes_job_off_queue_and_creates_lease(client):
    job_id = submit(client).json()["id"]
    assert claim() == job_id
    assert r.llen(QUEUE_KEY) == 0
    assert r.zscore(LEASES_KEY, job_id) is not None


def test_claim_on_empty_queue_returns_none():
    assert claim() is None


def test_finished_job_releases_its_lease(client):
    submit(client)
    job_id = run_one_job()
    assert r.zscore(LEASES_KEY, job_id) is None


def test_unexpired_lease_is_not_requeued(client):
    submit(client)
    claim()
    assert reap_expired() == []
    assert r.llen(QUEUE_KEY) == 0


def test_expired_lease_goes_back_to_queue(client):
    job_id = submit(client).json()["id"]
    claim()
    r.zadd(LEASES_KEY, {job_id: time.time() - 1})  # pretend the lease ran out

    assert reap_expired() == [job_id]
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]
    assert r.zscore(LEASES_KEY, job_id) is None


def test_heartbeat_extends_the_lease(client):
    job_id = submit(client).json()["id"]
    claim()
    r.zadd(LEASES_KEY, {job_id: time.time() + 1})  # almost expired

    extend_lease(job_id)

    assert r.zscore(LEASES_KEY, job_id) > time.time() + LEASE_SECONDS - 2


def test_job_from_crashed_worker_is_recovered(client):
    job_id = submit(client).json()["id"]

    claim()  # worker A claims the job... and dies before doing anything
    r.zadd(LEASES_KEY, {job_id: time.time() - 1})  # its lease expires

    assert reap_expired() == [job_id]  # worker B's reaper notices
    run_one_job()  # worker B picks it up and finishes it

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert r.zscore(LEASES_KEY, job_id) is None


# ---- Retries and dead-letter queue --------------------------------------

def test_backoff_doubles_and_is_capped():
    assert backoff_delay(1, jitter=False) == BACKOFF_BASE
    assert backoff_delay(2, jitter=False) == BACKOFF_BASE * 2
    assert backoff_delay(3, jitter=False) == BACKOFF_BASE * 4
    assert backoff_delay(50, jitter=False) == BACKOFF_MAX


def test_failed_job_is_scheduled_for_retry(client):
    job_id = submit(client, type="fail_demo", payload={}).json()["id"]
    run_one_job()

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "retrying"
    assert job["attempts"] == 1
    assert "boom" in job["error"]
    assert r.zscore(DELAYED_KEY, job_id) > time.time()  # waits in the future
    assert r.zscore(LEASES_KEY, job_id) is None  # lease dropped
    assert r.llen(QUEUE_KEY) == 0  # not runnable yet


def test_retry_is_not_promoted_before_its_time(client):
    submit(client, type="fail_demo", payload={})
    run_one_job()
    assert promote_due() == []
    assert r.llen(QUEUE_KEY) == 0


def test_retry_runs_again_when_due(client):
    job_id = submit(client, type="fail_demo", payload={}).json()["id"]
    run_one_job()
    make_due_and_promote(job_id)
    run_one_job()

    job = client.get(f"/jobs/{job_id}").json()
    assert job["attempts"] == 2
    assert job["status"] == "retrying"  # still has attempts left


def test_job_goes_dead_after_max_attempts(client):
    job_id = make_dead_job(client)

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "dead"
    assert job["attempts"] == MAX_ATTEMPTS
    assert r.lrange(DEAD_KEY, 0, -1) == [job_id]
    assert r.zscore(DELAYED_KEY, job_id) is None
    assert r.zscore(LEASES_KEY, job_id) is None
    assert r.llen(QUEUE_KEY) == 0


def test_dead_jobs_endpoint_lists_dead_jobs(client):
    job_id = make_dead_job(client)
    submit(client)  # a healthy job should not appear

    dead = client.get("/dead-jobs").json()
    assert [j["id"] for j in dead] == [job_id]


def test_dead_job_can_be_requeued(client):
    job_id = make_dead_job(client)

    resp = client.post(f"/jobs/{job_id}/requeue")
    assert resp.status_code == 202
    assert resp.json()["status"] == "queued"
    assert resp.json()["attempts"] == 0
    assert r.llen(DEAD_KEY) == 0
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]


def test_only_dead_jobs_can_be_requeued(client):
    job_id = submit(client).json()["id"]
    assert client.post(f"/jobs/{job_id}/requeue").status_code == 409
    assert client.post("/jobs/not-a-real-id/requeue").status_code == 404
