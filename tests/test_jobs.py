import threading
import time

from app.config import LEASE_SECONDS, LEASES_KEY, QUEUE_KEY
from app.db import SessionLocal
from app.main import r
from app.models import Job
from app.redis_queue import claim, extend_lease, reap_expired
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


def test_failing_task_is_recorded_as_failed(client):
    job_id = submit(client, type="fail_demo", payload={}).json()["id"]
    run_one_job()

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "failed"
    assert "boom" in job["error"]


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
