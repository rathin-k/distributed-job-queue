import threading
import time
from datetime import datetime, timedelta, timezone

from app.config import (
    BACKOFF_BASE,
    BACKOFF_MAX,
    DEAD_KEY,
    DELAYED_KEY,
    LEASE_SECONDS,
    LEASES_KEY,
    MAX_ATTEMPTS,
    PRIORITY_KEY,
    QUEUE_HIGH,
    QUEUE_KEY,
    QUEUE_LOW,
)
from fastapi.testclient import TestClient
from sqlalchemy import func, select, update

from app.db import SessionLocal
from app.main import app, r
from app.models import Job
from app.reconciler import reconcile
from app.redis_queue import claim, enqueue, extend_lease, promote_due, reap_expired
from app.retry import backoff_delay
from app.worker import run_job


def submit(client, type="send_email", payload=None, **extra):
    return client.post(
        "/jobs",
        json={"type": type, "payload": payload or {"to": "a@b.com"}, **extra},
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


# ---- Idempotency keys ---------------------------------------------------

def submit_with_key(client, key, type="send_email", payload=None):
    return client.post(
        "/jobs",
        json={"type": type, "payload": payload or {"to": "a@b.com"}},
        headers={"Idempotency-Key": key},
    )


def count_jobs() -> int:
    with SessionLocal() as db:
        return db.scalar(select(func.count()).select_from(Job))


def test_same_key_returns_the_same_job(client):
    first = submit_with_key(client, "order-1")
    second = submit_with_key(client, "order-1")

    assert first.status_code == 202
    assert second.status_code == 200  # replay, nothing new created
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json()["id"] == first.json()["id"]
    assert first.json()["idempotency_key"] == "order-1"
    assert count_jobs() == 1
    assert r.llen(QUEUE_KEY) == 1  # queued only once


def test_different_keys_create_different_jobs(client):
    a = submit_with_key(client, "order-1").json()["id"]
    b = submit_with_key(client, "order-2").json()["id"]
    assert a != b
    assert count_jobs() == 2


def test_jobs_without_a_key_are_never_deduplicated(client):
    a = submit(client).json()["id"]
    b = submit(client).json()["id"]
    assert a != b
    assert count_jobs() == 2


def test_same_key_with_different_request_is_a_conflict(client):
    submit_with_key(client, "order-1", payload={"to": "a@b.com"})

    other_payload = submit_with_key(client, "order-1", payload={"to": "x@y.com"})
    other_type = submit_with_key(client, "order-1", type="resize_image")

    assert other_payload.status_code == 409
    assert other_type.status_code == 409
    assert count_jobs() == 1


def test_overlong_key_is_rejected(client):
    assert submit_with_key(client, "k" * 129).status_code == 400
    assert count_jobs() == 0


def test_racing_requests_with_the_same_key_create_one_job(client):
    n = 8
    barrier = threading.Barrier(n)
    responses = []

    def send():
        local = TestClient(app)
        barrier.wait()  # fire all requests at the same moment
        responses.append(submit_with_key(local, "race-key"))

    threads = [threading.Thread(target=send) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(responses) == n
    assert all(resp.status_code in (200, 202) for resp in responses)
    assert len({resp.json()["id"] for resp in responses}) == 1
    assert sum(resp.status_code == 202 for resp in responses) == 1  # one creator
    assert count_jobs() == 1
    assert r.llen(QUEUE_KEY) == 1


# ---- Safe re-runs of a job ----------------------------------------------

def test_rerun_of_a_finished_effect_is_skipped(client):
    job_id = submit(client, payload={"to": "x@y.com"}).json()["id"]
    run_one_job()
    first = client.get(f"/jobs/{job_id}").json()
    assert first["result"] == {"sent_to": "x@y.com"}

    # Simulate a duplicate delivery: the job is put back and run again.
    with SessionLocal() as db:
        job = db.get(Job, job_id)
        job.status = "queued"
        db.commit()
    enqueue(job_id)
    run_one_job()

    again = client.get(f"/jobs/{job_id}").json()
    assert again["attempts"] == 2  # it did run twice...
    assert again["result"]["skipped_duplicate"] is True  # ...but sent no 2nd email


# ---- Reconciler -----------------------------------------------------------

def age_jobs(seconds: int = 120) -> None:
    """Make every job look like it was last touched `seconds` ago."""
    with SessionLocal() as db:
        db.execute(
            update(Job).values(
                updated_at=datetime.now(timezone.utc) - timedelta(seconds=seconds)
            )
        )
        db.commit()


def test_job_lost_before_enqueue_is_recovered(client):
    job_id = submit(client).json()["id"]
    r.delete(QUEUE_KEY)  # API crashed after saving, before enqueueing
    age_jobs()

    assert reconcile(grace_seconds=60) == [job_id]
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]

    run_one_job()
    assert client.get(f"/jobs/{job_id}").json()["status"] == "succeeded"


def test_recent_job_is_left_alone(client):
    submit(client)
    r.delete(QUEUE_KEY)  # looks lost, but it is brand new: give it time
    assert reconcile(grace_seconds=60) == []
    assert r.llen(QUEUE_KEY) == 0


def test_job_still_in_queue_is_not_duplicated(client):
    submit(client)
    age_jobs()
    assert reconcile(grace_seconds=60) == []
    assert r.llen(QUEUE_KEY) == 1


def test_job_held_by_a_worker_is_not_requeued(client):
    submit(client)
    claim()
    age_jobs()
    assert reconcile(grace_seconds=60) == []
    assert r.llen(QUEUE_KEY) == 0


def test_job_waiting_to_retry_is_not_requeued(client):
    submit(client, type="fail_demo", payload={})
    run_one_job()  # fails once and waits in the delayed set
    age_jobs()
    assert reconcile(grace_seconds=60) == []


def test_lost_retry_is_recovered(client):
    job_id = submit(client, type="fail_demo", payload={}).json()["id"]
    run_one_job()
    r.delete(DELAYED_KEY)  # Redis forgot the scheduled retry
    age_jobs()

    assert reconcile(grace_seconds=60) == [job_id]
    assert r.lrange(QUEUE_KEY, 0, -1) == [job_id]


def test_finished_and_dead_jobs_are_ignored(client):
    submit(client)
    run_one_job()  # succeeded
    make_dead_job(client)  # dead
    age_jobs()
    assert reconcile(grace_seconds=60) == []
    assert r.llen(QUEUE_KEY) == 0


def test_a_lost_job_is_requeued_only_once(client):
    job_id = submit(client).json()["id"]
    r.delete(QUEUE_KEY)
    age_jobs()

    assert reconcile(grace_seconds=60) == [job_id]
    assert reconcile(grace_seconds=60) == []  # now it is in the queue again
    assert r.llen(QUEUE_KEY) == 1


def test_everything_is_recovered_after_redis_loses_all_data(client):
    ids = {submit(client).json()["id"] for _ in range(5)}
    r.flushdb()  # Redis restarts empty
    age_jobs()

    assert set(reconcile(grace_seconds=60)) == ids
    assert set(r.lrange(QUEUE_KEY, 0, -1)) == ids


# ---- Priorities -----------------------------------------------------------

def test_priority_is_stored_and_routes_to_its_own_queue(client):
    body = submit(client, priority="high").json()
    assert body["priority"] == "high"
    assert r.lrange(QUEUE_HIGH, 0, -1) == [body["id"]]
    assert r.llen(QUEUE_KEY) == 0


def test_priority_defaults_to_normal(client):
    body = submit(client).json()
    assert body["priority"] == "normal"
    assert r.lrange(QUEUE_KEY, 0, -1) == [body["id"]]


def test_invalid_priority_is_rejected(client):
    assert submit(client, priority="urgent").status_code == 422


def test_high_priority_job_jumps_the_line(client):
    a = submit(client).json()["id"]
    b = submit(client).json()["id"]
    h = submit(client, priority="high").json()["id"]

    assert [claim(), claim(), claim()] == [h, a, b]


def test_low_priority_job_runs_last(client):
    low = submit(client, priority="low").json()["id"]
    normal = submit(client).json()["id"]

    assert [claim(), claim()] == [normal, low]


def test_same_priority_jobs_stay_first_in_first_out(client):
    ids = [submit(client, priority="high").json()["id"] for _ in range(3)]
    assert [claim(), claim(), claim()] == ids


def test_retry_goes_back_to_the_jobs_own_queue(client):
    job_id = submit(client, type="fail_demo", payload={}, priority="high").json()["id"]
    run_one_job()
    make_due_and_promote(job_id)

    assert r.lrange(QUEUE_HIGH, 0, -1) == [job_id]
    assert r.llen(QUEUE_KEY) == 0


def test_recovered_job_returns_to_its_own_queue(client):
    job_id = submit(client, priority="high").json()["id"]
    claim()
    r.zadd(LEASES_KEY, {job_id: time.time() - 1})

    assert reap_expired() == [job_id]
    assert r.lrange(QUEUE_HIGH, 0, -1) == [job_id]
    assert r.llen(QUEUE_KEY) == 0


def test_reconciler_restores_the_right_priority(client):
    job_id = submit(client, priority="low").json()["id"]
    r.flushdb()  # Redis loses everything, including its priority record
    age_jobs()

    assert reconcile(grace_seconds=60) == [job_id]
    assert r.lrange(QUEUE_LOW, 0, -1) == [job_id]


def test_priority_record_is_cleaned_up_after_success(client):
    job_id = submit(client, priority="high").json()["id"]
    assert r.hget(PRIORITY_KEY, job_id) == "high"
    run_one_job()
    assert r.hget(PRIORITY_KEY, job_id) is None


def test_requeued_dead_job_keeps_its_priority(client):
    job_id = submit(client, type="fail_demo", payload={}, priority="high").json()["id"]
    for attempt in range(1, MAX_ATTEMPTS + 1):
        run_one_job()
        if attempt < MAX_ATTEMPTS:
            make_due_and_promote(job_id)

    client.post(f"/jobs/{job_id}/requeue")
    assert r.lrange(QUEUE_HIGH, 0, -1) == [job_id]


def test_same_key_with_different_priority_is_a_conflict(client):
    headers = {"Idempotency-Key": "p-1"}
    body = {"type": "send_email", "payload": {"to": "a@b.com"}}
    assert client.post("/jobs", json=body, headers=headers).status_code == 202
    again = client.post("/jobs", json={**body, "priority": "high"}, headers=headers)
    assert again.status_code == 409


# ---- Delayed jobs ---------------------------------------------------------

def test_delayed_job_waits_then_runs(client):
    resp = submit(client, delay_seconds=60)
    job = resp.json()
    assert resp.status_code == 202
    assert job["status"] == "scheduled"
    assert job["run_at"] is not None
    assert r.llen(QUEUE_KEY) == 0  # not runnable yet
    assert r.zscore(DELAYED_KEY, job["id"]) > time.time() + 55
    assert claim() is None
    assert promote_due() == []

    make_due_and_promote(job["id"])  # time passes...
    run_one_job()
    assert client.get(f"/jobs/{job['id']}").json()["status"] == "succeeded"


def test_job_can_be_scheduled_for_a_specific_time(client):
    run_at = datetime.now(timezone.utc) + timedelta(hours=1)
    job = submit(client, run_at=run_at.isoformat()).json()

    assert job["status"] == "scheduled"
    assert abs(r.zscore(DELAYED_KEY, job["id"]) - run_at.timestamp()) < 2


def test_run_at_without_a_timezone_is_treated_as_utc(client):
    run_at = datetime.now(timezone.utc) + timedelta(hours=1)
    naive = run_at.replace(tzinfo=None).isoformat()
    job = submit(client, run_at=naive).json()
    assert abs(r.zscore(DELAYED_KEY, job["id"]) - run_at.timestamp()) < 2


def test_run_at_in_the_past_runs_immediately(client):
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    job = submit(client, run_at=past.isoformat()).json()

    assert job["status"] == "queued"
    assert job["run_at"] is None
    assert r.lrange(QUEUE_KEY, 0, -1) == [job["id"]]


def test_delay_and_run_at_together_are_rejected(client):
    run_at = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    assert submit(client, delay_seconds=5, run_at=run_at).status_code == 422


def test_negative_delay_is_rejected(client):
    assert submit(client, delay_seconds=-1).status_code == 422


def test_delayed_job_keeps_its_priority(client):
    job_id = submit(client, delay_seconds=60, priority="high").json()["id"]
    make_due_and_promote(job_id)
    assert r.lrange(QUEUE_HIGH, 0, -1) == [job_id]


def test_scheduled_job_that_is_waiting_is_left_alone_by_reconciler(client):
    submit(client, delay_seconds=3600)
    age_jobs()
    assert reconcile(grace_seconds=60) == []


def test_lost_scheduled_job_is_rescheduled_not_run_early(client):
    job_id = submit(client, delay_seconds=3600).json()["id"]
    r.flushdb()  # Redis forgets the schedule
    age_jobs()

    assert reconcile(grace_seconds=60) == [job_id]
    assert r.llen(QUEUE_KEY) == 0  # NOT queued to run now
    assert r.zscore(DELAYED_KEY, job_id) > time.time() + 3000  # back on schedule
