import threading

from app.config import QUEUE_KEY
from app.db import SessionLocal
from app.main import r
from app.models import Job
from app.worker import process


def submit(client, type="send_email", payload=None):
    return client.post(
        "/jobs", json={"type": type, "payload": payload or {"to": "a@b.com"}}
    )


def run_one_job() -> str:
    """Act as a single worker iteration: pop one id and process it."""
    item = r.brpop(QUEUE_KEY, timeout=1)
    assert item is not None, "queue was empty"
    process(item[1])
    return item[1]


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


def test_worker_skips_job_that_is_not_queued(client):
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
            item = r.brpop(QUEUE_KEY, timeout=1)
            if item is None:
                return
            process(item[1])

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for job_id in ids:
        job = client.get(f"/jobs/{job_id}").json()
        assert job["status"] == "succeeded"
        assert job["attempts"] == 1  # no job ran twice
