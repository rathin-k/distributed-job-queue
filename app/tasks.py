import time

from app.redis_queue import mark_done, was_done

# Task registry: job type name -> function(payload, job_id) -> result dict.
TASKS = {}


def task(name):
    def decorator(fn):
        TASKS[name] = fn
        return fn

    return decorator


@task("send_email")
def send_email(payload: dict, job_id: str) -> dict:
    # Safe to run twice: if the email already went out, don't send it again.
    if was_done(job_id, "send_email"):
        return {"sent_to": payload.get("to"), "skipped_duplicate": True}
    time.sleep(1)  # pretend to talk to an SMTP server
    mark_done(job_id, "send_email")  # record the side effect AFTER it happened
    return {"sent_to": payload.get("to")}


@task("resize_image")
def resize_image(payload: dict, job_id: str) -> dict:
    time.sleep(2)  # pretend to do heavy work
    return {"resized": payload.get("file"), "size": payload.get("size", "800x600")}


@task("sleep_demo")
def sleep_demo(payload: dict, job_id: str) -> dict:
    seconds = payload.get("seconds", 20)
    time.sleep(seconds)  # long job, used to demo worker crashes
    return {"slept": seconds}


@task("fail_demo")
def fail_demo(payload: dict, job_id: str) -> dict:
    raise RuntimeError("boom")  # for testing the failure path
