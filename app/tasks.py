import time

# Task registry: job type name -> function(payload) -> result dict.
TASKS = {}


def task(name):
    def decorator(fn):
        TASKS[name] = fn
        return fn

    return decorator


@task("send_email")
def send_email(payload: dict) -> dict:
    time.sleep(1)  # pretend to talk to an SMTP server
    return {"sent_to": payload.get("to")}


@task("resize_image")
def resize_image(payload: dict) -> dict:
    time.sleep(2)  # pretend to do heavy work
    return {"resized": payload.get("file"), "size": payload.get("size", "800x600")}


@task("sleep_demo")
def sleep_demo(payload: dict) -> dict:
    seconds = payload.get("seconds", 20)
    time.sleep(seconds)  # long job, used to demo worker crashes
    return {"slept": seconds}


@task("fail_demo")
def fail_demo(payload: dict) -> dict:
    raise RuntimeError("boom")  # for testing the failure path
