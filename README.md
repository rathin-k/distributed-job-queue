# Distributed Job Queue

A small Celery/Sidekiq-style job queue built from scratch: FastAPI, Redis, PostgreSQL.

## Run

    docker compose up --build

API docs: http://localhost:8000/docs

## Try it

    curl -X POST localhost:8000/jobs -H 'content-type: application/json' \
      -d '{"type":"send_email","payload":{"to":"a@b.com"}}'
    curl localhost:8000/jobs/<id>

## Status

- [x] Submit and inspect jobs
- [ ] Workers
- [ ] Leases, retries, dead-letter queue
- [ ] Idempotency, priorities, delayed jobs
- [ ] Rate limiting, metrics, load test, CI
