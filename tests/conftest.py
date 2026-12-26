import os
from types import SimpleNamespace

# Must be set before the app is imported.
os.environ.setdefault(
    "DATABASE_URL", "postgresql+psycopg2://jobs:jobs@localhost:5432/jobs_test"
)
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/1")
# Most tests submit many jobs quickly; the rate-limit tests set their own limits.
os.environ.setdefault("RATE_LIMIT_BURST", "100000")
os.environ.setdefault("RATE_LIMIT_PER_SECOND", "100000")

# Safety: never run destructive test cleanup against dev data.
assert os.environ["DATABASE_URL"].endswith("/jobs_test"), "not a test database"
assert os.environ["REDIS_URL"].endswith("/1"), "not the test Redis db"

import psycopg2  # noqa: E402
import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import text  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402


def _ensure_test_db() -> None:
    url = make_url(os.environ["DATABASE_URL"])
    conn = psycopg2.connect(
        host=url.host,
        port=url.port,
        user=url.username,
        password=url.password,
        dbname="postgres",
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (url.database,))
    if cur.fetchone() is None:
        cur.execute(f'CREATE DATABASE "{url.database}"')
    conn.close()


_ensure_test_db()

from app import tasks  # noqa: E402
from app.db import Base, engine  # noqa: E402
from app.main import app, r  # noqa: E402

Base.metadata.create_all(engine)


@pytest.fixture(autouse=True)
def clean_state():
    r.flushdb()
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE jobs"))
    yield


@pytest.fixture(autouse=True)
def no_real_sleep(monkeypatch):
    # Tasks pretend to work with time.sleep; skip the waiting in tests.
    monkeypatch.setattr(tasks, "time", SimpleNamespace(sleep=lambda s: None))


@pytest.fixture
def client():
    return TestClient(app)
