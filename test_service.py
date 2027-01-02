import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

import service as s

api = TestClient(s.app)


@pytest.fixture(autouse=True)
def clean():
    assert os.getenv("DISPOSABLE_TEST_DB") == "yes", (
        "Use a dedicated empty test database"
    )
    s.setup()
    with s.db() as c:
        c.execute("TRUNCATE attempts, deliveries, events, receiver.receipts")


def submit(key="one", kind="order.created"):
    return api.post(
        "/events",
        headers={"Idempotency-Key": key},
        json={"type": kind, "payload": {"number": 1}},
    )


def race(fn):
    with ThreadPoolExecutor(2) as pool:
        return list(pool.map(lambda _: fn(), range(2)))


def expire():
    with s.db() as c:
        c.execute(
            "UPDATE deliveries SET expires=now()-interval '1 second' WHERE state='leased'"
        )


def test_conflict():
    a, b = race(submit)
    assert a.status_code == b.status_code == 202 and a.json() == b.json()
    assert submit(kind="other").status_code == 409
    assert api.get("/metrics").json()["accepted"] == 1
    assert api.post("/events", content=b"x" * 65537).status_code == 413
    assert api.post("/events", json={}).status_code == 422


def test_atomic(monkeypatch):
    import psycopg

    original = psycopg.Connection.execute

    def execute(conn, sql, *args, **kwargs):
        if "INSERT INTO deliveries" in sql:
            raise RuntimeError("injected")
        return original(conn, sql, *args, **kwargs)

    monkeypatch.setattr(psycopg.Connection, "execute", execute)
    with pytest.raises(RuntimeError):
        s.create(s.Event(type="x", payload={}), "key")
    with s.db() as c:
        assert c.execute("SELECT count(*) n FROM events").fetchone()["n"] == 0


def test_lease_replay():
    url = submit().json()["status_url"]
    jobs = [j for j in race(s.claim) if j]
    assert len(jobs) == 1
    expire()
    job = s.claim()
    assert not s.finish(jobs[0], 200)
    assert s.finish(job, 400)
    assert sorted(r.status_code for r in race(lambda: api.post(url + "/replay"))) == [
        202,
        409,
    ]
    assert s.finish(s.claim(), 204)
    data = api.get(url).json()
    assert data["state"] == "delivered" and data["retry_cycle"] == 2
    assert [a["outcome"] for a in data["history"]] == [
        "acknowledgement_unknown",
        "400",
        "204",
    ]


@pytest.mark.parametrize(
    "code,expected",
    [
        (0, "pending"),
        (429, "pending"),
        (503, "pending"),
        (302, "failed"),
        (401, "failed"),
    ],
)
def test_budget(code, expected, monkeypatch):
    monkeypatch.setattr(s, "LIMIT", 2)
    url = submit().json()["status_url"]
    s.finish(s.claim(), code)
    assert api.get(url).json()["state"] == expected
    if expected == "pending":
        with s.db() as c:
            c.execute("UPDATE deliveries SET next_attempt_at=now()")
        s.claim()
        expire()
        assert s.claim() is None
        assert api.get(url).json()["state"] == "failed"


def test_receiver_id():
    r = TestClient(s.receiver).post(
        "/webhook",
        json={"event_id": str(uuid4()), "type": "x", "payload": {}},
        headers={"X-Webhook-Event-Id": str(uuid4())},
    )
    assert r.status_code == 400


def test_real_crash():
    env = dict(
        os.environ,
        DEMO_FAULT_MODE="test",
        DELIVERY_HTTP_TIMEOUT_SECONDS="1",
        DELIVERY_LEASE_SECONDS="2",
        DELIVERY_POLL_INTERVAL_SECONDS="0.05",
        WEBHOOK_RECEIVER_URL="http://127.0.0.1:18732/webhook",
    )
    procs = []

    def start(*cmd):
        proc = subprocess.Popen([sys.executable, *cmd], env=env)
        procs.append(proc)
        return proc

    try:
        receiver = start("-m", "uvicorn", "service:receiver", "--port", "18732")
        with httpx.Client(trust_env=False) as client:
            for _ in range(100):
                assert receiver.poll() is None
                try:
                    if client.get("http://127.0.0.1:18732/openapi.json").is_success:
                        break
                except httpx.ConnectError:
                    time.sleep(0.1)
            else:
                pytest.fail("receiver unavailable")
        url = submit(kind="fixture.crash").json()["status_url"]
        assert start("service.py", "worker").wait(timeout=15) == 42
        assert api.get(url).json()["state"] == "leased"
        start("service.py", "worker")
        for _ in range(100):
            if api.get(url).json()["state"] == "delivered":
                break
            time.sleep(0.1)
        m = api.get("/metrics").json()
        print(m)
        assert (
            m["delivered"] == m["effects"] == 1
            and m["received_requests"] == m["attempts"] == 2
        )
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
            p.wait(timeout=10)
