"""Local delivery lab. The worker never holds a transaction across HTTP."""

import os
import random
import sys
import time
from pathlib import Path
from typing import Annotated
from uuid import UUID, uuid4

import httpx
import psycopg
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, field_validator

ROOT = Path(__file__).parent
DSN = os.environ["DATABASE_URL"]
LEASE = float(os.getenv("DELIVERY_LEASE_SECONDS", "15"))
TIMEOUT = float(os.getenv("DELIVERY_HTTP_TIMEOUT_SECONDS", "3"))
LIMIT = int(os.getenv("DELIVERY_MAX_ATTEMPTS", "5"))
POLL = float(os.getenv("DELIVERY_POLL_INTERVAL_SECONDS", "1"))
CAP = float(os.getenv("DELIVERY_BACKOFF_CAP_SECONDS", "30"))
URL = os.getenv("WEBHOOK_RECEIVER_URL", "http://127.0.0.1:8001/webhook")
FAULT = os.getenv("DEMO_FAULT_MODE") == "test"
if not (0 < TIMEOUT < LEASE and 1 <= LIMIT <= 100 and POLL > 0 and CAP > 0):
    raise ValueError("Check timeout, lease and retry settings")


def db():
    return psycopg.connect(DSN, row_factory=dict_row, connect_timeout=4)


def setup():
    with db() as c:
        c.execute((ROOT / "schema.sql").read_text())


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: str = Field(min_length=1, max_length=100)
    payload: dict

    @field_validator("type")
    @classmethod
    def nonempty(cls, v):
        if not v.strip():
            raise ValueError("Empty event type")
        return v


class Envelope(Event):
    event_id: UUID


app = FastAPI(title="Delivery lab")
receiver = FastAPI(title="Local receiver")


@app.middleware("http")
@receiver.middleware("http")
async def bounded(request: Request, call_next):
    if request.method == "POST":
        if request.headers.get("origin") and request.headers["origin"] != str(
            request.base_url
        ).rstrip("/"):
            return JSONResponse({"detail": "Origin rejected"}, 403)
        data = bytearray()
        async for chunk in request.stream():
            data.extend(chunk)
            if len(data) > 65536 + (256 if request.url.path == "/webhook" else 0):
                return JSONResponse({"detail": "Request too large"}, 413)
        request._body = bytes(data)
    return await call_next(request)


@app.get("/")
def home():
    return FileResponse(ROOT / "index.html")


@app.get("/health")
def health():
    with db() as c:
        c.execute("SELECT event_id FROM deliveries LIMIT 0")
    return {"ready": True}


@app.post("/events", status_code=202)
def create(event: Event, idempotency_key: str = Header(min_length=1, max_length=128)):
    if not idempotency_key.strip():
        raise HTTPException(422, "Empty key")
    body = Jsonb(event.model_dump())
    with db() as c:
        row = c.execute(
            "INSERT INTO events(id,key,body) VALUES(%s,%s,%s) ON CONFLICT(client,key) DO NOTHING RETURNING id",
            (uuid4(), idempotency_key, body),
        ).fetchone()
        if row:
            c.execute("INSERT INTO deliveries(event_id) VALUES(%s)", (row["id"],))
        else:
            row = c.execute(
                "SELECT id FROM events WHERE client='demo' AND key=%s AND body=%s",
                (idempotency_key, body),
            ).fetchone()
            if not row:
                raise HTTPException(409, "Key already used for another request")
    return {"event_id": row["id"], "status_url": f"/events/{row['id']}"}


@app.get("/events/{event_id}")
def status(event_id: UUID):
    with db() as c:
        row = c.execute(
            "SELECT event_id,state,retry_cycle,attempts_in_cycle,next_attempt_at,last_outcome FROM deliveries WHERE event_id=%s",
            (event_id,),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Unknown event")
        row["history"] = c.execute(
            "SELECT cycle,number,started,finished,outcome FROM attempts WHERE event_id=%s ORDER BY cycle,number",
            (event_id,),
        ).fetchall()
        return row


@app.post("/events/{event_id}/replay", status_code=202)
def replay(event_id: UUID):
    with db() as c:
        row = c.execute(
            """UPDATE deliveries SET state='pending', retry_cycle=retry_cycle+1,
        attempts_in_cycle=0,next_attempt_at=now(),last_outcome=NULL
        WHERE event_id=%s AND state='failed' RETURNING event_id,state,retry_cycle""",
            (event_id,),
        ).fetchone()
        if not row:
            raise HTTPException(409, "Only failed events can be replayed")
        return row


@app.get("/metrics")
def metrics():
    with db() as c:
        return c.execute("""SELECT count(*) accepted,
        count(*) FILTER(WHERE state='delivered') delivered,
        count(*) FILTER(WHERE state='failed') failed,
        count(*) FILTER(WHERE state='pending') pending,
        count(*) FILTER(WHERE state='leased') leased,
        (SELECT count(*) FROM attempts) attempts,
        (SELECT count(*) FROM attempts WHERE number>1) retries,
        (SELECT count(*) FROM receiver.receipts) effects,
        (SELECT coalesce(sum(requests),0)::int FROM receiver.receipts) received_requests,
        coalesce(extract(epoch FROM now()-min(created) FILTER(WHERE state='pending')),0)::int oldest_pending_seconds
        FROM deliveries JOIN events ON id=event_id""").fetchone()


@receiver.post("/webhook")
def receive(event: Envelope, x_webhook_event_id: Annotated[UUID, Header()]):
    if event.event_id != x_webhook_event_id:
        raise HTTPException(400, "Mismatched event")
    if FAULT and event.type == "fixture.reject":
        raise HTTPException(400, "Rejected fixture")
    with db() as c:
        return c.execute(
            """INSERT INTO receiver.receipts(event_id) VALUES(%s)
        ON CONFLICT(event_id) DO UPDATE SET requests=receiver.receipts.requests+1
        RETURNING event_id AS receipt_id,requests""",
            (event.event_id,),
        ).fetchone()


def record(c, row, outcome):
    c.execute(
        """UPDATE attempts SET finished=now(), outcome=%s
    WHERE event_id=%s AND cycle=%s AND number=%s""",
        (outcome, row["event_id"], row["retry_cycle"], row["attempts_in_cycle"]),
    )


def claim():
    with db() as c:
        row = c.execute("""SELECT d.*,e.body FROM deliveries d JOIN events e ON e.id=d.event_id
        WHERE (state='pending' AND next_attempt_at<=now()) OR (state='leased' AND expires<=now())
        ORDER BY coalesce(next_attempt_at,expires),event_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED""").fetchone()
        if not row:
            return None
        eid = row["event_id"]
        if row["state"] == "leased":
            record(c, row, "acknowledgement_unknown")
            if row["attempts_in_cycle"] >= LIMIT:
                c.execute(
                    """UPDATE deliveries SET state='failed',expires=NULL,token=NULL,
                last_outcome='acknowledgement_unknown' WHERE event_id=%s""",
                    (eid,),
                )
                return None
        job = c.execute(
            """UPDATE deliveries SET state='leased', attempts_in_cycle=attempts_in_cycle+1,
        token=%s, expires=now()+%s*interval '1 second',next_attempt_at=NULL
        WHERE event_id=%s RETURNING *""",
            (uuid4(), LEASE, eid),
        ).fetchone()
        c.execute(
            "INSERT INTO attempts(event_id,cycle,number) VALUES(%s,%s,%s)",
            (eid, job["retry_cycle"], job["attempts_in_cycle"]),
        )
        return dict(job, body=row["body"])


def finish(job, code):
    n = job["attempts_in_cycle"]
    retry = code in (0, 429) or 500 <= code < 600
    state = (
        "delivered"
        if 200 <= code < 300
        else "pending"
        if retry and n < LIMIT
        else "failed"
    )
    delay = random.uniform(0, min(CAP, 2 ** (n - 1))) if state == "pending" else None
    outcome = str(code) if code else "transport_error"
    with db() as c:
        changed = c.execute(
            """UPDATE deliveries SET state=%s,token=NULL,expires=NULL,
        next_attempt_at=now()+%s::float*interval '1 second',last_outcome=%s
        WHERE event_id=%s AND token=%s AND expires>clock_timestamp()""",
            (state, delay, outcome, job["event_id"], job["token"]),
        )
        if not changed.rowcount:
            return False
        record(c, job, outcome)
        return True


def worker():
    with httpx.Client(
        timeout=TIMEOUT, follow_redirects=False, trust_env=False
    ) as client:
        while True:
            try:
                job = claim()
                if not job:
                    time.sleep(POLL)
                    continue
                eid = str(job["event_id"])
                try:
                    response = client.post(
                        URL,
                        json=dict(job["body"], event_id=eid),
                        headers={"X-Webhook-Event-Id": eid},
                    )
                    code = response.status_code
                except httpx.RequestError:
                    code = 0
                if (
                    FAULT
                    and job["body"]["type"] == "fixture.crash"
                    and job["attempts_in_cycle"] == 1
                    and job["retry_cycle"] == 1
                    and code == 200
                ):
                    os._exit(42)
                print(
                    eid, code, "committed" if finish(job, code) else "stale", flush=True
                )
            except psycopg.OperationalError:
                time.sleep(POLL)


if __name__ == "__main__":
    {"setup": setup, "worker": worker}[sys.argv[1]]()
