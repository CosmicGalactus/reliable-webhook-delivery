# Reliable webhook delivery

Submit an event, follow attempts and replay failures through a local FastAPI dashboard backed by PostgreSQL. The receiver uses the event ID to apply one effect across duplicate HTTP requests.

## Run locally

Run `docker compose up --build` and visit [the queue](http://127.0.0.1:8000/) or [the API docs](http://127.0.0.1:8000/docs). Send the sample twice to inspect key reuse. Change the payload without changing the key to see a conflict. Stop with `docker compose down`. The volume retains data.

For a native setup, use Python 3.11+, install `pip install -r requirements.txt`, and export DATABASE_URL for a dedicated PostgreSQL database in each shell. Run `python service.py setup` once, then run these processes in separate shells.

```sh
uvicorn service:receiver --port 8001
uvicorn service:app --port 8000
python service.py worker
```

The operator API is unauthenticated. Keep it local. The destination is fixed in server configuration. Open [simulator.html](simulator.html) separately for an offline illustration.

## Verify recovery

Use **a separate empty database** with no running workers. Tests truncate the lab tables in that database. Set DATABASE_URL to that test database, then run `DISPOSABLE_TEST_DB=yes python -m pytest -qs`. The crash drill starts a receiver on loopback port 18732, exits the first worker with code 42 after acknowledgement, then starts a replacement. In a local PostgreSQL 19 run, one event produced two HTTP requests and one receipt.

The API commits both rows atomically. Workers claim due work with SKIP LOCKED and finalize only with a current, unexpired token. Timeouts, transport failures, 429 and 5xx retry with capped jitter up to five attempts by default. Other failures terminate the cycle. Replay preserves history. A receiver must independently deduplicate effects. See [requirements and tradeoffs](docs/PRD.md).
