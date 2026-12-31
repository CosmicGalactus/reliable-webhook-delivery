# Reliable Webhook Delivery Service

**Product requirements · v0.1 · Three weeks · 8–10 hours per week**

## 1. Product and audience

A developer submits an event once, tracks its delivery, and can retry it after a terminal failure. A worker delivers events over HTTP and recovers pending work after a crash. An interviewer can reproduce what happens when the receiving service commits an effect but the sender never records its acknowledgement.

**Portfolio goal** 

**Core guarantee** — Committed events have durable delivery records. A delivery can reach the receiver multiple times. The demo receiver applies its effect once per event ID. Delivery may end in terminal failure after the retry budget is spent.

**MVP boundary** — One configured local receiver and one demo client. Include API, worker, durable storage, bounded retries, status, replay, tests, and a crash demo. Defer authentication, multitenancy, arbitrary destination URLs, payload signing, a dashboard, and cloud hosting. Run the operator endpoints in a local demo environment.

## 2. User flows and requirements

| ID | Requirement | Acceptance check |
|---|---|---|
| W1 | Accept an event and create a pending delivery in a single database transaction | A simulated write failure leaves neither row. A 202 response always corresponds to both rows. |
| W2 | Deduplicate event submission by client and idempotency key | Concurrent submissions with the same key and body return one event ID. Reusing the key with a different body returns 409. |
| W3 | Report current status and attempts | A reviewer can follow one event from pending through delivered or failed and inspect its last result. |
| W4 | Claim due work with an expiring lease | Two workers cannot claim the same unexpired job. An expired lease is reclaimable. A stale worker cannot overwrite a newer result. |
| W5 | Retry only eligible failures within a budget | Timeouts, connection failures, 429, and 5xx follow bounded retry rules. Other 4xx and unsupported redirects are terminal. |
| W6 | Preserve failed events and allow replay | Replay is accepted only from failed. It keeps the event ID, starts a new retry cycle, and preserves prior history. |
| W7 | Apply the demo receiver effect once per event | After the receiver commits and the worker crashes, a retry is observed and the receiver still has one receipt. |
| W8 | Make results inspectable | README commands run the demo and output accepted, delivered, failed, and pending counts alongside HTTP attempts and receiver effects. |

## 3. Architecture

```mermaid
flowchart LR
    C[Demo client] --> A[FastAPI]
    A -->|Insert event and pending job in one transaction| DB[(PostgreSQL)]
    W[Python worker] -->|Claim lease and record attempt outcome| DB
    W -->|POST with stable event ID| R[Demo receiver]
    R -->|Insert one receipt per event ID| RD[(Receiver schema)]
    A -->|Read status and replay failures| DB
```

**Stack** — Python, FastAPI, Pydantic, SQLAlchemy, Alembic, PostgreSQL, HTTPX, Docker Compose, pytest, Ruff, and GitHub Actions. Use PostgreSQL for the queue to keep event acceptance and creation of pending work inside one transaction. Use a separate database schema for the demo receiver so the HTTP boundary stays visible. Run one worker normally and two in the concurrency test.

**Delivery lifecycle** — `pending → leased → delivered`, `leased → pending` after a retryable failure, and `leased → failed` after a terminal response or exhausted budget. Expired leases become eligible for reclaim while budget remains. If an attempt expires at the budget limit, record a terminal outcome with acknowledgement unknown. A manual replay moves `failed → pending` and starts a new retry cycle.

1. Claim one due job in a short transaction using a row lock with `FOR UPDATE SKIP LOCKED`. Write the lease expiry, claim token, and attempt record together. Commit before HTTP.
2. Send a POST to the configured receiver with the stable event ID. Use an HTTP timeout shorter than the lease. Disable automatic redirects. Never sleep during a database transaction.
3. Finalize the attempt only if the claim token still matches. When reclaiming a job after an expired lease, mark the abandoned attempt as outcome unknown. Retry can duplicate the HTTP request even if no acknowledgement was recorded.
4. On the receiver side, insert a receipt keyed by event ID within the effect transaction. A duplicate request with the same event ID returns success and leaves that receipt unchanged.

## 4. API and data

| Endpoint | Contract |
|---|---|
| POST /events | JSON containing event type and payload. Require an Idempotency-Key header. Return 202 and stable event ID after commit. Return 409 for the same key with a different validated request. |
| GET /events/{event_id} | Return state, attempt count, retry cycle, next attempt if applicable, and last result. Unknown IDs return 404. |
| POST /events/{event_id}/replay | Return 202 when a failed event is requeued. Return 409 for other states. Make concurrent requests safe by updating only a failed row. |
| GET /health and GET /metrics | Report service readiness and delivery metrics. Keep payload contents out of logs and metrics. |
| Receiver POST /webhook | Accept stable event ID and payload. Commit the receipt, then acknowledge. Duplicate delivery acknowledges the original receipt. |

| Table | Key fields and constraints |
|---|---|
| events | Event ID, demo client ID, idempotency key, validated request payload, created time. Unique by client and idempotency key. |
| deliveries | Event ID, state, attempt count for current cycle, cycle number, next attempt, lease expiry, claim token, latest outcome. One delivery per event. Index due work and lease expirations. |
| delivery_attempts | Delivery ID, retry cycle, attempt number, started and finished timestamps, outcome, HTTP status, error category. Unique by delivery, cycle, and attempt number. |
| receiver.receipts | Event ID as primary key, first-received time, demo effect record. |

**Suggested demo defaults** — Five attempts per cycle, a 3-second HTTP timeout, a 15-second lease, and capped backoff with jitter. Keep these configurable for tests. Reject oversized or invalid requests. Log event and attempt IDs, latency, and error categories. Expose queue depth, oldest pending age, and retry counts.

## 5. Three-week delivery plan

| When | Build | Completion evidence |
|---|---|---|
| Week 1, days 1–2 | Repo, HTTP contract, Compose, schema and migrations | Fresh stack is healthy and schema migrates cleanly. |
| Week 1, days 3–5 | Atomic submit, idempotency, status, one-worker delivery, receiver receipt | One command proves repeat submission creates one event and one effect. |
| Week 2, days 6–7 | Lease and claim token, retry policy, terminal failure, manual replay | Two workers and controlled HTTP failures exercise the state machine in real Postgres. |
| Week 2, days 8–10 | Receiver deduplication, test-only crash hook, CI | Worker exits after receiver commit, restarts, and retries. Exactly one demo receipt remains. |
| Week 3, days 11–13 | Metrics, baseline, failure run, results and runbook | Accepted events reconcile with delivery states. Attempts and effects are reported separately. |
| Week 3, days 14–15 | Clean-checkout test, short recording, release tag | A reviewer can reproduce the failure and understand the outcome. |

**Cut line if time slips** — Keep event acceptance, lease recovery, receiver deduplication, and the repeatable crash test. Defer a dashboard and larger load runs. Publish the test count and the actual experiment scope.

## 6. Evaluation and launch criteria

- Run 1,000 synthetic events under a steady baseline, then repeat the same load with controlled timeouts, failed responses, and a worker crash after receiver commit. Freeze client concurrency and stop conditions before comparing runs.
- Report accepted events, terminal deliveries, pending or leased at cutoff, HTTP attempts, unique receiver effects, recovery time after restart, and median and p95 time from acceptance to terminal state.
- Reconcile every accepted event to a state. Verify no unexpected duplicate receiver effects and no accepted event without a delivery record. Induce at least one terminal failure, then show explicit replay. A run that exposes an unresolved discrepancy goes into the results as a failed run.
- CI covers concurrent idempotency, two workers, stale claims, retry limit, replay, and crash after receipt. Capture commit and runtime versions, fixture configuration, run command, start and cutoff times, and raw output.

## 7. GitHub and résumé

**Repository** — `reliable-webhook-delivery`. Put a one-minute quick start, architecture, and crash demo above implementation details. Include migrations, seeded fixtures, CI workflow, `docs/results.md`, and a runbook covering queue backlog, failed delivery, and replay. Include one timeline showing worker exit, lease expiry, retry, and receiver deduplication. Pin the repo once the README matches the tagged release.

**Résumé, after verification**

- Built a webhook delivery API and worker in FastAPI and PostgreSQL with atomic job creation, expiring leases, bounded retries, and manual replay.
- Tested [N] synthetic events under [faults tested]. Verified [result], including a worker crash after receiver commit that triggered a retry while preserving one receiver effect.

**Interview prompts** — Why a PostgreSQL queue? Why is the acknowledgement ambiguous after a worker crash? What prevents an expired worker from recording a late result? What would change for multiple destinations or higher throughput?

## 8. Request and response examples

Use `application/json` with a suggested 64 KiB request limit and an idempotency key of 1–128 characters. Define an event type as a nonempty string of at most 100 characters. Require a JSON object for the payload. Reject oversized bodies with 413, invalid request fields with 422, and idempotency conflicts with 409. Keep error bodies short and machine-readable.

```http
POST /events HTTP/1.1
Content-Type: application/json
Idempotency-Key: demo-order-42-created

{"type":"order.created","payload":{"order_id":"demo-42","total_minor_units":129900}}
```

```json
{
  "event_id": "00000000-0000-4000-8000-000000000042",
  "status_url": "/events/00000000-0000-4000-8000-000000000042"
}
```

- First acceptance and a matching retry both return 202 with the original ID and status URL. The creation response omits delivery state because it can change before the client reads it.
- Compare idempotent requests after JSON parsing and validation. Object key order and insignificant whitespace should not affect the comparison. Preserve differences in array order and meaningful values.
- The receiver gets the event ID in both the request envelope and an `X-Webhook-Event-Id` header. Reject a mismatch. The response contains the stored receipt ID for both first delivery and duplicate delivery.
- For `GET /events/{event_id}`, return `event_id`, `state`, `retry_cycle`, `attempts_in_cycle`, nullable `next_attempt_at`, and nullable `last_outcome` with HTTP status or error category. Use UTC timestamps. Avoid returning the payload or full receiver response in the status endpoint.
- For manual replay, return the same event ID, incremented retry cycle, and new state. If two operators replay together, one update succeeds and the other sees a conflict.

## 9. Transaction behavior and failure matrix

**Create** — Attempt insertion using the unique client and key constraint. On conflict, read the committed event and compare its stored validated request. Only the transaction that creates the event inserts a delivery. If it rolls back between the two inserts, a later request can still create the pair.

**Claim** — In one transaction, choose the oldest eligible job ordered by due time and ID, acquire its row lock, finish any expired attempt as `acknowledgement_unknown`, and create the next attempt. Set a new token and lease. If the expired attempt used the last slot in the cycle, finalize as failed with acknowledgement unknown. Use database time for lease comparisons.

**Send and finish** — Commit the claim before making the HTTP request. Disable HTTP-client retries so the worker records each attempt explicitly. Finish only while the token still owns the lease. Update the attempt and delivery together. An expired or superseded worker logs a stale result and leaves the newer state intact.

**Delay calculation** — Start with one second, double the nominal delay per retry, cap at 30 seconds, and choose jitter within the capped interval. Use a seeded delay source or a controlled clock for tests. The first release can apply the same bounded rule to 429 responses and document how it handles `Retry-After`.

| Failure | Expected result | Evidence |
|---|---|---|
| API commits but the client loses the response | Repeating the same request returns the same event ID | One event and one delivery row |
| API fails before the transaction commits | No successful acceptance or orphaned work | No rows from the failed request |
| Worker dies after claim and before HTTP | The lease expires and another attempt can start | Expired attempt and subsequent claim in the audit trail |
| Receiver commits but the worker dies before recording success | A retry reaches the receiver and reuses the receipt | Two HTTP requests and one effect |
| Old worker returns after its lease expires | Stale completion cannot change the current delivery state | New claim token and unchanged terminal state |
| Receiver never becomes available | Bounded attempts and a terminal record | Attempt history and failed status |
| Receiver returns a permanent 4xx | Immediate terminal failure | No follow-up attempt until manual replay |
| Database is unavailable during a status update | The worker does not infer that delivery failed or succeeded | Unconfirmed attempt remains recoverable by lease expiry |

Make the failure injection fixture-specific. For the crash-after-commit scenario, record receipt creation at the receiver and make the worker exit immediately after it receives the acknowledgement. The test harness confirms the exit and starts a fresh worker. Consume the crash trigger once so it does not kill every retry.

## 10. Configuration, operations, and repository layout

| Variable | Local default or rule |
|---|---|
| DATABASE_URL | Required at startup. Compose provides it to the API and worker. |
| WEBHOOK_RECEIVER_URL | Fixed Compose receiver URL. Client requests supply no destination URL. |
| DELIVERY_HTTP_TIMEOUT_SECONDS | 3 |
| DELIVERY_LEASE_SECONDS | 15. Require it to exceed the HTTP timeout. |
| DELIVERY_MAX_ATTEMPTS | 5 per cycle |
| DELIVERY_BACKOFF_CAP_SECONDS | 30 |
| DELIVERY_POLL_INTERVAL_SECONDS | 1 for the demo |
| DEMO_FAULT_MODE | Off by default. Enable only for the scripted local test. |

```text
src/webhook_service/
  api.py
  models.py
  settings.py
  delivery_store.py
  worker.py
  retry.py
demo_receiver/
migrations/
tests/unit/
tests/integration/
scripts/
  smoke.py
  crash_demo.py
  benchmark.py
docs/
  architecture.md
  results.md
  runbook.md
compose.yaml
.env.example
.github/workflows/ci.yml
```

**Startup order** — Wait for PostgreSQL readiness, run migrations as one setup step, then start the API and worker. Expose application readiness only when the database is reachable and initialized. Treat an empty queue as healthy. For manual troubleshooting, inspect oldest pending age, worker logs, and the attempt history for one event.

**Operational walkthrough** — Start with a healthy receiver, introduce a temporary failure, inspect growing queue age, restore the receiver, and watch pending work clear. Reproduce a permanent failure separately, check the failed status, and replay it after restoring the receiver. Verify that a replay of an event already applied by the receiver returns its original receipt.

**Benchmark record** — Keep one JSON or CSV record per run containing version, seed, concurrency, submission order, accepted IDs, fault timings, cutoff, and counts by state. Define recovery time as worker restart to the first committed successful delivery after restart, and separately report time for the queue to drain. If a run never recovers before cutoff, report that explicitly.

**Release checklist**

- The quick start, crash drill, and teardown work from a fresh checkout.
- Retry and lease tests use a controlled clock where practical. At least one integration test exercises a real worker exit and restart.
- The latest tag and benchmark commit agree, or the README identifies both commits.
- The architecture note explains what happens before commit, after receiver commit, and after lease expiry.
- Demo logs and fixtures contain synthetic payloads and local configuration only.
