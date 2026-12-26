# webhook-relay

A payment webhook delivery service. It accepts events over HTTP and delivers them to client URLs
with signatures, retries, deduplication and a dead-letter queue. A `202` means the event is on
disk and will end up either delivered or in the dead-letter queue, whichever process dies next.

**FastAPI · Postgres · Redis · Python 3.12+**

## Results

| Proof | Result |
|---|---|
| Events lost with workers killed under load | **0 of 9,000** |
| Same test with recovery switched off (control) | 6 of 6,000 lost |
| Delivery throughput, 2 workers | **7,700 events/s** |
| Accepting events, one per request | 1,800 events/s |
| Accepting events, batches of 100 | 22,000 events/s |
| Accepted to delivered at 500 events/s | p50 7 ms, p99 12 ms |

Measured on one 4-core 2.1 GHz VM that also ran the load generator, the receiver, Postgres (`fsync`
and `synchronous_commit` on) and Redis. The receiver was local, so real client latency is not
included. Raw output is in [`docs/results`](docs/results).

**The crash test** ([`proof/chaos.py`](proof/chaos.py)) runs the service as real processes at 300
events/s for 30 s. Meanwhile it `kill -9`s a worker every 2 s (15 times) and the API 3 times, wipes
Redis 3 times, and has the receiver fail 10% of requests. It then compares the event ids the
producer was given with those the receiver processed, using the receiver's own records.

- 77 deliveries were in progress when their worker died. All were recovered.
- 68 events reached the receiver twice, because a worker died after sending but before saving the
  result. All 68 were dropped using `webhook-id`, so every event was processed exactly once.
- The control run disables recovery and must lose events, which shows the test can detect loss.

## How it works

```mermaid
flowchart LR
    P[Payment system] -->|POST /v1/events| A[API]
    A -->|1. commit event + deliveries| PG[(Postgres<br/>source of truth)]
    A -->|2. push ids| R[(Redis<br/>dispatch queue)]
    R -->|3. pop ids| W[Workers]
    W <-->|4. claim with lease, save result| PG
    W -->|signed POST| C[Client URLs]
    PG -->|sweep: due retries, expired leases, ids Redis lost| R
```

**Postgres is the queue; Redis only makes it fast.** Every delivery is a row, and Redis holds
nothing but ids. That is why wiping Redis loses nothing.

| What fails | What happens |
|---|---|
| Worker dies while sending | Its lease expires and any other worker's sweep requeues the delivery |
| Worker dies between Redis and Postgres | The row is still `pending`, so the sweep pushes it again |
| API dies before commit | The producer gets no 202 and retries with the same key |
| API dies after commit, before Redis | The sweep pushes it |
| Redis is down or wiped | Events are still accepted; delivery resumes when Redis is back |
| Postgres is down | The API returns 5xx, so nothing is falsely accepted |

**No duplicate processing** comes from several layers:

1. `UNIQUE (merchant_id, idempotency_key)`: a repeated POST returns the original event, and reusing
   a key with different content returns 409.
2. `UNIQUE (event_id, endpoint_id)`: one delivery per client URL.
3. Atomic claim: only one worker can move a row from `pending` to `in_flight`.
4. Fencing: `attempt_count` only grows, so a late failure from a worker that lost its lease is ignored.
5. A stable `webhook-id`: no sender can guarantee exactly-once over HTTP, since a crash after the
   client replies but before the result is saved forces a resend. The client drops the repeat by id,
   as in [`examples/receiver.py`](examples/receiver.py).

**One bad client cannot hurt the rest.** Each endpoint has its own queue, served in rotation, with a
concurrency cap and a circuit breaker that pauses it after repeated failures.

## Quick start

```bash
docker compose up -d --build
```

Register a client URL. The secret is shown only once:

```bash
curl localhost:8000/v1/endpoints -H 'authorization: Bearer dev-api-key' -H 'content-type: application/json' \
  -d '{"merchant_id":"acme","url":"http://receiver:9000/webhooks","event_types":["payment.*"]}'
```

Give that secret to the sample receiver:

```bash
WEBHOOK_SECRET=whsec_... docker compose up -d receiver
```

Send an event, then see it arrive:

```bash
curl localhost:8000/v1/events -H 'authorization: Bearer dev-api-key' -H 'content-type: application/json' \
  -d '{"merchant_id":"acme","type":"payment.captured","idempotency_key":"pay_123:captured","data":{"amount":4200}}'
```

```bash
docker compose logs receiver
```

Interactive API docs are at http://localhost:8000/docs.

## API

| | |
|---|---|
| `POST /v1/events` | Accept one event |
| `POST /v1/events/batch` | Accept up to 500 in one transaction |
| `GET /v1/events/{id}` | Event and its deliveries |
| `POST` `GET /v1/endpoints`, `GET` `PATCH` `DELETE /v1/endpoints/{id}` | Manage client URLs |
| `POST /v1/endpoints/{id}/rotate-secret` | New secret; both sign for 24 h |
| `GET /v1/deliveries`, `GET /v1/deliveries/{id}` | Status and full attempt history |
| `GET /v1/dead-letters` | What could not be delivered, and why |
| `POST /v1/dead-letters/replay` | Requeue by id, merchant or endpoint |
| `GET /healthz` `/readyz` `/metrics` | Operations (Prometheus) |

## Delivery rules

- **Success** is any 2xx within 10 s. Redirects are not followed.
- **Retries** use exponential backoff with jitter: about 5 s, 10 s, 20 s and so on, up to 6 h apart.
  `Retry-After` is honoured.
- **Dead letter** after 12 attempts or 3 days. `410 Gone` dead-letters at once and disables the URL.
- **Order is not guaranteed**, because a retried event can arrive after a newer one. Clients should
  use `created_at` or fetch the current state.
- **Signatures** follow [Standard Webhooks](https://www.standardwebhooks.com): HMAC-SHA256 over
  `id.timestamp.body`, so existing client libraries can verify them.

## Security

- Client URLs must be public `https`. The address is checked again when connecting, so DNS rebinding
  cannot reach internal hosts such as cloud metadata services.
- Signing secrets are encrypted at rest, and the encryption key can be rotated.
- The API is meant for internal callers: any valid API key can act for any merchant.
- `/metrics` and `/readyz` need no key, so keep them off the public internet.

## Tests and proofs

The tests use real Postgres and Redis. This script starts throwaway copies without Docker (it needs
both installed):

```bash
scripts/local_services.sh start
```

```bash
uv run pytest -q
```

```bash
uv run python -m proof.chaos
```

```bash
uv run python -m proof.chaos --no-recovery
```

```bash
uv run python -m proof.bench
```

## Configuration

Environment variables start with `RELAY_`; [`relay/config.py`](relay/config.py) lists them all. To
scale, add workers or API replicas; they need no coordination. Schedule
`python -m relay purge --days 30` to delete old delivered events. This also forgets their idempotency
keys, so keep them for longer than your producer could retry.

## Layout

| | |
|---|---|
| `relay/store.py` | Every SQL state change. Start here |
| `relay/worker.py` | Claim, send, save, recover |
| `relay/queue.py` | Redis queues, fairness, circuit breaker |
| `relay/api.py` | HTTP API |
| `relay/crypto.py`, `relay/urlguard.py` | Signatures, SSRF protection |
| `proof/` | Crash test and benchmark |
