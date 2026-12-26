"""Every SQL statement that moves a delivery through its lifecycle.

pending --claim--> in_flight --finish--> succeeded
   ^                   |---- retry ----> pending
   |                   |---- dead -----> dead --replay--> pending
   '----- sweep -------'  (lease expired: the worker is gone)
"""

import hashlib
import json
import secrets
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import asyncpg

from .config import Settings


def new_id(prefix: str) -> str:
    # Time-ordered, so primary-key inserts stay at the right-hand edge of the index.
    return f"{prefix}_{int(time.time() * 1000):012x}{secrets.token_hex(10)}"


@dataclass(slots=True)
class NewEvent:
    merchant_id: str
    type: str
    idempotency_key: str
    fingerprint: bytes
    id: str
    body: str
    created_at: datetime

    @classmethod
    def build(cls, merchant_id: str, type_: str, key: str, data: dict) -> "NewEvent":
        canonical = json.dumps([type_, data], sort_keys=True, allow_nan=False)
        event_id, now = new_id("evt"), datetime.now(UTC)
        envelope = {"id": event_id, "type": type_, "created_at": now.isoformat(), "data": data}
        return cls(
            merchant_id=merchant_id,
            type=type_,
            idempotency_key=key,
            fingerprint=hashlib.sha256(canonical.encode()).digest(),
            id=event_id,
            body=json.dumps(envelope, separators=(",", ":"), allow_nan=False),
            created_at=now,
        )


@dataclass(slots=True)
class Accepted:
    event_id: str
    result: str  # created | duplicate | conflict
    deliveries: int


@dataclass(slots=True)
class Claim:
    id: int
    attempt: int
    max_attempts: int
    event_id: str
    body: str
    endpoint_id: str
    endpoint_status: str
    url: str
    secret_enc: str
    previous_secret_enc: str | None


@dataclass(slots=True)
class Result:
    delivery_id: int
    attempt: int
    endpoint_id: str
    outcome: str  # succeeded | retry | dead
    status_code: int | None = None
    error: str | None = None
    snippet: str | None = None
    duration_ms: int | None = None
    delay_s: float = 0.0
    breaker: str | None = None  # ok | fail: what this says about the endpoint's health
    gone: bool = False


# Event and deliveries are created by one statement: either all of it is durable, or none.
_INSERT_EVENTS = """
WITH input AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[],
                         $5::bytea[], $6::text[], $7::timestamptz[])
        AS i(id, merchant_id, type, idempotency_key, fingerprint, body, created_at)
), ins AS (
    INSERT INTO events (id, merchant_id, type, idempotency_key, fingerprint, body, created_at)
    SELECT * FROM input ORDER BY merchant_id, idempotency_key  -- fixed order: no deadlocks
    ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
    RETURNING id, merchant_id, type
), del AS (
    INSERT INTO deliveries (event_id, endpoint_id, merchant_id, max_attempts, wake_at, expires_at)
    SELECT ins.id, ep.id, ins.merchant_id, $8,
           now() + make_interval(secs => $9), now() + make_interval(secs => $10)
    FROM ins JOIN endpoints ep ON ep.merchant_id = ins.merchant_id AND ep.status = 'enabled'
     AND EXISTS (SELECT 1 FROM unnest(ep.event_types) p
                 WHERE p = '*' OR p = ins.type
                    OR (right(p, 2) = '.*' AND starts_with(ins.type, left(p, -1))))
    RETURNING id, event_id, endpoint_id
)
SELECT ins.id AS event_id, del.id AS delivery_id, del.endpoint_id
FROM ins LEFT JOIN del ON del.event_id = ins.id
"""

_CLAIM = """
WITH picked AS (
    SELECT id FROM deliveries
    WHERE id = ANY($1::bigint[]) AND status = 'pending' AND next_attempt_at <= now()
    FOR UPDATE SKIP LOCKED
)
UPDATE deliveries d
SET status = 'in_flight', attempt_count = d.attempt_count + 1,
    wake_at = now() + make_interval(secs => $2)
FROM picked, events e, endpoints ep
WHERE d.id = picked.id AND e.id = d.event_id AND ep.id = d.endpoint_id
RETURNING d.id, d.attempt_count, d.max_attempts, e.id, e.body, ep.id, ep.status, ep.url,
          ep.secret_enc,
          CASE WHEN ep.previous_secret_expires_at > now() THEN ep.previous_secret_enc END
"""

# A success is a fact, so it is kept even if the lease was lost. Any other result counts only
# if this worker still holds the claim: attempt_count is the fencing token.
_FINISH = """
WITH r AS (
    SELECT * FROM unnest($1::bigint[], $2::int[], $3::text[], $4::int[], $5::text[],
                         $6::text[], $7::int[], $8::float8[])
        AS r(id, attempt, outcome, code, error, snippet, ms, delay)
), log AS (
    INSERT INTO delivery_attempts AS a
        (delivery_id, attempt, outcome, status_code, error, response_snippet, duration_ms)
    SELECT id, attempt, outcome, code, error, snippet, ms FROM r
    ON CONFLICT (delivery_id, attempt) DO UPDATE SET
        outcome = excluded.outcome, status_code = excluded.status_code, error = excluded.error,
        response_snippet = excluded.response_snippet, duration_ms = excluded.duration_ms
)
UPDATE deliveries d SET
    status = CASE r.outcome WHEN 'retry' THEN 'pending' ELSE r.outcome END,
    next_attempt_at = now() + make_interval(secs => r.delay),
    wake_at = now() + make_interval(secs => r.delay),
    last_status_code = r.code,
    last_error = r.error,
    finished_at = CASE WHEN r.outcome <> 'retry' THEN now() END
FROM r
WHERE d.id = r.id
  AND ((r.outcome = 'succeeded' AND d.status <> 'succeeded')
       OR (d.status = 'in_flight' AND d.attempt_count = r.attempt))
RETURNING d.id
"""

# Finds everything that is overdue: retries now due, ids Redis lost, and expired leases.
# SKIP LOCKED lets every worker run this at once, so there is no single sweeper to lose.
_SWEEP = """
WITH due AS (
    SELECT id, status AS was FROM deliveries
    WHERE status IN ('pending', 'in_flight') AND wake_at <= now()
    ORDER BY wake_at LIMIT $1 FOR UPDATE SKIP LOCKED
), upd AS (
    UPDATE deliveries d SET
        status = CASE WHEN x.dead THEN 'dead' ELSE 'pending' END,
        wake_at = now() + make_interval(secs => $2),
        next_attempt_at = CASE WHEN due.was = 'in_flight' THEN now() ELSE d.next_attempt_at END,
        last_error = CASE WHEN due.was = 'in_flight' THEN 'worker lost during attempt'
                          WHEN x.dead THEN 'expired: ' || coalesce(d.last_error, 'never attempted')
                          ELSE d.last_error END,
        finished_at = CASE WHEN x.dead THEN now() END
    FROM due JOIN deliveries o USING (id)
    CROSS JOIN LATERAL (SELECT o.expires_at <= now()
                            OR (due.was = 'in_flight' AND o.attempt_count >= o.max_attempts)
                        AS dead) x
    WHERE d.id = due.id
    RETURNING d.id, d.endpoint_id, d.status, d.attempt_count, d.next_attempt_at, due.was
), log AS (
    INSERT INTO delivery_attempts (delivery_id, attempt, outcome, error)
    SELECT id, attempt_count, 'worker_lost', 'lease expired before a result was saved'
    FROM upd WHERE was = 'in_flight'
    ON CONFLICT DO NOTHING
)
SELECT id, endpoint_id, status, was, extract(epoch FROM next_attempt_at)::float8 AS due FROM upd
"""

_REPLAY = """
WITH picked AS (
    SELECT d.id FROM deliveries d JOIN endpoints ep ON ep.id = d.endpoint_id
    WHERE d.status = 'dead' AND ep.status = 'enabled'
      AND ($1::bigint[] IS NULL OR d.id = ANY($1))
      AND ($2::text IS NULL OR d.merchant_id = $2)
      AND ($3::text IS NULL OR d.endpoint_id = $3)
    ORDER BY d.id LIMIT $4 FOR UPDATE OF d SKIP LOCKED
)
UPDATE deliveries d SET status = 'pending', next_attempt_at = now(), wake_at = now(),
    max_attempts = d.attempt_count + $5, expires_at = now() + make_interval(secs => $6),
    finished_at = NULL
FROM picked WHERE d.id = picked.id
RETURNING d.id
"""


async def accept_events(
    db: asyncpg.Pool, cfg: Settings, events: list[NewEvent]
) -> tuple[list[Accepted], list[tuple[int, str, float]]]:
    """Store events once per (merchant, idempotency key). Returns results and rows to dispatch."""
    rows = await db.fetch(
        _INSERT_EVENTS,
        [e.id for e in events],
        [e.merchant_id for e in events],
        [e.type for e in events],
        [e.idempotency_key for e in events],
        [e.fingerprint for e in events],
        [e.body for e in events],
        [e.created_at for e in events],
        cfg.max_attempts,
        cfg.requeue_after_s,
        cfg.max_age_s,
    )
    created: dict[str, int] = {}
    dispatch = []
    now = time.time()
    for r in rows:
        created.setdefault(r["event_id"], 0)
        if r["delivery_id"] is not None:
            created[r["event_id"]] += 1
            dispatch.append((r["delivery_id"], r["endpoint_id"], now))

    existing = {}
    repeats = [e for e in events if e.id not in created]
    if repeats:
        found = await db.fetch(
            """SELECT e.id, e.merchant_id, e.idempotency_key, e.fingerprint,
                      (SELECT count(*) FROM deliveries d WHERE d.event_id = e.id) AS n
               FROM events e JOIN unnest($1::text[], $2::text[]) AS k(m, key)
                 ON e.merchant_id = k.m AND e.idempotency_key = k.key""",
            [e.merchant_id for e in repeats],
            [e.idempotency_key for e in repeats],
        )
        existing = {(r["merchant_id"], r["idempotency_key"]): r for r in found}

    results = []
    for e in events:
        if e.id in created:
            results.append(Accepted(e.id, "created", created[e.id]))
            continue
        row = existing[(e.merchant_id, e.idempotency_key)]
        same = row["fingerprint"] == e.fingerprint
        results.append(Accepted(row["id"], "duplicate" if same else "conflict", row["n"]))
    return results, dispatch


async def claim(db: asyncpg.Pool, ids: list[int], lease_s: float) -> list[Claim]:
    return [Claim(*r) for r in await db.fetch(_CLAIM, ids, lease_s)]


async def finish(db: asyncpg.Pool, results: list[Result]) -> set[int]:
    """Save a batch of results. Returns the ids that took effect; the rest were fenced off."""
    rows = await db.fetch(
        _FINISH,
        [r.delivery_id for r in results],
        [r.attempt for r in results],
        [r.outcome for r in results],
        [r.status_code for r in results],
        [r.error for r in results],
        [r.snippet for r in results],
        [r.duration_ms for r in results],
        [r.delay_s for r in results],
    )
    gone = list({r.endpoint_id for r in results if r.gone})
    if gone:
        await db.execute(
            """UPDATE endpoints SET status = 'disabled', updated_at = now(),
                   disabled_reason = 'endpoint returned 410 Gone'
               WHERE id = ANY($1) AND status = 'enabled'""",
            gone,
        )
    return {r["id"] for r in rows}


async def sweep(db: asyncpg.Pool, cfg: Settings) -> list[asyncpg.Record]:
    return await db.fetch(_SWEEP, cfg.sweep_batch, cfg.requeue_after_s)


async def replay(
    db: asyncpg.Pool,
    cfg: Settings,
    *,
    ids: list[int] | None = None,
    merchant_id: str | None = None,
    endpoint_id: str | None = None,
    limit: int = 1000,
) -> list[int]:
    rows = await db.fetch(
        _REPLAY, ids, merchant_id, endpoint_id, limit, cfg.max_attempts, cfg.max_age_s
    )
    return [r["id"] for r in rows]


async def purge(db: asyncpg.Pool, days: float, batch: int = 5000) -> int:
    """Delete old events whose deliveries all succeeded. Dead letters are always kept."""
    total = 0
    while True:
        tag = await db.execute(
            """DELETE FROM events WHERE id IN (
                   SELECT e.id FROM events e
                   WHERE e.created_at < now() - make_interval(secs => $1)
                     AND NOT EXISTS (SELECT 1 FROM deliveries d
                                     WHERE d.event_id = e.id AND d.status <> 'succeeded')
                   LIMIT $2)""",
            days * 86400,
            batch,
        )
        n = int(tag.split()[-1])
        total += n
        if n < batch:
            return total
