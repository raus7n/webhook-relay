import hmac
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from redis.asyncio import Redis

from . import metrics, store
from .config import Settings, get_settings
from .crypto import SecretBox, new_secret
from .db import create_pool
from .logs import setup_logging
from .urlguard import UnsafeURL, check_url
from .worker import make_queue

log = logging.getLogger("relay.api")

MerchantId = Annotated[str, Field(pattern=r"^[A-Za-z0-9_\-]{1,64}$", examples=["acme"])]
EventType = Annotated[
    str,
    Field(pattern=r"^[a-z0-9_]+(\.[a-z0-9_]+)*$", max_length=100, examples=["payment.captured"]),
]
TypeFilter = Annotated[
    str, Field(pattern=r"^(\*|[a-z0-9_]+(\.[a-z0-9_]+)*(\.\*)?)$", max_length=100)
]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class EventIn(Strict):
    merchant_id: MerchantId
    type: EventType
    idempotency_key: Annotated[
        str, Field(pattern=r"^[\x21-\x7e]{1,200}$", examples=["pay_123:captured"])
    ] = Field(description="Sending the same key again never creates a second event.")
    data: dict[str, Any] = Field(examples=[{"payment_id": "pay_123", "amount": 4200}])


class EventAccepted(BaseModel):
    id: str
    result: Literal["created", "duplicate", "conflict"]
    deliveries: int


class BatchIn(Strict):
    events: Annotated[list[EventIn], Field(min_length=1, max_length=500)]


class BatchOut(BaseModel):
    results: list[EventAccepted]


class EndpointIn(Strict):
    merchant_id: MerchantId
    url: Annotated[str, Field(max_length=2048, examples=["https://example.com/webhooks"])]
    description: Annotated[str, Field(max_length=500)] = ""
    event_types: Annotated[list[TypeFilter], Field(min_length=1, max_length=50)] = Field(
        ["*"], description='Exact types, prefixes such as "payment.*", or "*" for everything.'
    )


class EndpointPatch(Strict):
    url: Annotated[str, Field(max_length=2048)] | None = None
    description: Annotated[str, Field(max_length=500)] | None = None
    event_types: Annotated[list[TypeFilter], Field(min_length=1, max_length=50)] | None = None
    status: Literal["enabled", "disabled"] | None = None


class EndpointOut(BaseModel):
    id: str
    merchant_id: str
    url: str
    description: str
    event_types: list[str]
    status: str
    disabled_reason: str | None
    created_at: datetime
    updated_at: datetime


class EndpointWithSecret(EndpointOut):
    secret: str = Field(description="Signing secret. Shown only in this response.")


class AttemptOut(BaseModel):
    attempt: int
    outcome: str
    status_code: int | None
    error: str | None
    response_snippet: str | None
    duration_ms: int | None
    finished_at: datetime


class DeliveryOut(BaseModel):
    id: int
    event_id: str
    endpoint_id: str
    merchant_id: str
    status: str
    attempt_count: int
    max_attempts: int
    next_attempt_at: datetime | None
    last_status_code: int | None
    last_error: str | None
    created_at: datetime
    finished_at: datetime | None


class DeliveryDetail(DeliveryOut):
    attempts: list[AttemptOut]


class DeliveryPage(BaseModel):
    items: list[DeliveryOut]
    next_cursor: int | None = Field(description="Pass as `cursor` to get the next page.")


class EventOut(BaseModel):
    id: str
    merchant_id: str
    type: str
    idempotency_key: str
    body: str = Field(description="The exact JSON text sent to clients.")
    created_at: datetime
    deliveries: list[DeliveryOut]


class ReplayIn(Strict):
    delivery_ids: Annotated[list[int], Field(min_length=1, max_length=1000)] | None = None
    merchant_id: MerchantId | None = None
    endpoint_id: str | None = None
    limit: Annotated[int, Field(ge=1, le=1000)] = 1000


class ReplayOut(BaseModel):
    replayed: list[int]


_bearer = HTTPBearer(auto_error=False)


def require_key(
    request: Request, cred: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)]
) -> None:
    given = cred.credentials.encode() if cred else b""
    keys = request.app.state.cfg.api_key_list
    # No early exit, so timing does not reveal which key was close.
    if not sum(hmac.compare_digest(given, k.encode()) for k in keys):
        raise HTTPException(401, "missing or invalid API key", {"WWW-Authenticate": "Bearer"})


v1 = APIRouter(prefix="/v1", dependencies=[Depends(require_key)])


# -- events ----------------------------------------------------------------------------------


async def _accept(request: Request, items: list[EventIn]) -> list[store.Accepted]:
    state = request.app.state
    events = []
    for item in items:
        try:
            event = store.NewEvent.build(
                item.merchant_id, item.type, item.idempotency_key, item.data
            )
        except ValueError as exc:  # NaN or Infinity, which are not valid JSON
            raise HTTPException(422, f"data is not valid JSON: {exc}") from exc
        if len(event.body) > state.cfg.max_payload_bytes:
            raise HTTPException(413, f"event exceeds {state.cfg.max_payload_bytes} bytes")
        events.append(event)

    results, dispatch = await store.accept_events(state.db, state.cfg, events)
    # The events are committed now, so they are safe whatever happens below.
    try:
        await state.queue.push(dispatch)
    except Exception as exc:
        log.warning("redis push failed, the sweeper will pick it up", extra={"error": repr(exc)})
    for r in results:
        metrics.EVENTS.labels(r.result).inc()
    return results


@v1.post("/events", status_code=202, tags=["events"], responses={409: {}, 413: {}})
async def create_event(body: EventIn, request: Request, response: Response) -> EventAccepted:
    """Accept one event. A 202 means it is durably stored and will be delivered or dead-lettered.

    On a timeout or 5xx, send it again with the same `idempotency_key`; a repeat returns 200
    and the original event id. Reusing a key with different content returns 409.
    """
    [r] = await _accept(request, [body])
    if r.result == "conflict":
        raise HTTPException(409, f"idempotency_key was already used for {r.event_id}")
    if r.result == "duplicate":
        response.status_code = 200
    return EventAccepted(id=r.event_id, result=r.result, deliveries=r.deliveries)


@v1.post("/events/batch", status_code=202, tags=["events"])
async def create_events(body: BatchIn, request: Request) -> BatchOut:
    """Accept up to 500 events in one transaction. Results are in request order."""
    results = await _accept(request, body.events)
    return BatchOut(
        results=[
            EventAccepted(id=r.event_id, result=r.result, deliveries=r.deliveries) for r in results
        ]
    )


@v1.get("/events/{event_id}", tags=["events"])
async def get_event(event_id: str, request: Request) -> EventOut:
    db = request.app.state.db
    event = await db.fetchrow("SELECT * FROM events WHERE id = $1", event_id)
    if not event:
        raise HTTPException(404, "event not found")
    rows = await db.fetch("SELECT * FROM deliveries WHERE event_id = $1 ORDER BY id", event_id)
    return EventOut(**dict(event), deliveries=[_delivery(r) for r in rows])


# -- endpoints -------------------------------------------------------------------------------


def _check_url(cfg: Settings, url: str) -> None:
    try:
        check_url(url, allow_http=cfg.allow_http, allow_private=cfg.allow_private_networks)
    except UnsafeURL as exc:
        raise HTTPException(422, str(exc)) from exc


async def _endpoint(request: Request, endpoint_id: str):
    row = await request.app.state.db.fetchrow(
        "SELECT * FROM endpoints WHERE id = $1 AND status <> 'deleted'", endpoint_id
    )
    if not row:
        raise HTTPException(404, "endpoint not found")
    return dict(row)


@v1.post("/endpoints", status_code=201, tags=["endpoints"])
async def create_endpoint(body: EndpointIn, request: Request) -> EndpointWithSecret:
    """Register a client URL. The signing secret is returned here and never again."""
    state = request.app.state
    _check_url(state.cfg, body.url)
    secret = new_secret()
    row = await state.db.fetchrow(
        """INSERT INTO endpoints (id, merchant_id, url, description, event_types, secret_enc)
           VALUES ($1, $2, $3, $4, $5, $6) RETURNING *""",
        store.new_id("ep"),
        body.merchant_id,
        body.url,
        body.description,
        body.event_types,
        state.box.encrypt(secret),
    )
    return EndpointWithSecret(**dict(row), secret=secret)


@v1.get("/endpoints", tags=["endpoints"])
async def list_endpoints(merchant_id: MerchantId, request: Request) -> list[EndpointOut]:
    rows = await request.app.state.db.fetch(
        "SELECT * FROM endpoints WHERE merchant_id = $1 AND status <> 'deleted' ORDER BY id",
        merchant_id,
    )
    return [EndpointOut(**dict(r)) for r in rows]


@v1.get("/endpoints/{endpoint_id}", tags=["endpoints"])
async def get_endpoint(endpoint_id: str, request: Request) -> EndpointOut:
    return EndpointOut(**await _endpoint(request, endpoint_id))


@v1.patch("/endpoints/{endpoint_id}", tags=["endpoints"])
async def update_endpoint(endpoint_id: str, body: EndpointPatch, request: Request) -> EndpointOut:
    state = request.app.state
    if body.url is not None:
        _check_url(state.cfg, body.url)
    row = await state.db.fetchrow(
        """UPDATE endpoints SET url = coalesce($2, url),
               description = coalesce($3, description), event_types = coalesce($4, event_types),
               status = coalesce($5, status), updated_at = now(),
               disabled_reason = CASE $5 WHEN 'enabled' THEN NULL
                                         WHEN 'disabled' THEN 'disabled by request'
                                         ELSE disabled_reason END
           WHERE id = $1 AND status <> 'deleted' RETURNING *""",
        endpoint_id,
        body.url,
        body.description,
        body.event_types,
        body.status,
    )
    if not row:
        raise HTTPException(404, "endpoint not found")
    if body.url is not None or body.status == "enabled":
        try:
            await state.queue.reset_breaker(endpoint_id)
        except Exception as exc:
            log.warning("breaker reset failed", extra={"error": repr(exc)})
    return EndpointOut(**dict(row))


@v1.delete("/endpoints/{endpoint_id}", status_code=204, tags=["endpoints"])
async def delete_endpoint(endpoint_id: str, request: Request) -> None:
    """Stop deliveries to this URL. Delivery history is kept."""
    tag = await request.app.state.db.execute(
        "UPDATE endpoints SET status = 'deleted', updated_at = now() "
        "WHERE id = $1 AND status <> 'deleted'",
        endpoint_id,
    )
    if tag == "UPDATE 0":
        raise HTTPException(404, "endpoint not found")


@v1.post("/endpoints/{endpoint_id}/rotate-secret", tags=["endpoints"])
async def rotate_secret(endpoint_id: str, request: Request) -> EndpointWithSecret:
    """Issue a new secret. Requests carry both signatures until the overlap ends (24 h)."""
    state = request.app.state
    secret = new_secret()
    row = await state.db.fetchrow(
        """UPDATE endpoints SET previous_secret_enc = secret_enc, secret_enc = $2,
               previous_secret_expires_at = now() + make_interval(secs => $3), updated_at = now()
           WHERE id = $1 AND status <> 'deleted' RETURNING *""",
        endpoint_id,
        state.box.encrypt(secret),
        state.cfg.secret_overlap_s,
    )
    if not row:
        raise HTTPException(404, "endpoint not found")
    return EndpointWithSecret(**dict(row), secret=secret)


# -- deliveries and dead letters -------------------------------------------------------------


def _delivery(row) -> DeliveryOut:
    out = DeliveryOut(**dict(row))
    if out.status != "pending":
        out.next_attempt_at = None
    return out


async def _page(request: Request, merchant_id, endpoint_id, status, cursor, limit) -> DeliveryPage:
    # Only add the filters in use, so Postgres can pick the matching index.
    where, args = [], []
    for column, op, value in (
        ("merchant_id", "=", merchant_id),
        ("endpoint_id", "=", endpoint_id),
        ("id", "<", cursor),
    ):
        if value is not None:
            args.append(value)
            where.append(f"{column} {op} ${len(args)}")
    if status:
        where.append(f"status = '{status}'")  # a Literal, never free text
    clause = f"WHERE {' AND '.join(where)}" if where else ""
    rows = await request.app.state.db.fetch(
        f"SELECT * FROM deliveries {clause} ORDER BY id DESC LIMIT {int(limit)}", *args
    )
    return DeliveryPage(
        items=[_delivery(r) for r in rows],
        next_cursor=rows[-1]["id"] if len(rows) == limit else None,
    )


Limit = Annotated[int, Query(ge=1, le=500)]


@v1.get("/deliveries", tags=["deliveries"])
async def list_deliveries(
    request: Request,
    merchant_id: MerchantId,
    endpoint_id: str | None = None,
    status: Literal["pending", "in_flight", "succeeded", "dead"] | None = None,
    cursor: int | None = None,
    limit: Limit = 50,
) -> DeliveryPage:
    return await _page(request, merchant_id, endpoint_id, status, cursor, limit)


@v1.get("/deliveries/{delivery_id}", tags=["deliveries"])
async def get_delivery(delivery_id: int, request: Request) -> DeliveryDetail:
    """One delivery with its full attempt history."""
    db = request.app.state.db
    row = await db.fetchrow("SELECT * FROM deliveries WHERE id = $1", delivery_id)
    if not row:
        raise HTTPException(404, "delivery not found")
    attempts = await db.fetch(
        "SELECT * FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt", delivery_id
    )
    return DeliveryDetail(
        **_delivery(row).model_dump(), attempts=[AttemptOut(**dict(a)) for a in attempts]
    )


@v1.get("/dead-letters", tags=["dead letters"])
async def list_dead_letters(
    request: Request,
    merchant_id: MerchantId | None = None,
    endpoint_id: str | None = None,
    cursor: int | None = None,
    limit: Limit = 50,
) -> DeliveryPage:
    return await _page(request, merchant_id, endpoint_id, "dead", cursor, limit)


@v1.post("/dead-letters/replay", tags=["dead letters"])
async def replay_dead_letters(body: ReplayIn, request: Request) -> ReplayOut:
    """Put dead letters back in the queue with a fresh retry budget.

    Give ids, a merchant or an endpoint. Dead letters of disabled endpoints are skipped, so
    enable the endpoint first. The `webhook-id` is unchanged, so clients can still deduplicate.
    """
    if not (body.delivery_ids or body.merchant_id or body.endpoint_id):
        raise HTTPException(422, "give delivery_ids, merchant_id or endpoint_id")
    state = request.app.state
    ids = await store.replay(
        state.db,
        state.cfg,
        ids=body.delivery_ids,
        merchant_id=body.merchant_id,
        endpoint_id=body.endpoint_id,
        limit=body.limit,
    )
    return ReplayOut(replayed=ids)


# -- operations ------------------------------------------------------------------------------

ops = APIRouter(tags=["operations"])


@ops.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@ops.get("/readyz")
async def readyz(request: Request, response: Response) -> dict[str, str]:
    """Not ready without Postgres. Without Redis, events are still accepted safely."""
    state = request.app.state
    out = {"postgres": "ok", "redis": "ok"}
    try:
        await state.db.fetchval("SELECT 1", timeout=2)
    except Exception:
        out["postgres"] = "down"
        response.status_code = 503
    try:
        await state.redis.ping()
    except Exception:
        out["redis"] = "down"
    return out


@ops.get("/metrics")
async def prometheus(request: Request) -> Response:
    row = await request.app.state.db.fetchrow(
        """SELECT (SELECT count(*) FROM deliveries WHERE status = 'dead') AS dead,
                  count(*) FILTER (WHERE status = 'pending') AS pending,
                  count(*) FILTER (WHERE status = 'in_flight') AS in_flight,
                  coalesce(extract(epoch FROM now() - min(next_attempt_at)
                      FILTER (WHERE status = 'pending')), 0)::float8 AS oldest
           FROM deliveries WHERE status IN ('pending', 'in_flight')"""
    )
    for status in ("pending", "in_flight", "dead"):
        metrics.BACKLOG.labels(status).set(row[status])
    metrics.OLDEST_DUE.set(max(0.0, row["oldest"]))
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def create_app(cfg: Settings | None = None) -> FastAPI:
    cfg = cfg or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        setup_logging(cfg.log_level)
        app.state.cfg = cfg
        app.state.box = SecretBox(cfg.encryption_keys)
        app.state.db = await create_pool(cfg.database_url, cfg.db_pool_size)
        # Short timeouts: a hung Redis must not hold up accepting payments.
        app.state.redis = Redis.from_url(cfg.redis_url, socket_timeout=1, socket_connect_timeout=1)
        app.state.queue = make_queue(app.state.redis, cfg)
        yield
        await app.state.redis.aclose()
        await app.state.db.close()

    app = FastAPI(title="webhook-relay", version="1.0.0", lifespan=lifespan)
    app.include_router(v1)
    app.include_router(ops)
    return app
