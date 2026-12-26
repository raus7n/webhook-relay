"""Tests run against real Postgres and Redis: the guarantees live in their semantics.

Each test gets its own database. Redis database 15 is flushed before each test.
"""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import asyncpg
import httpx
import pytest
from aiohttp import web
from cryptography.fernet import Fernet
from redis.asyncio import Redis

from relay import db as relay_db
from relay import store
from relay.api import create_app
from relay.config import Settings
from relay.worker import Worker

PG = os.environ.get("TEST_DATABASE_ADMIN_URL", "postgresql://postgres@127.0.0.1:55432/postgres")
REDIS = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:56379/15")
FERNET = Fernet.generate_key().decode()


@pytest.fixture
async def make_cfg():
    name = "test_" + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(PG)
    await admin.execute(f'CREATE DATABASE "{name}"')
    url = PG.rsplit("/", 1)[0] + "/" + name
    await relay_db.migrate(url)
    async with Redis.from_url(REDIS) as redis:
        await redis.flushdb()

    def make(**overrides) -> Settings:
        values = {
            "database_url": url,
            "redis_url": REDIS,
            "api_keys": "test-key",
            "encryption_keys": FERNET,
            "allow_http": True,
            "allow_private_networks": True,
            "request_timeout_s": 1,
            "lease_s": 6,
            "backoff_base_s": 0.05,
            "backoff_cap_s": 0.2,
            "sweep_interval_s": 0.05,
            "max_attempts": 4,
        }
        return Settings(_env_file=None, **(values | overrides))

    yield make
    await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    await admin.close()


@pytest.fixture
def cfg(make_cfg):
    return make_cfg()


@asynccontextmanager
async def api_client(cfg):
    app = create_app(cfg)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://relay",
            headers={"authorization": "Bearer test-key"},
        ) as client:
            client.app = app
            yield client


@pytest.fixture
async def api(cfg):
    async with api_client(cfg) as client:
        yield client


@pytest.fixture
async def db(cfg):
    pool = await relay_db.create_pool(cfg.database_url, 4)
    yield pool
    await pool.close()


@asynccontextmanager
async def running_worker(cfg):
    worker = Worker(cfg)
    task = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stopping.set()
        await task


class Receiver:
    """A client server whose behaviour each test scripts through `reply`."""

    def __init__(self):
        self.requests: list[tuple[dict, bytes]] = []
        self.reply = lambda n: web.Response(text="ok")

    async def handle(self, request):
        self.requests.append(
            ({k.lower(): v for k, v in request.headers.items()}, await request.read())
        )
        out = self.reply(len(self.requests))
        return await out if asyncio.iscoroutine(out) else out


@pytest.fixture
async def receiver():
    r = Receiver()
    app = web.Application()
    app.router.add_post("/{tail:.*}", r.handle)
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    r.url = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/hook"
    yield r
    await runner.cleanup()


async def add_endpoint(api, url, merchant="acme", **extra) -> dict:
    r = await api.post("/v1/endpoints", json={"merchant_id": merchant, "url": url, **extra})
    assert r.status_code == 201, r.text
    return r.json()


def event(key="k1", merchant="acme", type="payment.captured", **data) -> dict:
    return {"merchant_id": merchant, "type": type, "idempotency_key": key, "data": data}


async def eventually(check, within=8.0):
    """Poll an async check until it returns something truthy."""
    end = asyncio.get_running_loop().time() + within
    while True:
        value = await check()
        if value:
            return value
        assert asyncio.get_running_loop().time() < end, "condition not met in time"
        await asyncio.sleep(0.02)


async def delivery_in(api, event_id, *statuses) -> dict:
    async def check():
        [d] = (await api.get(f"/v1/events/{event_id}")).json()["deliveries"]
        return d if d["status"] in statuses else None

    return await eventually(check)


async def claim_directly(db, ids, lease_s=30.0):
    return await store.claim(db, ids, lease_s)
