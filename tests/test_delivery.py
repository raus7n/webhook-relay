import asyncio
import json
from collections import Counter

from aiohttp import web
from redis.asyncio import Redis

from relay import store
from relay.crypto import verify

from .conftest import (
    REDIS,
    add_endpoint,
    api_client,
    claim_directly,
    delivery_in,
    event,
    eventually,
    running_worker,
)


async def send(api, key="k1", **kw) -> str:
    r = await api.post("/v1/events", json=event(key, **kw))
    assert r.status_code == 202, r.text
    return r.json()["id"]


async def test_delivers_signed_event(api, cfg, receiver):
    ep = await add_endpoint(api, receiver.url)
    async with running_worker(cfg):
        event_id = await send(api, amount=4200, note="café")
        d = await delivery_in(api, event_id, "succeeded")
    [(headers, body)] = receiver.requests
    assert headers["webhook-id"] == event_id
    assert verify(ep["secret"], headers, body)
    assert json.loads(body)["data"] == {"amount": 4200, "note": "café"}
    detail = (await api.get(f"/v1/deliveries/{d['id']}")).json()
    assert [a["outcome"] for a in detail["attempts"]] == ["succeeded"]


async def test_retries_send_the_same_body_and_id(api, cfg, receiver):
    await add_endpoint(api, receiver.url)
    receiver.reply = lambda n: web.Response(status=500 if n < 3 else 200)
    async with running_worker(cfg):
        d = await delivery_in(api, await send(api), "succeeded")
    assert d["attempt_count"] == 3
    assert len({(h["webhook-id"], body) for h, body in receiver.requests}) == 1


async def test_dead_letter_then_replay(api, cfg, receiver):
    await add_endpoint(api, receiver.url)
    receiver.reply = lambda n: web.Response(status=500, text="boom")
    async with running_worker(cfg):
        event_id = await send(api)
        d = await delivery_in(api, event_id, "dead")
        assert (d["attempt_count"], d["last_error"]) == (cfg.max_attempts, "HTTP 500")
        assert [x["id"] for x in (await api.get("/v1/dead-letters")).json()["items"]] == [d["id"]]

        receiver.reply = lambda n: web.Response()
        r = await api.post("/v1/dead-letters/replay", json={"delivery_ids": [d["id"]]})
        assert r.json() == {"replayed": [d["id"]]}
        d = await delivery_in(api, event_id, "succeeded")
    detail = (await api.get(f"/v1/deliveries/{d['id']}")).json()
    assert [a["attempt"] for a in detail["attempts"]] == [1, 2, 3, 4, 5]
    assert (await api.get("/v1/dead-letters")).json()["items"] == []


async def test_timeouts_and_refused_connections_are_retried(api, cfg, receiver):
    async def slow():
        await asyncio.sleep(3)
        return web.Response()

    receiver.reply = lambda n: slow() if n == 1 else web.Response()
    await add_endpoint(api, receiver.url)
    await add_endpoint(api, "http://127.0.0.1:1/", merchant="down")
    async with running_worker(cfg):
        slow_id, down_id = await send(api), await send(api, merchant="down")
        d = await delivery_in(api, down_id, "dead")
        assert "Connect" in d["last_error"]
        d = await delivery_in(api, slow_id, "succeeded")
        detail = (await api.get(f"/v1/deliveries/{d['id']}")).json()
        assert detail["attempts"][0]["error"] == "timeout after 1s"


async def test_redirects_are_not_followed(api, cfg, receiver):
    receiver.reply = lambda n: web.Response(status=302, headers={"location": receiver.url})
    await add_endpoint(api, receiver.url)
    async with running_worker(cfg):
        d = await delivery_in(api, await send(api), "dead")
    assert d["last_status_code"] == 302
    assert len(receiver.requests) == cfg.max_attempts


async def test_410_disables_the_endpoint(api, cfg, receiver):
    receiver.reply = lambda n: web.Response(status=410)
    ep = await add_endpoint(api, receiver.url)
    async with running_worker(cfg):
        await delivery_in(api, await send(api), "dead")
        got = (await api.get(f"/v1/endpoints/{ep['id']}")).json()
    assert got["status"] == "disabled" and len(receiver.requests) == 1


async def test_both_secrets_sign_during_rotation(api, cfg, receiver):
    ep = await add_endpoint(api, receiver.url)
    new = (await api.post(f"/v1/endpoints/{ep['id']}/rotate-secret")).json()["secret"]
    async with running_worker(cfg):
        await delivery_in(api, await send(api), "succeeded")
    [(headers, body)] = receiver.requests
    assert verify(ep["secret"], headers, body) and verify(new, headers, body)


async def test_many_workers_send_each_event_once(api, cfg, receiver):
    await add_endpoint(api, receiver.url)
    batch = {"events": [event(f"k{i}") for i in range(300)]}
    async with running_worker(cfg), running_worker(cfg), running_worker(cfg):
        assert (await api.post("/v1/events/batch", json=batch)).status_code == 202
        await eventually(lambda: _done(api, 300))
    counts = Counter(h["webhook-id"] for h, _ in receiver.requests)
    assert len(counts) == 300 and set(counts.values()) == {1}


async def _done(api, n):
    params = {"merchant_id": "acme", "status": "succeeded", "limit": 500}
    return len((await api.get("/v1/deliveries", params=params)).json()["items"]) == n


# -- failure recovery ------------------------------------------------------------------------


async def test_a_delivery_can_be_claimed_only_once(api, db):
    await add_endpoint(api, "http://127.0.0.1:1/")
    await send(api)
    ids = [r["id"] for r in await db.fetch("SELECT id FROM deliveries")]
    claims = await asyncio.gather(*(claim_directly(db, ids) for _ in range(20)))
    assert sum(len(c) for c in claims) == 1


async def test_work_claimed_by_a_dead_worker_is_recovered(api, cfg, db, receiver):
    await add_endpoint(api, receiver.url)
    event_id = await send(api)
    [row] = await db.fetch("SELECT id FROM deliveries")
    # Claimed by a worker that then vanishes without a trace.
    assert len(await claim_directly(db, [row["id"]], lease_s=0.5)) == 1
    async with running_worker(cfg):
        d = await delivery_in(api, event_id, "succeeded")
    detail = (await api.get(f"/v1/deliveries/{d['id']}")).json()
    assert [a["outcome"] for a in detail["attempts"]] == ["worker_lost", "succeeded"]


async def test_deliveries_survive_losing_all_of_redis(api, make_cfg, receiver):
    cfg = make_cfg(requeue_after_s=0.3)
    async with api_client(cfg) as api:
        await add_endpoint(api, receiver.url)
        event_id = await send(api)
        async with Redis.from_url(REDIS) as redis:
            await redis.flushdb()
        async with running_worker(cfg):
            await delivery_in(api, event_id, "succeeded")


async def test_late_failure_from_a_lost_worker_is_ignored_but_success_counts(api, cfg, db):
    await add_endpoint(api, "http://127.0.0.1:1/")
    await send(api)
    [row] = await db.fetch("SELECT id, endpoint_id FROM deliveries")
    [old] = await claim_directly(db, [row["id"]], lease_s=0)
    await store.sweep(db, cfg)
    [new] = await claim_directly(db, [row["id"]])
    assert (old.attempt, new.attempt) == (1, 2)

    def result(claim, outcome):
        return store.Result(claim.id, claim.attempt, claim.endpoint_id, outcome)

    assert await store.finish(db, [result(old, "dead")]) == set()
    assert await db.fetchval("SELECT status FROM deliveries") == "in_flight"
    # The client did receive it, so nobody should send it again.
    assert await store.finish(db, [result(old, "succeeded")]) == {row["id"]}
    assert await store.finish(db, [result(new, "retry")]) == set()
    assert await db.fetchval("SELECT status FROM deliveries") == "succeeded"


async def test_a_delivery_that_keeps_killing_workers_is_dead_lettered(api, cfg, db):
    await add_endpoint(api, "http://127.0.0.1:1/")
    event_id = await send(api)
    [row] = await db.fetch("SELECT id FROM deliveries")
    for _ in range(cfg.max_attempts):
        assert len(await claim_directly(db, [row["id"]], lease_s=0)) == 1
        await store.sweep(db, cfg)
    d = await delivery_in(api, event_id, "dead")
    assert d["last_error"] == "worker lost during attempt"


async def test_undeliverable_for_too_long_is_dead_lettered(make_cfg, db):
    cfg = make_cfg(max_age_s=0.01, requeue_after_s=0.01)
    async with api_client(cfg) as api:
        await add_endpoint(api, "http://127.0.0.1:1/")
        event_id = await send(api)
        await asyncio.sleep(0.05)
        await store.sweep(db, cfg)
        d = await delivery_in(api, event_id, "dead")
    assert d["last_error"].startswith("expired")


async def test_graceful_stop_finishes_requests_in_progress(api, cfg, receiver):
    async def slow():
        await asyncio.sleep(0.4)
        return web.Response()

    receiver.reply = lambda n: slow()
    await add_endpoint(api, receiver.url)
    async with running_worker(cfg):
        event_id = await send(api)

        async def started():
            return receiver.requests

        await eventually(started)
    assert (await delivery_in(api, event_id, "succeeded"))["attempt_count"] == 1


async def test_internal_errors_are_reported_as_such_and_retried(make_cfg, receiver):
    from cryptography.fernet import Fernet

    cfg = make_cfg(max_attempts=50)
    async with api_client(cfg) as api:
        await add_endpoint(api, receiver.url)
        event_id = await send(api)
        # A worker deployed with the wrong key cannot sign, so it must not send either.
        wrong = make_cfg(max_attempts=50, encryption_keys=Fernet.generate_key().decode())
        async with running_worker(wrong):

            async def failed():
                [d] = (await api.get(f"/v1/events/{event_id}")).json()["deliveries"]
                return d["last_error"]

            assert "InvalidToken" in await eventually(failed)
        assert receiver.requests == []
        async with running_worker(cfg):
            await delivery_in(api, event_id, "succeeded")


async def test_retry_after_is_honoured(make_cfg, db, receiver):
    cfg = make_cfg(backoff_cap_s=100)
    receiver.reply = lambda n: web.Response(status=429, headers={"retry-after": "60"})
    async with api_client(cfg) as api:
        await add_endpoint(api, receiver.url)
        await send(api)
        async with running_worker(cfg):

            async def wait_s():
                return await db.fetchval(
                    "SELECT extract(epoch FROM next_attempt_at - now())::float8 "
                    "FROM deliveries WHERE last_status_code = 429"
                )

            assert 50 < await eventually(wait_s) <= 60


# -- isolation between clients ---------------------------------------------------------------


async def test_circuit_breaker_stops_hammering_and_closes_again(make_cfg, receiver):
    cfg = make_cfg(
        breaker_threshold=5, breaker_cooldown_s=0.5, endpoint_concurrency=5, max_attempts=50
    )
    async with api_client(cfg) as api:
        await add_endpoint(api, receiver.url)
        receiver.reply = lambda n: web.Response(status=503)
        batch = {"events": [event(f"k{i}") for i in range(100)]}
        await api.post("/v1/events/batch", json=batch)
        async with running_worker(cfg):
            await asyncio.sleep(1.5)
            # Without the breaker this would be hundreds: 100 due events, retried every 0.2 s.
            assert 5 <= len(receiver.requests) <= 25
            receiver.reply = lambda n: web.Response()
            await eventually(lambda: _done(api, 100))


async def test_a_slow_client_does_not_delay_others(make_cfg, receiver):
    cfg = make_cfg(worker_concurrency=20, endpoint_concurrency=5, request_timeout_s=1)

    async def slow(request):
        await asyncio.sleep(0.9)
        return web.Response()

    slow_app = web.Application()
    slow_app.router.add_post("/", slow)
    runner = web.AppRunner(slow_app, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    async with api_client(cfg) as api:
        await add_endpoint(api, f"http://127.0.0.1:{port}/", merchant="slow")
        await add_endpoint(api, receiver.url)
        batch = {"events": [event(f"s{i}", merchant="slow") for i in range(200)]}
        await api.post("/v1/events/batch", json=batch)
        async with running_worker(cfg):
            await asyncio.sleep(0.3)
            loop = asyncio.get_running_loop()
            t = loop.time()
            await delivery_in(api, await send(api), "succeeded")
            assert loop.time() - t < 0.5
    await runner.cleanup()


async def test_purge_keeps_dead_letters(api, cfg, db, receiver):
    await add_endpoint(api, receiver.url)
    await add_endpoint(api, "http://127.0.0.1:1/", merchant="down")
    async with running_worker(cfg):
        ok, dead = await send(api), await send(api, merchant="down")
        await delivery_in(api, ok, "succeeded")
        await delivery_in(api, dead, "dead")
    assert await store.purge(db, days=0) == 1
    assert await db.fetchval("SELECT id FROM events") == dead
