import asyncio

from .conftest import add_endpoint, api_client, event


async def test_api_key_is_required(api):
    for headers in ({"authorization": "Bearer wrong"}, {"authorization": ""}):
        r = await api.post("/v1/events", json=event(), headers=headers)
        assert r.status_code == 401
    assert (await api.get("/healthz", headers={"authorization": ""})).status_code == 200


async def test_same_key_creates_one_event(api, db):
    await add_endpoint(api, "https://example.com/a")
    first = await api.post("/v1/events", json=event(amount=100))
    again = await api.post("/v1/events", json=event(amount=100))
    assert (first.status_code, again.status_code) == (202, 200)
    assert again.json() == first.json() | {"result": "duplicate"}
    assert await db.fetchval("SELECT count(*) FROM deliveries") == 1


async def test_fifty_concurrent_posts_of_one_key_create_one_event(api, db):
    await add_endpoint(api, "https://example.com/a")
    rs = await asyncio.gather(*(api.post("/v1/events", json=event()) for _ in range(50)))
    assert sorted(r.status_code for r in rs) == [200] * 49 + [202]
    assert len({r.json()["id"] for r in rs}) == 1
    assert await db.fetchval("SELECT count(*) FROM deliveries") == 1


async def test_key_reuse_with_different_payload_conflicts(api):
    await api.post("/v1/events", json=event(amount=100))
    assert (await api.post("/v1/events", json=event(amount=999))).status_code == 409
    # Keys are scoped to a merchant.
    r = await api.post("/v1/events", json=event(merchant="other", amount=999))
    assert r.status_code == 202


async def test_batch_handles_repeats_inside_itself(api):
    await api.post("/v1/events", json=event("old", n=1))
    r = await api.post(
        "/v1/events/batch",
        json={"events": [event("a"), event("a"), event("old", n=1), event("old", n=2)]},
    )
    results = r.json()["results"]
    assert [x["result"] for x in results] == ["created", "duplicate", "duplicate", "conflict"]
    assert results[0]["id"] == results[1]["id"]


async def test_overlapping_batches_do_not_deadlock(api, db):
    keys = [f"k{i}" for i in range(100)]
    batches = [{"events": [event(k) for k in (keys if i % 2 else keys[::-1])]} for i in range(20)]
    rs = await asyncio.gather(*(api.post("/v1/events/batch", json=b) for b in batches))
    assert {r.status_code for r in rs} == {202}
    assert await db.fetchval("SELECT count(*) FROM events") == 100


async def test_fan_out_respects_type_filters_merchant_and_status(api):
    await add_endpoint(api, "https://example.com/all")
    await add_endpoint(api, "https://example.com/pay", event_types=["payment.*"])
    await add_endpoint(api, "https://example.com/ref", event_types=["refund.created"])
    await add_endpoint(api, "https://example.com/other", merchant="other")
    off = await add_endpoint(api, "https://example.com/off")
    await api.patch(f"/v1/endpoints/{off['id']}", json={"status": "disabled"})

    async def count(key, type_):
        return (await api.post("/v1/events", json=event(key, type=type_))).json()["deliveries"]

    assert await count("1", "payment.captured") == 2
    assert await count("2", "refund.created") == 2
    assert await count("3", "payments.x") == 1  # "payment.*" must not match "payments."


async def test_secrets_are_shown_once_and_encrypted_at_rest(api, db):
    ep = await add_endpoint(api, "https://example.com/a")
    assert ep["secret"].startswith("whsec_")
    assert "secret" not in (await api.get(f"/v1/endpoints/{ep['id']}")).json()
    assert ep["secret"] not in await db.fetchval("SELECT secret_enc FROM endpoints")


async def test_bad_input(make_cfg):
    async with api_client(make_cfg(allow_private_networks=False, max_payload_bytes=500)) as api:
        r = await api.post(
            "/v1/endpoints", json={"merchant_id": "a", "url": "http://169.254.169.254/"}
        )
        assert r.status_code == 422
        assert (await api.post("/v1/events", json=event(x="y" * 600))).status_code == 413
        nan = '{"merchant_id":"a","type":"t","idempotency_key":"k","data":{"x":NaN}}'
        r = await api.post("/v1/events", content=nan, headers={"content-type": "application/json"})
        assert r.status_code == 422
        assert (await api.post("/v1/dead-letters/replay", json={})).status_code == 422
        for path in ("events/x", "endpoints/x", "deliveries/1"):
            assert (await api.get(f"/v1/{path}")).status_code == 404


async def test_endpoint_lifecycle_and_paging(api):
    ep = await add_endpoint(api, "https://example.com/a")
    for i in range(5):
        await api.post("/v1/events", json=event(f"k{i}"))
    seen, cursor = [], None
    while True:
        params = {"merchant_id": "acme", "limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await api.get("/v1/deliveries", params=params)).json()
        seen += [d["id"] for d in page["items"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert len(seen) == len(set(seen)) == 5
    assert (await api.delete(f"/v1/endpoints/{ep['id']}")).status_code == 204
    assert (await api.get(f"/v1/endpoints/{ep['id']}")).status_code == 404
    assert (await api.get("/v1/endpoints", params={"merchant_id": "acme"})).json() == []


async def test_events_are_accepted_while_redis_is_down(make_cfg):
    async with api_client(make_cfg(redis_url="redis://127.0.0.1:1/0")) as api:
        await add_endpoint(api, "https://example.com/a")
        assert (await api.post("/v1/events", json=event())).status_code == 202
        ready = await api.get("/readyz")
        assert ready.status_code == 200 and ready.json()["redis"] == "down"


async def test_metrics(api):
    await add_endpoint(api, "https://example.com/a")
    await api.post("/v1/events", json=event())
    assert 'relay_deliveries{status="pending"} 1.0' in (await api.get("/metrics")).text
