"""Throughput and latency. Load generator, API, workers, receiver, Postgres and Redis all share
one machine, so these numbers are a floor for this hardware rather than a ceiling.
"""

import argparse
import asyncio
import statistics
import time

import uvloop

from .harness import Stack, machine, payload, save

MERCHANTS = [f"m{i}" for i in range(10)]


def body(i: int, phase: str) -> dict:
    return {
        "merchant_id": MERCHANTS[i % len(MERCHANTS)],
        "type": "payment.captured",
        "idempotency_key": f"{phase}_{i}",
        "data": payload(i),
    }


async def ingest(stack: Stack, seconds: float, clients: int, batch: int) -> dict:
    """Closed loop: each client sends its next request as soon as the last one is answered."""
    counter, sent, times = iter(range(10**9)), 0, []
    start = time.perf_counter()

    async def client():
        nonlocal sent
        while time.perf_counter() - start < seconds:
            phase = f"b{batch}"
            if batch == 1:
                url, data = "/v1/events", body(next(counter), phase)
            else:
                events = [body(next(counter), phase) for _ in range(batch)]
                url, data = "/v1/events/batch", {"events": events}
            t = time.perf_counter()
            async with stack.http.post(stack.api + url, json=data) as r:
                assert r.status == 202, await r.text()
                await r.read()
            times.append((time.perf_counter() - t) * 1000)
            sent += batch

    await asyncio.gather(*(client() for _ in range(clients)))
    elapsed = time.perf_counter() - start
    q = statistics.quantiles(times, n=100)
    return {
        "events": sent,
        "events_per_second": round(sent / elapsed),
        "request_p50_ms": round(q[49], 1),
        "request_p99_ms": round(q[98], 1),
    }


async def steady(stack: Stack, rate: int, seconds: float) -> dict:
    """Open loop at a fixed rate, workers running: accept -> delivered and result saved."""
    first = await stack.db.fetchval("SELECT coalesce(max(id), 0) FROM deliveries")

    async def one(i):
        async with stack.http.post(f"{stack.api}/v1/events", json=body(i, "steady")) as r:
            assert r.status == 202

    start, tasks = time.monotonic(), []
    for i in range(int(rate * seconds)):
        await asyncio.sleep(max(0, start + i / rate - time.monotonic()))
        tasks.append(asyncio.create_task(one(i)))
    await asyncio.gather(*tasks)
    while await stack.unfinished():
        await asyncio.sleep(0.1)
    row = await stack.db.fetchrow(
        """SELECT count(*) AS n, percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
               ORDER BY extract(epoch FROM d.finished_at - e.created_at) * 1000) AS p
           FROM deliveries d JOIN events e ON e.id = d.event_id
           WHERE d.id > $1 AND d.status = 'succeeded'""",
        first,
    )
    p50, p95, p99 = (round(x, 1) for x in row["p"])
    return {"rate": rate, "events": row["n"], "p50_ms": p50, "p95_ms": p95, "p99_ms": p99}


async def main(args) -> None:
    # A long requeue time, because here a deep backlog is intended and Redis is never lost.
    async with Stack("bench", slot=3, requeue_after_s=600, db_pool_size=20) as stack:
        stack.start_api(args.api_processes)
        stack.start_receiver()
        await stack.wait_up(f"{stack.api}/readyz")
        await stack.wait_up(f"{stack.receiver}/_count")
        await stack.add_endpoints(MERCHANTS)

        result = {"machine": await machine(stack.db)}
        result["ingest_single"] = await ingest(stack, args.seconds, clients=64, batch=1)
        result["ingest_batch_of_100"] = await ingest(stack, args.seconds / 2, clients=8, batch=100)

        backlog = await stack.unfinished()
        workers = [stack.start_worker() for _ in range(args.workers)]
        # Timed twice: here from the receiver's own count, below from the relay's timestamps.
        seen, started = 0, None
        while seen < backlog:
            async with stack.http.get(f"{stack.receiver}/_count") as r:
                seen = int(await r.text())
            if started is None and seen:
                started, seen_at_start = time.perf_counter(), seen
            await asyncio.sleep(0.05)
        receiver_rate = (seen - seen_at_start) / (time.perf_counter() - started)
        while await stack.unfinished():
            await asyncio.sleep(0.25)
        row = await stack.db.fetchrow(
            "SELECT count(*) AS n, count(*) FILTER (WHERE attempt_count = 1) AS once, "
            "extract(epoch FROM max(finished_at) - min(finished_at))::float8 AS s "
            "FROM deliveries WHERE status = 'succeeded'"
        )
        assert row["n"] == backlog
        tally = (await stack.receiver_report())["tally"]
        result["delivery"] = {
            "workers": len(workers),
            "events": row["n"],
            "events_per_second": round(row["n"] / row["s"]),
            "events_per_second_measured_by_receiver": round(receiver_rate),
            "delivered_on_first_attempt": row["once"],
            "http_requests_seen_by_receiver": tally["requests"],
            "bad_signatures": tally.get("bad_signature", 0),
        }
        result["end_to_end_latency"] = await steady(stack, args.rate, args.seconds)
        save("bench", result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=float, default=10, help="length of each phase")
    parser.add_argument("--rate", type=int, default=500, help="events/s in the latency phase")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--api-processes", type=int, default=2)
    uvloop.run(main(parser.parse_args()))
