"""Proof: kill -9 workers (and the API) under load, wipe Redis, and lose nothing.

python -m proof.chaos                 the proof; exits 1 if any event is lost
python -m proof.chaos --no-recovery   control: same kills with the sweeper switched off.
                                      It must lose events, or the proof proves nothing.
"""

import argparse
import asyncio
import random
import sys
import time

import aiohttp

from .harness import Stack, machine, payload, save

MERCHANTS = [f"m{i}" for i in range(5)]
WORKERS = 3


class Producer:
    """The payment system: retries each event with the same key until it is accepted."""

    def __init__(self, stack: Stack, rate: int):
        self.stack, self.rate = stack, rate
        self.accepted: dict[str, tuple[str, str]] = {}  # key -> (event id, merchant)
        self.repeat_posts = self.failed_posts = self.mismatched_ids = 0

    async def send(self, i: int) -> None:
        merchant, key = MERCHANTS[i % len(MERCHANTS)], f"pay_{i}:captured"
        body = {
            "merchant_id": merchant,
            "type": "payment.captured",
            "idempotency_key": key,
            "data": payload(i),
        }
        copies = 2 if i % 20 == 0 else 1  # also repeat 5% on purpose
        self.repeat_posts += copies - 1
        for _ in range(copies):
            while True:
                try:
                    async with self.stack.http.post(f"{self.stack.api}/v1/events", json=body) as r:
                        if r.status in (200, 202):
                            event_id = (await r.json())["id"]
                            break
                except (aiohttp.ClientError, TimeoutError):
                    pass
                self.failed_posts += 1
                await asyncio.sleep(0.2)
            known = self.accepted.setdefault(key, (event_id, merchant))
            self.mismatched_ids += known[0] != event_id

    async def run(self, seconds: float) -> None:
        start = time.monotonic()
        tasks = []
        for i in range(int(self.rate * seconds)):
            await asyncio.sleep(max(0, start + i / self.rate - time.monotonic()))
            tasks.append(asyncio.create_task(self.send(i)))
        await asyncio.gather(*tasks)


async def main(args) -> bool:
    control = args.no_recovery
    async with Stack(
        "chaos_control" if control else "chaos",
        slot=2 if control else 1,
        sweeper_enabled=not control,
        request_timeout_s=2,
        lease_s=7,
        requeue_after_s=5,
        backoff_base_s=0.5,
        backoff_cap_s=5,
        max_attempts=20,
    ) as stack:
        api = stack.start_api()
        # In the control, kills are the only fault, so any loss is caused by them alone.
        stack.start_receiver(error_rate=0 if control else 0.1, latency_s=0.05)
        await stack.wait_up(f"{stack.api}/readyz")
        await stack.wait_up(f"{stack.receiver}/_count")
        await stack.add_endpoints(MERCHANTS)
        workers = [stack.start_worker() for _ in range(WORKERS)]
        await asyncio.sleep(2)

        producer = Producer(stack, args.rate)
        load = asyncio.create_task(producer.run(args.seconds))
        kills = {"worker": 0, "api": 0, "redis_wipes": 0}
        step = 0
        while not load.done():
            await asyncio.sleep(1.5)
            step += 1
            n = random.randrange(WORKERS)
            stack.kill9(workers[n])
            kills["worker"] += 1
            if not control and step % 4 == 0:
                stack.kill9(api)
                kills["api"] += 1
                api = stack.start_api()
            if not control and step % 5 == 0:
                await stack.redis.flushdb()
                kills["redis_wipes"] += 1
            await asyncio.sleep(0.5)
            workers[n] = stack.start_worker()
        await load

        # Let it finish. Give up once nothing has moved for longer than lease + requeue time.
        left, idle_since = await stack.unfinished(), time.monotonic()
        while left and time.monotonic() - idle_since < 15:
            await asyncio.sleep(0.5)
            now_left = await stack.unfinished()
            if now_left != left:
                left, idle_since = now_left, time.monotonic()

        # Compare what the producer was promised with what the receiver really processed.
        report = await stack.receiver_report()
        got, tally = report["acknowledged"], report["tally"]
        promised = {f"/{m}|{event_id}" for event_id, m in producer.accepted.values()}
        lost = promised - got.keys()
        recovered = await stack.db.fetchval(
            "SELECT count(*) FROM delivery_attempts WHERE outcome = 'worker_lost'"
        )
        dead = await stack.db.fetchval("SELECT count(*) FROM deliveries WHERE status = 'dead'")
        result = {
            "recovery_enabled": not control,
            "events_accepted": len(promised),
            "events_lost": len(lost),
            "events_never_accepted_but_delivered": len(got.keys() - promised),
            "kill_9": kills,
            "in_flight_when_worker_died_and_recovered": recovered,
            "deliberate_repeat_posts": producer.repeat_posts,
            "failed_posts_retried_by_producer": producer.failed_posts,
            "keys_that_got_two_event_ids": producer.mismatched_ids,
            "receiver": {
                "http_requests": tally["requests"],
                "errors_injected": tally.get("errors_injected", 0),
                "bad_signatures": tally.get("bad_signature", 0),
                "events_processed": tally["processed"],
                "repeats_dropped_by_webhook_id": tally.get("repeats_deduplicated", 0),
            },
            "dead_letters": dead,
            "machine": await machine(stack.db),
        }
        save("chaos_control" if control else "chaos", result)
        if control:
            print(f"\ncontrol: {len(lost)} events lost without recovery (expected more than 0)")
            return len(lost) > 0
        ok = (
            not lost
            and recovered > 0  # the kills must really have interrupted deliveries
            and dead == 0
            and producer.mismatched_ids == 0
            and tally.get("bad_signature", 0) == 0
            and tally["processed"] == len(promised)
        )
        print(f"\n{'PASS' if ok else 'FAIL'}: {len(lost)} of {len(promised)} events lost")
        return ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--rate", type=int, default=300, help="events per second")
    parser.add_argument("--no-recovery", action="store_true")
    sys.exit(0 if asyncio.run(main(parser.parse_args())) else 1)
