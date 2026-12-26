"""Delivery worker. Run as many copies as you like; kill any of them at any time."""

import asyncio
import logging
import random
import signal
import time
from collections import Counter

import aiohttp
from prometheus_client import start_http_server
from redis.asyncio import Redis

from . import metrics, store
from .backoff import parse_retry_after, retry_delay
from .config import Settings
from .crypto import SecretBox, signed_headers
from .db import create_pool
from .queue import Queue
from .store import Claim, Result
from .urlguard import SafeResolver, UnsafeURL, check_url

log = logging.getLogger("relay.worker")
SNIPPET_BYTES = 1024


def make_queue(redis: Redis, cfg: Settings) -> Queue:
    return Queue(
        redis,
        threshold=cfg.breaker_threshold,
        cooldown_s=cfg.breaker_cooldown_s,
        probe_s=cfg.request_timeout_s + 5,
    )


class Worker:
    def __init__(self, cfg: Settings):
        self.cfg = cfg
        self.box = SecretBox(cfg.encryption_keys)
        self.stopping = asyncio.Event()
        self.tasks: set[asyncio.Task] = set()
        self.per_endpoint: Counter[str] = Counter()
        self.results: asyncio.Queue[tuple[Result, asyncio.Future]] = asyncio.Queue()

    async def run(self) -> None:
        cfg = self.cfg
        self.db = await create_pool(cfg.database_url, cfg.db_pool_size)
        redis = Redis.from_url(cfg.redis_url, socket_timeout=5, socket_connect_timeout=5)
        self.queue = make_queue(redis, cfg)
        self.http = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=0, resolver=SafeResolver(cfg.allow_private_networks), ttl_dns_cache=30
            ),
            timeout=aiohttp.ClientTimeout(total=cfg.request_timeout_s),
            cookie_jar=aiohttp.DummyCookieJar(),
            auto_decompress=False,
        )
        flushers = [asyncio.create_task(self._flush_loop()) for _ in range(2)]
        sweeper = asyncio.create_task(self._sweep_loop()) if cfg.sweeper_enabled else None
        log.info("worker started", extra={"concurrency": cfg.worker_concurrency})
        try:
            await self._dispatch_loop()
            # Graceful stop: take nothing new, let requests in progress finish and be saved.
            log.info("worker draining", extra={"in_flight": len(self.tasks)})
            if self.tasks:
                await asyncio.wait(self.tasks, timeout=cfg.request_timeout_s + 5)
        finally:
            for task in [*flushers, sweeper, *self.tasks]:
                if task:
                    task.cancel()
            await self.http.close()
            await redis.aclose()
            await self.db.close()
        log.info("worker stopped")

    # -- take work ---------------------------------------------------------------------------

    async def _dispatch_loop(self) -> None:
        cfg = self.cfg
        while not self.stopping.is_set():
            free = cfg.worker_concurrency - len(self.tasks)
            if free <= 0:
                await asyncio.sleep(0.002)
                continue
            try:
                # Ids popped here but lost to a crash are pushed again by the sweeper.
                ids = await self.queue.pop(free, cfg.endpoint_concurrency, self.per_endpoint)
                claims = await store.claim(self.db, ids, cfg.lease_s) if ids else []
            except Exception as exc:
                log.warning("cannot take work, retrying", extra={"error": repr(exc)})
                await asyncio.sleep(1)
                continue
            for c in claims:
                self.per_endpoint[c.endpoint_id] += 1
                task = asyncio.create_task(self._handle(c))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.discard)
            metrics.IN_FLIGHT.set(len(self.tasks))
            # The short pause lets claims batch up under load; idle workers poll at 20 Hz.
            await asyncio.sleep(0.005 if ids else 0.05)

    # -- deliver -----------------------------------------------------------------------------

    async def _handle(self, c: Claim) -> None:
        try:
            try:
                result = await self._attempt(c)
            except Exception as exc:
                # Our fault, not the client's (say, a wrong encryption key). Retry on the usual
                # schedule under the real error, which leaves time to fix the cause.
                log.exception("internal error", extra={"delivery_id": c.id})
                result = self._failure(c, error=f"internal error: {exc!r}"[:500])
            saved = asyncio.get_running_loop().create_future()
            self.results.put_nowait((result, saved))
            await saved  # hold the slot until the result is durable, for backpressure
        finally:
            self.per_endpoint[c.endpoint_id] -= 1
            if not self.per_endpoint[c.endpoint_id]:
                del self.per_endpoint[c.endpoint_id]

    async def _attempt(self, c: Claim) -> Result:
        cfg = self.cfg
        if c.endpoint_status != "enabled":
            return self._result(c, "dead", error=f"endpoint {c.endpoint_status}")

        body = c.body.encode()
        keys = [self.box.decrypt(s) for s in (c.secret_enc, c.previous_secret_enc) if s]
        headers = {
            "content-type": "application/json",
            "user-agent": "webhook-relay/1.0",
            "webhook-attempt": str(c.attempt),
            **signed_headers(keys, c.event_id, body),
        }
        started = time.perf_counter()
        code = snippet = retry_after = None
        try:
            check_url(c.url, allow_http=cfg.allow_http, allow_private=cfg.allow_private_networks)
            async with self.http.post(
                c.url, data=body, headers=headers, allow_redirects=False
            ) as resp:
                raw = await resp.content.read(SNIPPET_BYTES)
                code = resp.status
                snippet = raw.decode("utf-8", "replace").replace("\x00", "") or None
                retry_after = parse_retry_after(resp.headers.get("retry-after"))
            error = None if 200 <= code < 300 else f"HTTP {code}"
        except UnsafeURL as exc:
            return self._result(c, "dead", error=f"unsafe URL: {exc}")
        except TimeoutError:
            error = f"timeout after {cfg.request_timeout_s:g}s"
        except (aiohttp.ClientError, OSError) as exc:
            error = f"{type(exc).__name__}: {exc}"[:500].replace("\x00", "")
        elapsed = time.perf_counter() - started
        metrics.ATTEMPT_SECONDS.observe(elapsed)

        info = {
            "status_code": code,
            "error": error,
            "snippet": snippet,
            "duration_ms": round(elapsed * 1000),
            # A 4xx rejects this event but shows the server is up; it must not trip the breaker.
            "breaker": "fail" if code is None or code >= 500 or code in (408, 429) else "ok",
        }
        if error is None:
            return self._result(c, "succeeded", **info)
        if code == 410:
            return self._result(c, "dead", gone=True, **info)
        return self._failure(c, retry_after, **info)

    def _failure(self, c: Claim, retry_after: float | None = None, **info) -> Result:
        """Retry later, or dead-letter if that was the last attempt."""
        cfg = self.cfg
        if c.attempt >= c.max_attempts:
            return self._result(c, "dead", **info)
        delay = retry_delay(c.attempt, cfg.backoff_base_s, cfg.backoff_cap_s)
        if retry_after is not None:
            delay = min(max(delay, retry_after), cfg.backoff_cap_s)
        return self._result(c, "retry", delay_s=delay, **info)

    @staticmethod
    def _result(c: Claim, outcome: str, **info) -> Result:
        return Result(c.id, c.attempt, c.endpoint_id, outcome, **info)

    # -- save results --------------------------------------------------------------------------

    async def _flush_loop(self) -> None:
        """Whatever finished while the last write was running is saved together in the next."""
        while True:
            batch = [await self.results.get()]
            while len(batch) < 500 and not self.results.empty():
                batch.append(self.results.get_nowait())
            results = [r for r, _ in batch]
            while True:
                try:
                    applied = await store.finish(self.db, results)
                    break
                except Exception as exc:
                    log.warning("cannot save results, retrying", extra={"error": repr(exc)})
                    await asyncio.sleep(0.5)
            for r, saved in batch:
                if not saved.done():
                    saved.set_result(None)
                metrics.ATTEMPTS.labels(r.outcome).inc()
                if r.delivery_id not in applied:
                    metrics.FENCED.inc()
                elif r.outcome == "dead":
                    log.warning(
                        "delivery dead-lettered",
                        extra={
                            "delivery_id": r.delivery_id,
                            "endpoint_id": r.endpoint_id,
                            "error": r.error,
                        },
                    )
            try:
                await self.queue.report(
                    {r.endpoint_id for r in results if r.breaker == "ok"},
                    Counter(r.endpoint_id for r in results if r.breaker == "fail"),
                )
            except Exception as exc:
                log.warning("breaker update failed", extra={"error": repr(exc)})

    # -- recover -------------------------------------------------------------------------------

    async def _sweep_loop(self) -> None:
        cfg = self.cfg
        while True:
            full = False
            try:
                rows = await store.sweep(self.db, cfg)
                full = len(rows) == cfg.sweep_batch
                lost = sum(r["was"] == "in_flight" for r in rows)
                if lost:
                    metrics.RECOVERED.inc(lost)
                    log.warning("recovered deliveries from a lost worker", extra={"count": lost})
                await self.queue.push(
                    (r["id"], r["endpoint_id"], r["due"]) for r in rows if r["status"] == "pending"
                )
            except Exception as exc:
                log.warning("sweep failed", extra={"error": repr(exc)})
            await asyncio.sleep(0 if full else cfg.sweep_interval_s * random.uniform(0.7, 1.3))


async def run_worker(cfg: Settings) -> None:
    worker = Worker(cfg)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, worker.stopping.set)
    if cfg.metrics_port:
        start_http_server(cfg.metrics_port)
    await worker.run()
