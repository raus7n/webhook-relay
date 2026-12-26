"""Runs the real service as separate OS processes against real Postgres and Redis."""

import asyncio
import contextlib
import json
import os
import platform
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

import aiohttp
import asyncpg
from cryptography.fernet import Fernet
from redis.asyncio import Redis

from relay.db import migrate

PG_ADMIN = os.environ.get(
    "PROOF_DATABASE_ADMIN_URL", "postgresql://postgres@127.0.0.1:55432/postgres"
)
REDIS_HOST = os.environ.get("PROOF_REDIS_HOST", "redis://127.0.0.1:56379")
RESULTS = Path(__file__).parent.parent / "docs" / "results"
KEY = "proof-key"


class Stack:
    """Own database, own Redis db and own ports, so different proofs can run side by side."""

    def __init__(self, name: str, slot: int, **relay_env):
        self.name = f"proof_{name}"
        self.api_port, self.receiver_port = 18000 + slot * 10, 18001 + slot * 10
        self.api = f"http://127.0.0.1:{self.api_port}"
        self.receiver = f"http://127.0.0.1:{self.receiver_port}"
        self.redis_url = f"{REDIS_HOST}/{slot}"
        self.db_url = PG_ADMIN.rsplit("/", 1)[0] + "/" + self.name
        self.logs = Path(tempfile.mkdtemp(prefix=f"{self.name}_"))
        self.procs: set[subprocess.Popen] = set()
        self.env = os.environ | {
            "RELAY_DATABASE_URL": self.db_url,
            "RELAY_REDIS_URL": self.redis_url,
            "RELAY_API_KEYS": KEY,
            "RELAY_ENCRYPTION_KEYS": Fernet.generate_key().decode(),
            "RELAY_ALLOW_HTTP": "true",
            "RELAY_ALLOW_PRIVATE_NETWORKS": "true",
            **{f"RELAY_{k.upper()}": str(v) for k, v in relay_env.items()},
        }

    async def __aenter__(self):
        admin = await asyncpg.connect(PG_ADMIN)
        await admin.execute(f"DROP DATABASE IF EXISTS {self.name} WITH (FORCE)")
        await admin.execute(f"CREATE DATABASE {self.name}")
        await admin.close()
        await migrate(self.db_url)
        self.db = await asyncpg.create_pool(self.db_url, min_size=1, max_size=4)
        self.redis = Redis.from_url(self.redis_url)
        await self.redis.flushdb()
        self.http = aiohttp.ClientSession(
            headers={"authorization": f"Bearer {KEY}"},
            connector=aiohttp.TCPConnector(limit=0),
            timeout=aiohttp.ClientTimeout(total=10),
        )
        return self

    async def __aexit__(self, *exc):
        for p in list(self.procs):
            self.kill9(p)
        await self.http.close()
        await self.redis.aclose()
        await self.db.close()
        admin = await asyncpg.connect(PG_ADMIN)
        await admin.execute(f"DROP DATABASE IF EXISTS {self.name} WITH (FORCE)")
        await admin.close()

    def _spawn(self, log: str, *args: str, **env) -> subprocess.Popen:
        with open(self.logs / f"{log}.log", "ab") as out:
            # Own process group, so a kill also takes any child processes with it.
            p = subprocess.Popen(
                [sys.executable, "-m", *args],
                env=self.env | env,
                stdout=out,
                stderr=out,
                start_new_session=True,
            )
        self.procs.add(p)
        return p

    def start_worker(self) -> subprocess.Popen:
        return self._spawn("worker", "relay", "worker")

    def start_api(self, processes: int = 1) -> subprocess.Popen:
        return self._spawn(
            "api", "relay", "api", "--port", str(self.api_port), "--processes", str(processes)
        )

    def start_receiver(self, error_rate: float = 0, latency_s: float = 0) -> subprocess.Popen:
        return self._spawn(
            "receiver", "uvicorn", "proof.receiver:app", "--port", str(self.receiver_port),
            "--no-access-log", "--log-level", "warning",
            RECEIVER_ERROR_RATE=str(error_rate), RECEIVER_LATENCY_S=str(latency_s),
        )  # fmt: skip

    def kill9(self, p: subprocess.Popen) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(p.pid, signal.SIGKILL)
        p.wait()
        self.procs.discard(p)

    async def wait_up(self, url: str, seconds: float = 20) -> None:
        for _ in range(int(seconds / 0.1)):
            try:
                async with self.http.get(url) as r:
                    if r.status == 200:
                        return
            except aiohttp.ClientError:
                pass
            await asyncio.sleep(0.1)
        raise RuntimeError(f"{url} did not come up, see {self.logs}")

    async def add_endpoints(self, merchants: list[str]) -> None:
        secrets = {}
        for m in merchants:
            body = {"merchant_id": m, "url": f"{self.receiver}/{m}"}
            async with self.http.post(f"{self.api}/v1/endpoints", json=body) as r:
                r.raise_for_status()
                secrets[f"/{m}"] = (await r.json())["secret"]
        async with self.http.post(f"{self.receiver}/_secrets", json=secrets) as r:
            r.raise_for_status()

    async def receiver_report(self) -> dict:
        async with self.http.get(f"{self.receiver}/_report") as r:
            return json.loads(await r.read())

    async def unfinished(self) -> int:
        return await self.db.fetchval(
            "SELECT count(*) FROM deliveries WHERE status IN ('pending', 'in_flight')"
        )


def payload(i: int) -> dict:
    return {
        "payment_id": f"pay_{i:010d}",
        "amount": 100 + i % 100_000,
        "currency": "EUR",
        "status": "captured",
        "customer": {"id": f"cus_{i % 5000}", "email": "customer@example.com"},
        "metadata": {"order_id": f"order_{i}", "channel": "web"},
    }


async def machine(db) -> dict:
    cpu = platform.processor() or platform.machine()
    try:
        info = Path("/proc/cpuinfo").read_text()  # noqa: ASYNC240
        cpu = next(x.split(": ")[1] for x in info.splitlines() if x.startswith("model name"))
    except (OSError, StopIteration):
        pass
    return {
        "cpu": cpu,
        "cores": os.cpu_count(),
        "python": platform.python_version(),
        "postgres": await db.fetchval("SHOW server_version"),
        "fsync": await db.fetchval("SHOW fsync"),
        "synchronous_commit": await db.fetchval("SHOW synchronous_commit"),
    }


def save(name: str, result: dict) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
