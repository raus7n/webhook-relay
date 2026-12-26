import argparse
import asyncio

from cryptography.fernet import Fernet

from .config import get_settings
from .db import create_pool, migrate
from .logs import setup_logging


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m relay")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate", help="apply database migrations")
    api = sub.add_parser("api", help="run the HTTP API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    api.add_argument("--processes", type=int, default=1)
    sub.add_parser("worker", help="run a delivery worker")
    purge = sub.add_parser("purge", help="delete old, fully delivered events")
    purge.add_argument("--days", type=float, default=30)
    sub.add_parser("generate-key", help="print a new RELAY_ENCRYPTION_KEYS value")
    args = parser.parse_args()

    if args.cmd == "generate-key":
        print(Fernet.generate_key().decode())
        return

    cfg = get_settings()
    setup_logging(cfg.log_level)
    if args.cmd == "migrate":
        print("applied:", asyncio.run(migrate(cfg.database_url)) or "nothing to do")
    elif args.cmd == "api":
        import uvicorn

        uvicorn.run(
            "relay.api:create_app",
            factory=True,
            host=args.host,
            port=args.port,
            workers=args.processes,
            access_log=False,
            log_config=None,
        )
    elif args.cmd == "worker":
        import uvloop

        from .worker import run_worker

        uvloop.run(run_worker(cfg))
    elif args.cmd == "purge":
        print("deleted events:", asyncio.run(_purge(cfg, args.days)))


async def _purge(cfg, days: float) -> int:
    from .store import purge

    db = await create_pool(cfg.database_url, 1)
    try:
        return await purge(db, days)
    finally:
        await db.close()
