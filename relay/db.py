import logging
from pathlib import Path

import asyncpg

log = logging.getLogger("relay.db")
MIGRATIONS = Path(__file__).parent / "migrations"
_MIGRATION_LOCK = 7_203_114


async def create_pool(url: str, size: int) -> asyncpg.Pool:
    return await asyncpg.create_pool(url, min_size=1, max_size=size, command_timeout=30)


async def migrate(url: str) -> list[str]:
    """Apply pending SQL migrations. Safe to run from several processes at once."""
    conn = await asyncpg.connect(url)
    applied = []
    try:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", _MIGRATION_LOCK)
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations "
                "(name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
            )
            done = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
            for path in sorted(MIGRATIONS.glob("*.sql")):
                if path.name in done:
                    continue
                await conn.execute(path.read_text())
                await conn.execute("INSERT INTO schema_migrations (name) VALUES ($1)", path.name)
                applied.append(path.name)
                log.info("migration applied", extra={"migration": path.name})
    finally:
        await conn.close()
    return applied
