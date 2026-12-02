"""PostgreSQL access: pool with reconnect/retry, versioned non-destructive migrations."""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg

log = logging.getLogger(__name__)
RETRYABLE = (asyncpg.InterfaceError, asyncpg.PostgresConnectionError, ConnectionError, OSError,
             asyncpg.CannotConnectNowError)

# Migrations only ever ADD. Nothing here drops or truncates data.
SCHEMA_V1 = """
CREATE TABLE IF NOT EXISTS websites (
    id BIGSERIAL PRIMARY KEY,
    base_url TEXT NOT NULL UNIQUE,
    host TEXT NOT NULL,
    max_depth INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_scan_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS pages (
    id BIGSERIAL PRIMARY KEY,
    website_id BIGINT NOT NULL REFERENCES websites(id) ON DELETE CASCADE,
    url TEXT NOT NULL,
    depth INT NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'done',
    http_status INT,
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_checked TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (website_id, url)
);
CREATE INDEX IF NOT EXISTS pages_site_state_idx ON pages (website_id, state);
CREATE TABLE IF NOT EXISTS video_sources (
    id BIGSERIAL PRIMARY KEY,
    website_id BIGINT NOT NULL REFERENCES websites(id) ON DELETE CASCADE,
    page_url TEXT NOT NULL,
    video_url TEXT NOT NULL,
    source_key TEXT NOT NULL,
    cdn_domain TEXT NOT NULL,
    video_type TEXT NOT NULL,
    format TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    next_try TIMESTAMPTZ,
    tg_message_id BIGINT,
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_verified TIMESTAMPTZ,
    archived_at TIMESTAMPTZ,
    UNIQUE (website_id, source_key)
);
CREATE INDEX IF NOT EXISTS vs_status_idx ON video_sources (status, next_try);
CREATE INDEX IF NOT EXISTS vs_cdn_idx ON video_sources (cdn_domain);
CREATE INDEX IF NOT EXISTS vs_site_idx ON video_sources (website_id);
CREATE TABLE IF NOT EXISTS scan_jobs (
    id BIGSERIAL PRIMARY KEY,
    website_id BIGINT NOT NULL REFERENCES websites(id) ON DELETE CASCADE,
    mode TEXT NOT NULL DEFAULT 'full',
    status TEXT NOT NULL DEFAULT 'running',
    max_depth INT NOT NULL DEFAULT 3,
    pages_scanned INT NOT NULL DEFAULT 0,
    sources_found INT NOT NULL DEFAULT 0,
    last_error TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS jobs_site_idx ON scan_jobs (website_id, status);
CREATE TABLE IF NOT EXISTS crawl_queue (
    id BIGSERIAL PRIMARY KEY,
    job_id BIGINT NOT NULL REFERENCES scan_jobs(id) ON DELETE CASCADE,
    url TEXT NOT NULL,
    depth INT NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INT NOT NULL DEFAULT 0,
    not_before TIMESTAMPTZ,
    last_error TEXT,
    UNIQUE (job_id, url)
);
CREATE INDEX IF NOT EXISTS queue_claim_idx ON crawl_queue (job_id, state, depth, id);
CREATE TABLE IF NOT EXISTS backups (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    size_bytes BIGINT NOT NULL,
    payload BYTEA NOT NULL
);
CREATE TABLE IF NOT EXISTS admin_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""
SCHEMA_V2 = """
ALTER TABLE video_sources ADD COLUMN IF NOT EXISTS manual BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE video_sources ADD COLUMN IF NOT EXISTS batch BIGINT;
CREATE INDEX IF NOT EXISTS vs_batch_idx ON video_sources (batch) WHERE batch IS NOT NULL;
"""
MIGRATIONS = [(1, SCHEMA_V1), (2, SCHEMA_V2)]
LOCK_ID = 7272741


class Database:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @classmethod
    async def connect(cls, dsn: str, attempts: int = 30) -> "Database":
        for i in range(attempts):
            try:
                pool = await asyncpg.create_pool(dsn, min_size=1, max_size=12, command_timeout=120)
                return cls(pool)
            except (OSError, asyncpg.PostgresError, asyncio.TimeoutError) as e:
                wait = min(30, 2 ** min(i, 5))
                log.warning("Database not ready (%s); retrying in %ss", type(e).__name__, wait)
                await asyncio.sleep(wait)
        raise SystemExit("Could not connect to PostgreSQL.")

    async def close(self) -> None:
        await self.pool.close()

    async def _run(self, name: str, *a, **kw):
        for i in range(4):
            try:
                return await getattr(self.pool, name)(*a, **kw)
            except RETRYABLE as e:
                if i == 3:
                    raise
                log.warning("DB call failed (%s); retrying", type(e).__name__)
                await asyncio.sleep(1 + i * 2)

    async def fetch(self, q, *a):
        return await self._run("fetch", q, *a)

    async def fetchrow(self, q, *a):
        return await self._run("fetchrow", q, *a)

    async def fetchval(self, q, *a):
        return await self._run("fetchval", q, *a)

    async def execute(self, q, *a):
        return await self._run("execute", q, *a)

    @asynccontextmanager
    async def tx(self):
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                yield conn

    async def migrate(self) -> None:
        async with self.pool.acquire() as c:
            await c.execute("SELECT pg_advisory_lock($1)", LOCK_ID)
            try:
                await c.execute("CREATE TABLE IF NOT EXISTS schema_migrations "
                                "(version INT PRIMARY KEY, applied_at TIMESTAMPTZ DEFAULT now())")
                done = {r[0] for r in await c.fetch("SELECT version FROM schema_migrations")}
                for version, sql in MIGRATIONS:
                    if version in done:
                        continue
                    async with c.transaction():
                        await c.execute(sql)
                        await c.execute("INSERT INTO schema_migrations(version) VALUES ($1)", version)
                    log.info("Applied migration %s", version)
            finally:
                await c.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)

    async def recover(self) -> None:
        """After a restart: give interrupted work back to the queues. Never deletes anything."""
        await self.execute("UPDATE crawl_queue SET state='pending' WHERE state='processing'")
        await self.execute("UPDATE video_sources SET status='pending' WHERE status='verifying'")
        await self.execute("UPDATE video_sources SET status='verified' WHERE status='processing'")

    async def setting(self, key: str, default: str | None = None) -> str | None:
        v = await self.fetchval("SELECT value FROM admin_settings WHERE key=$1", key)
        return default if v is None else v

    async def set_setting(self, key: str, value: str) -> None:
        await self.execute(
            "INSERT INTO admin_settings(key,value) VALUES($1,$2) "
            "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()", key, value)

    async def stats(self):
        return await self.fetchrow("""
            SELECT (SELECT count(*) FROM websites) AS websites,
                   (SELECT count(*) FROM pages WHERE state='done') AS pages,
                   (SELECT count(*) FROM video_sources) AS sources,
                   (SELECT count(*) FROM video_sources WHERE status IN ('verified','archived')) AS processed,
                   (SELECT count(*) FROM video_sources WHERE status='archived') AS archived,
                   (SELECT count(*) FROM video_sources
                      WHERE status IN ('failed','invalid','expired','skipped')) AS failed,
                   (SELECT count(*) FROM video_sources
                      WHERE status NOT IN ('archived','failed','invalid','expired','skipped')) AS pending
        """)
