"""Schedule storage: local SQLite or PostgreSQL when DATABASE_URL is configured."""
import asyncio
import os
import sqlite3

SCHEMA = """CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, guild_id BIGINT NOT NULL, channel_id BIGINT NOT NULL,
    kind TEXT NOT NULL, due BIGINT NOT NULL, zone TEXT NOT NULL,
    hour INTEGER NOT NULL, minute INTEGER NOT NULL
)"""
class Store:
    def __init__(self):
        self.url = os.getenv("DATABASE_URL")
        self.pool = None
        self.db = None

    async def open(self):
        if self.url:
            import asyncpg
            self.pool = await asyncpg.create_pool(self.url, min_size=1, max_size=3, timeout=15, command_timeout=10)
        else:
            self.db = sqlite3.connect(os.getenv("SQLITE_PATH", "schedules.sqlite3"))
            self.db.row_factory = sqlite3.Row
        await self.query(SCHEMA)
        await self.query("""CREATE TABLE IF NOT EXISTS protected_channels (
            guild_id BIGINT NOT NULL, channel_id BIGINT NOT NULL,
            PRIMARY KEY (guild_id, channel_id)
        )""")
        await self.query("CREATE INDEX IF NOT EXISTS jobs_due ON jobs(due)")
        await self.query("CREATE INDEX IF NOT EXISTS jobs_guild ON jobs(guild_id)")

    async def query(self, sql, *args, fetch=False):
        if self.pool:
            chunks = sql.split("?")
            sql = chunks[0] + "".join(f"${i}{part}" for i, part in enumerate(chunks[1:], 1))
            async with asyncio.timeout(15):
                if fetch:
                    return [dict(r) for r in await self.pool.fetch(sql, *args)]
                await self.pool.execute(sql, *args)
        else:
            cur = self.db.execute(sql, args)
            if fetch:
                return [dict(r) for r in cur.fetchall()]
            self.db.commit()

    async def add(self, j):
        await self.query("INSERT INTO jobs (id,guild_id,channel_id,kind,due,zone,hour,minute) VALUES (?,?,?,?,?,?,?,?)",
            *(j[k] for k in ("id","guild_id","channel_id","kind","due","zone","hour","minute")))

    async def get(self, job_id, guild_id):
        rows = await self.query("SELECT * FROM jobs WHERE id=? AND guild_id=?", job_id, guild_id, fetch=True)
        return rows[0] if rows else None

    async def list(self, guild_id):
        return await self.query("SELECT * FROM jobs WHERE guild_id=? ORDER BY due,id", guild_id, fetch=True)

    async def due(self, now):
        return await self.query("SELECT * FROM jobs WHERE due<=? ORDER BY due LIMIT 50", now, fetch=True)

    async def delete(self, job_id, guild_id):
        await self.query("DELETE FROM jobs WHERE id=? AND guild_id=?", job_id, guild_id)

    async def remove_channel(self, guild_id, channel_id):
        await self.query("DELETE FROM jobs WHERE guild_id=? AND channel_id=?", guild_id, channel_id)

    async def remove_guild(self, guild_id):
        await self.query("DELETE FROM jobs WHERE guild_id=?", guild_id)
        await self.query("DELETE FROM protected_channels WHERE guild_id=?", guild_id)

    async def is_protected(self, guild_id, channel_id):
        rows = await self.query("SELECT channel_id FROM protected_channels WHERE guild_id=? AND channel_id=?", guild_id, channel_id, fetch=True)
        return bool(rows)

    async def protect(self, guild_id, channel_id):
        # Record protection first; even if removing schedules fails, execution rechecks.
        await self.query("INSERT INTO protected_channels (guild_id,channel_id) VALUES (?,?) ON CONFLICT (guild_id,channel_id) DO NOTHING", guild_id, channel_id)
        await self.remove_channel(guild_id, channel_id)

    async def unprotect(self, guild_id, channel_id):
        # Never revive schedules that were queued before protection.
        if await self.is_protected(guild_id, channel_id):
            await self.remove_channel(guild_id, channel_id)
            await self.query("DELETE FROM protected_channels WHERE guild_id=? AND channel_id=?", guild_id, channel_id)

    async def list_protected(self, guild_id):
        return await self.query("SELECT channel_id FROM protected_channels WHERE guild_id=? ORDER BY channel_id", guild_id, fetch=True)

    async def forget_channel(self, guild_id, channel_id):
        await self.remove_channel(guild_id, channel_id)
        await self.query("DELETE FROM protected_channels WHERE guild_id=? AND channel_id=?", guild_id, channel_id)

    async def advance(self, job_id, guild_id, due):
        await self.query("UPDATE jobs SET due=? WHERE id=? AND guild_id=?", due, job_id, guild_id)

    async def close(self):
        if self.pool:
            await self.pool.close()
        if self.db:
            self.db.close()
