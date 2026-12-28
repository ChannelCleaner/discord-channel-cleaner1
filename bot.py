import asyncio
import logging
import os
import time as clock
import uuid
from zoneinfo import ZoneInfoNotFoundError

import discord
from aiohttp import web
from discord import app_commands
from discord.ext import commands, tasks

from storage import Store
from timing import once_at, next_daily

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("channelcleaner")
DEFAULT_ZONE = "America/Chicago"
GRACE = 120
store = Store()
lock = asyncio.Lock()
# Shared scheduler cooldown, never rotate IPs or retry a blocked endpoint in a tight loop.
discord_pause_until = 0.0
rate_limit_streak = 0

def rate_limited(error):
    return isinstance(error, discord.RateLimited) or (
        isinstance(error, discord.HTTPException) and error.status == 429)

def record_discord_failure(error, operation):
    global discord_pause_until, rate_limit_streak
    status = getattr(error, "status", None)
    log.warning("Discord API failure: operation=%s status=%s type=%s",
                operation, status, type(error).__name__)
    if rate_limited(error):
        rate_limit_streak += 1
        retry_after = getattr(error, "retry_after", 0) or 0
        try:
            retry_after = max(float(retry_after), float(
                getattr(getattr(error, "response", None), "headers", {}).get("Retry-After", 0)))
        except (ValueError, TypeError):
            retry_after = 0
        delay = max(retry_after, min(900, 120 * (2 ** min(rate_limit_streak - 1, 3))))
        discord_pause_until = max(discord_pause_until, clock.monotonic() + delay)
        log.warning("Discord rate limited; scheduled API operations paused for at least %.0f seconds", delay)
    elif status is not None and status >= 500:
        discord_pause_until = max(discord_pause_until, clock.monotonic() + 30)

def scheduler_paused():
