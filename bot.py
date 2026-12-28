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
    return clock.monotonic() < discord_pause_until


class Cleaner(commands.Bot):
    async def setup_hook(self):
        await store.open()
        app = web.Application()
        app.router.add_get("/", self.health)
        app.router.add_get("/health", self.health)
        app.router.add_get("/status", self.status)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        await web.TCPSite(self.runner, "0.0.0.0", int(os.getenv("PORT", "10000"))).start()
        # All seven production commands are already registered. Only sync on request.
        if os.getenv("SYNC_COMMANDS", "false").lower() in ("1", "true", "yes"):
            try:
                await self.tree.sync()
                log.info("Slash commands synced.")
            except (discord.HTTPException, discord.RateLimited) as error:
                record_discord_failure(error, "command sync")
                log.warning("Command sync skipped after API error; existing registrations remain.")
        else:
            log.info("Using existing slash command registrations (SYNC_COMMANDS disabled).")
        process_jobs.start()
        log.info("HTTP monitoring enabled.")

    async def health(self, request):
        if self.is_ready() and process_jobs.is_running():
            return web.Response(text="ChannelCleaner online")
        return web.Response(text="ChannelCleaner starting or disconnected", status=503)

    async def status(self, request):
        if not self.is_ready() or not process_jobs.is_running():
            return web.Response(text="ChannelCleaner starting or disconnected", status=503)
        if scheduler_paused():
            return web.Response(text="Discord API cooldown active; scheduled API operations paused", status=503)
        return web.Response(text="ChannelCleaner connected; scheduler running")

    async def close(self):
        if process_jobs.is_running():
            process_jobs.cancel()
            task = process_jobs.get_task()
            if task:
                await asyncio.gather(task, return_exceptions=True)
        if hasattr(self, "runner"):
            await self.runner.cleanup()
        await store.close()
        await super().close()

intents = discord.Intents.none()
intents.guilds = True
bot = Cleaner(command_prefix="!", intents=intents, help_command=None)

def authorized(interaction):
    return interaction.guild is not None and interaction.permissions.administrator

async def message(interaction, content):
    if interaction.is_expired():
        log.warning("Interaction expired before response; command=%s",
                    getattr(interaction.command, "name", "unknown"))
        return
    if not interaction.response.is_done():
        await interaction.response.send_message(content, ephemeral=True)
    elif (interaction.response.type == discord.InteractionResponseType.deferred_channel_message
          and not interaction.extras.get("response_completed")):
        await interaction.edit_original_response(content=content)
        interaction.extras["response_completed"] = True
    else:
        await interaction.followup.send(content, ephemeral=True)

async def storage_result(interaction, operation):
    """Use one Discord request when storage is fast; acknowledge slower work."""
    task = asyncio.create_task(operation)
    try:
        done, _ = await asyncio.wait({task}, timeout=1.25)
        if not done and not interaction.response.is_done():
            await interaction.response.defer(ephemeral=True)
        return await task
    except BaseException:
        # If acknowledgement fails while a write is in flight, let it finish;
        # do not retry it. The user can check actual storage status later.
        if not task.done():
            await asyncio.gather(task, return_exceptions=True)
        elif not task.cancelled():
            task.exception()
        raise

async def list_response(interaction, title, lines):
    chunk = title
    for line in lines:
        if len(chunk) + len(line) + 1 > 1800:
            await message(interaction, chunk)
            chunk = ""
        chunk += line + "\n"
    if chunk:
        await message(interaction, chunk)

async def target_ok(interaction, channel):
    return (authorized(interaction) and channel.guild.id == interaction.guild_id
            and interaction.guild.me is not None
            and channel.permissions_for(interaction.guild.me).manage_channels)

def new_job(interaction, channel, kind, due, zone, hour=0, minute=0):
    return dict(id=uuid.uuid4().hex[:16], guild_id=interaction.guild_id, channel_id=channel.id,
                kind=kind, due=due, zone=zone, hour=hour, minute=minute)

class Confirm(discord.ui.View):
    def __init__(self, interaction, channel, job):
        super().__init__(timeout=60)
        self.owner = interaction.user.id
        self.channel = channel
        self.job = job

    @discord.ui.button(label="Confirm deletion schedule", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.owner or not await target_ok(interaction, self.channel):
            return await message(interaction, "You are not authorized to confirm this schedule.")
        if self.job["due"] <= clock.time():
            self.stop()
            return await interaction.response.edit_message(content="That time has passed. Create a new schedule.", view=None)
        async with lock:
            if self.is_finished():
                return await message(interaction, "This confirmation has already been handled.")
            if await store.is_protected(self.job["guild_id"], self.job["channel_id"]):
                self.stop()
                return await interaction.response.edit_message(content="This channel is protected. No deletion was scheduled.", view=None)
            await store.add(self.job)
            self.stop()
        await interaction.response.edit_message(
            content=f"Scheduled <#{self.job['channel_id']}> for <t:{self.job['due']}:F>. Job ID: `{self.job['id']}`.", view=None)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.owner:
            return await message(interaction, "This is not your confirmation.")
        async with lock:
            if self.is_finished():
                return await message(interaction, "This confirmation has already been handled.")
            self.stop()
        await interaction.response.edit_message(content="Schedule discarded.", view=None)

async def preview(interaction, channel, job):
    if not await target_ok(interaction, channel):
        return await message(interaction, "Administrator access and bot Manage Channels permission are required.")
    if await store.is_protected(interaction.guild_id, channel.id):
        return await message(interaction, "This channel is protected from ChannelCleaner deletions.")
    await interaction.response.send_message(
        f"**Confirm permanent channel deletion**\nChannel: {channel.mention}\nFirst scheduled attempt: <t:{job['due']}:F>\nTime zone: {job['zone']}\n"
        "A deleted channel cannot be restored by this bot. Confirm within 60 seconds.",
        view=Confirm(interaction, channel, job), ephemeral=True)

@bot.tree.command(name="schedule_delete_once", description="Schedule a text channel for deletion at a specific date and time.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
@app_commands.describe(channel="Text channel", date="YYYY-MM-DD", time="HH:MM (24-hour)", timezone="IANA time zone, e.g. America/Chicago")
async def schedule_delete_once(interaction: discord.Interaction, channel: discord.TextChannel,
                               date: str, time: str, timezone: str = DEFAULT_ZONE):
    try:
        due = once_at(date, time, timezone)
    except (ValueError, ZoneInfoNotFoundError):
        return await message(interaction, "Use YYYY-MM-DD, HH:MM and a valid IANA time zone. Ambiguous or nonexistent daylight-saving times are not accepted.")
    if due <= int(clock.time()):
        return await message(interaction, "Choose a future time.")
    await preview(interaction, channel, new_job(interaction, channel, "once", due, timezone))

@bot.tree.command(name="schedule_delete_daily", description="Schedule a daily deletion attempt against the same channel.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
@app_commands.describe(timezone="IANA time zone, e.g. America/Chicago")
async def schedule_delete_daily(interaction: discord.Interaction, channel: discord.TextChannel,
                                 hour: app_commands.Range[int, 0, 23],
                                 minute: app_commands.Range[int, 0, 59],
                                 timezone: str = DEFAULT_ZONE):
    try:
        due = next_daily(int(clock.time()), hour, minute, timezone)
    except (ValueError, ZoneInfoNotFoundError):
        return await message(interaction, "Use a valid IANA time zone, e.g. America/Chicago.")
    await preview(interaction, channel, new_job(interaction, channel, "daily", due, timezone, hour, minute))

@bot.tree.command(name="list_delete_jobs", description="Show active deletion schedules for this server.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def list_delete_jobs(interaction: discord.Interaction):
    if not authorized(interaction):
        return await message(interaction, "Administrator access is required.")
    jobs = await storage_result(interaction, store.list(interaction.guild_id))
    if not jobs:
        return await message(interaction, "No scheduled deletion jobs.")
    lines = [f"`{j['id']}` • <#{j['channel_id']}> • <t:{j['due']}:F> • {j['kind']}" for j in jobs]
    await list_response(interaction, "**Scheduled jobs**\n", lines)

@bot.tree.command(name="cancel_delete_job", description="Cancel a pending deletion in this server.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def cancel_delete_job(interaction: discord.Interaction, job_id: str):
    if not authorized(interaction):
        return await message(interaction, "Administrator access is required.")
    await interaction.response.defer(ephemeral=True)
    async with lock:
        job = await store.get(job_id, interaction.guild_id)
        if not job:
            return await message(interaction, "No matching pending job in this server.")
        await store.delete(job_id, interaction.guild_id)
    await message(interaction, f"Cancelled `{job_id}`.")

@bot.tree.command(name="protect_channel", description="Protect a text channel and cancel its pending deletion jobs.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def protect_channel(interaction: discord.Interaction, channel: discord.TextChannel):
    if not authorized(interaction) or channel.guild.id != interaction.guild_id:
        return await message(interaction, "Administrator access in this server is required.")
    async def protect():
        async with asyncio.timeout(25):
            async with lock:
                await store.protect(interaction.guild_id, channel.id)
    log.info("protect_channel: checking storage")
    await storage_result(interaction, protect())
    log.info("protect_channel: storage complete; responding")
    await message(interaction, f"🔒 {channel.mention} is protected from ChannelCleaner. All its pending deletion jobs were cancelled.")

@bot.tree.command(name="unprotect_channel", description="Allow future deletion schedules for a protected text channel.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def unprotect_channel(interaction: discord.Interaction, channel: discord.TextChannel):
    if not authorized(interaction) or channel.guild.id != interaction.guild_id:
        return await message(interaction, "Administrator access in this server is required.")
    async def unprotect():
        async with asyncio.timeout(25):
            async with lock:
                await store.unprotect(interaction.guild_id, channel.id)
    log.info("unprotect_channel: checking storage")
    await storage_result(interaction, unprotect())
    log.info("unprotect_channel: storage complete; responding")
    await message(interaction, f"🔓 {channel.mention} is no longer protected. Cancelled jobs will not be restored.")

@bot.tree.command(name="list_protected_channels", description="List text channels protected in this server.")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def list_protected_channels(interaction: discord.Interaction):
    if not authorized(interaction):
        return await message(interaction, "Administrator access is required.")
    log.info("list_protected_channels: checking storage")
    rows = await storage_result(interaction, store.list_protected(interaction.guild_id))
    log.info("list_protected_channels: storage complete; responding")
    if not rows:
        return await message(interaction, "No protected channels in this server.")
    await list_response(interaction, "**Protected channels**\n",
                        [f"🔒 <#{row['channel_id']}>" for row in rows])

@tasks.loop(seconds=10.0)
async def process_jobs():
    global rate_limit_streak, discord_pause_until
    if not bot.is_ready() or scheduler_paused():
        return
    try:
        jobs = await store.due(int(clock.time()))
        for snapshot in jobs:
            if not bot.is_ready() or scheduler_paused():
                break
            async with lock:
                job = await store.get(snapshot["id"], snapshot["guild_id"])
                if not job:
                    continue
                now = int(clock.time())
                if job["due"] > now:
                    continue
                if now - job["due"] > GRACE:
                    if job["kind"] == "daily":
                        await store.advance(job["id"], job["guild_id"], next_daily(now, job["hour"], job["minute"], job["zone"]))
                    else:
                        await store.delete(job["id"], job["guild_id"])
                    log.warning("Skipped missed job %s after downtime", job["id"])
                    continue
                guild = bot.get_guild(job["guild_id"])
                if not guild or guild.unavailable:
                    continue
                try:
                    if await store.is_protected(guild.id, job["channel_id"]):
                        await store.remove_channel(guild.id, job["channel_id"])
                        log.info("Skipped protected channel; job %s", job["id"])
                        continue
                    if scheduler_paused():
                        break
                    channel = await bot.fetch_channel(job["channel_id"])
                    if not isinstance(channel, discord.TextChannel) or channel.guild.id != guild.id:
                        await store.delete(job["id"], guild.id)
                        continue
                    if guild.me is None or not channel.permissions_for(guild.me).manage_channels:
                        raise PermissionError("Missing Manage Channels permission")
                    # Final fail-closed check while holding the same lock used by protection commands.
                    if await store.is_protected(guild.id, channel.id):
                        await store.remove_channel(guild.id, channel.id)
                        log.info("Skipped protected channel; job %s", job["id"])
                        continue
                    if scheduler_paused():
                        break
                    # A slow API request must not lead to a late destructive action.
                    if int(clock.time()) - job["due"] > GRACE:
                        continue
                    await channel.delete(reason=f"ChannelCleaner scheduled deletion {job['id']}")
                    rate_limit_streak = 0
                    await store.remove_channel(guild.id, channel.id)
                    log.info("Deleted scheduled channel; job %s", job["id"])
                except discord.NotFound:
                    await store.remove_channel(guild.id, job["channel_id"])
                except (discord.Forbidden, PermissionError):
                    if job["kind"] == "daily":
                        await store.advance(job["id"], guild.id, next_daily(now, job["hour"], job["minute"], job["zone"]))
                    else:
                        await store.delete(job["id"], guild.id)
                    log.warning("Deletion not permitted; job %s", job["id"])
                except (discord.HTTPException, discord.RateLimited) as error:
                    record_discord_failure(error, f"scheduled deletion {job['id']}")
                    # Pause the entire batch instead of hammering the same endpoint.
                    if not rate_limited(error):
                        discord_pause_until = max(discord_pause_until, clock.monotonic() + 30)
                    break
            await asyncio.sleep(0.25)
    except Exception:
        log.exception("Schedule processing failed; will retry in the next cycle")

@process_jobs.before_loop
async def wait_for_ready():
    await bot.wait_until_ready()

@bot.event
async def on_guild_remove(guild):
    async with lock:
        await store.remove_guild(guild.id)

@bot.event
async def on_guild_channel_delete(channel):
    async with lock:
        await store.forget_channel(channel.guild.id, channel.id)

@bot.event
async def on_ready():
    log.info("Logged in as %s; connected to %s servers", bot.user, len(bot.guilds))

@bot.tree.error
async def command_error(interaction, error):
    original = getattr(error, "original", error)
    name = getattr(interaction.command, "name", "unknown")
    if isinstance(original, (discord.HTTPException, discord.RateLimited)):
        # A failed Discord response can itself trigger this handler. Do not send
        # another response via the same rate-limited, forbidden or expired endpoint.
        record_discord_failure(original, f"slash command {name}")
        return
    log.error("Slash command failed: %s (%s)", name, type(original).__name__)
    try:
        if isinstance(original, TimeoutError):
            await message(interaction, "The request timed out. Check the channel or schedule status before retrying; a change may have partially completed.")
        else:
            await message(interaction, "Unable to complete the command. Check permissions or try again later.")
    except (discord.HTTPException, discord.RateLimited) as response_error:
        record_discord_failure(response_error, f"error response {name}")

if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN")
    if not token:
        raise SystemExit("Missing DISCORD_TOKEN environment variable.")
    bot.run(token, log_handler=None)
