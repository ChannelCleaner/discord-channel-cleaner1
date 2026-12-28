from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

def local_candidates(naive, zone):
    """Return real instants for a local wall clock time, including DST ambiguity."""
    tz = ZoneInfo(zone)
    stamps = set()
    for fold in (0, 1):
        dt = naive.replace(tzinfo=tz, fold=fold)
        if dt.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None) == naive:
            stamps.add(int(dt.timestamp()))
    return sorted(stamps)

def once_at(date, time, zone):
    naive = datetime.strptime(f"{date} {time}", "%Y-%m-%d %H:%M")
    candidates = local_candidates(naive, zone)
    if len(candidates) != 1:
        raise ValueError("That local time is ambiguous or does not exist because of daylight saving time. Choose another time.")
    return candidates[0]

def next_daily(now, hour, minute, zone):
    today = datetime.fromtimestamp(now, ZoneInfo(zone)).date()
    for offset in range(4):
        day = today + timedelta(days=offset)
        naive = datetime(day.year, day.month, day.day, hour, minute)
        candidates = local_candidates(naive, zone)
        if candidates and candidates[0] > now:
            return candidates[0]
    raise ValueError("No valid next occurrence found.")
